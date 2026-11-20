"""Selected copies preserve sources, reject replacement and expose partial output."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

import checkpointflow.copying as copying
from checkpointflow.exporting import export_run
from checkpointflow.fingerprints import _file_identity
from checkpointflow.journal import _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.runner import run_workflow


class SelectedCopyTests(unittest.TestCase):
    def setUp(self):
        base=Path(__file__).resolve().parents[1]/'.local/test-temp'
        base.mkdir(parents=True,exist_ok=True)
        temporary=tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name).resolve()
        self.db=self.root/'journal.sqlite'
        self.work=self.root/'source'
        self.output=self.root/'copy'
        workflow=parse_workflow({'name':'copy','tasks':[
            {'id':'first','op':'write_json','params':{'path':'a.json','data':1}},
            {'id':'second','op':'write_json','params':{'path':'nested/b.json','data':2}},
            {'id':'gate','op':'fail_once','needs':['first','second']},
            {'id':'later','op':'collect','needs':['gate'],'params':{'path':'later.json'}},
        ]})
        self.assertEqual(run_workflow(workflow,self.db,self.work,'source')['status'],'failed')

    def copy(self,*tasks):
        return copying.copy_files(self.db,'source',self.work,self.output,task_ids=tasks or ('first','second'))

    def source_files(self):
        return {p.relative_to(self.work).as_posix():(p.read_bytes(),p.stat().st_mtime_ns)
                for p in self.work.rglob('*') if p.is_file()}

    def test_success_copies_only_selected_bytes_without_rewriting_log_or_source(self):
        (self.work/'unselected.key').write_bytes(b'private fixture')
        before, files, raw=export_run(self.db,'source'),self.source_files(),self.db.read_bytes()
        result=self.copy()
        self.assertTrue(result['ok'])
        self.assertTrue(result['data_complete'])
        self.assertEqual(result['summary']['published'],2)
        self.assertEqual(result['summary']['verified'],2)
        self.assertEqual(sorted(p.relative_to(self.output).as_posix() for p in self.output.rglob('*') if p.is_file()),['a.json','nested/b.json'])
        for label in ('a.json','nested/b.json'):
            self.assertEqual((self.output/label).read_bytes(),files[label][0])
            self.assertNotEqual((self.output/label).stat().st_ino,(self.work/label).stat().st_ino)
        self.assertEqual(self.source_files(),files)
        self.assertEqual(export_run(self.db,'source'),before)
        self.assertEqual(self.db.read_bytes(),raw)
        self.assertFalse(result['scope']['atomic_batch'])
        self.assertFalse(result['scope']['execution_admission'])

    def test_preflight_difference_leaves_output_uncreated(self):
        (self.work/'a.json').write_bytes(b'changed')
        with self.assertRaises(copying.FileCopyError) as caught:
            self.copy()
        self.assertEqual(caught.exception.report['phase'],'source_check')
        self.assertFalse(caught.exception.report['output_created'])
        self.assertFalse(self.output.exists())

    def test_same_length_change_after_preflight_is_rejected_by_copy_stream(self):
        verify=copying.verify_files
        def advance(*args,**kwargs):
            report=verify(*args,**kwargs)
            (self.work/'a.json').write_bytes(b'9\n')
            return report
        with mock.patch.object(copying,'verify_files',side_effect=advance):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy()
        report=caught.exception.report
        self.assertTrue(report['output_created'])
        self.assertFalse(report['data_complete'])
        self.assertEqual(report['files'][0]['published'],False)
        self.assertTrue(Path(report['files'][0]['staging_path']).is_file())
        self.assertFalse((self.output/'a.json').exists())
        with self.assertRaisesRegex(WorkflowError,'already exists'):
            self.copy()

    def test_failed_second_file_keeps_verified_prefix_stage_and_external_file(self):
        stream=copying._copy_stream
        def fail(source,destination,expected):
            if source.name=='b.json':
                (self.output/'external.keep').write_bytes(b'external')
                destination.write(b'partial')
                raise OSError('injected write failure')
            return stream(source,destination,expected)
        before=export_run(self.db,'source')
        with mock.patch.object(copying,'_copy_stream',side_effect=fail):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy()
        report=caught.exception.report
        self.assertEqual(report['summary']['published'],1)
        self.assertEqual(report['summary']['verified'],1)
        self.assertEqual((self.output/'a.json').read_bytes(),(self.work/'a.json').read_bytes())
        self.assertEqual((self.output/'external.keep').read_bytes(),b'external')
        self.assertEqual(Path(report['files'][1]['staging_path']).read_bytes(),b'partial')
        self.assertFalse((self.output/'nested/b.json').exists())
        self.assertEqual(export_run(self.db,'source'),before)

    def test_keyboard_interrupt_reports_partial_tree_and_system_exit_propagates(self):
        stream=copying._copy_stream
        for control in (KeyboardInterrupt(),SystemExit(97)):
            self.output=self.root/('interrupted' if isinstance(control,KeyboardInterrupt) else 'exited')
            def stop(source,destination,expected):
                if source.name=='b.json':
                    raise control
                return stream(source,destination,expected)
            with mock.patch.object(copying,'_copy_stream',side_effect=stop):
                if isinstance(control,KeyboardInterrupt):
                    with self.assertRaises(copying.FileCopyInterrupted) as caught:
                        self.copy()
                    self.assertIsInstance(caught.exception,KeyboardInterrupt)
                    self.assertEqual(caught.exception.report['summary']['verified'],1)
                else:
                    with self.assertRaises(SystemExit) as caught:
                        self.copy()
                    self.assertEqual(caught.exception.code,97)
            self.assertTrue((self.output/'a.json').is_file())

    def test_publication_race_preserves_the_foreign_target(self):
        publish=copying._publish
        def occupy(stage,target):
            with target.open('xb') as stream:
                stream.write(b'foreign')
            publish(stage,target)
        with mock.patch.object(copying,'_publish',side_effect=occupy):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy()
        self.assertEqual((self.output/'a.json').read_bytes(),b'foreign')
        self.assertFalse(caught.exception.report['files'][0]['published'])
        self.assertTrue(Path(caught.exception.report['files'][0]['staging_path']).exists())

    def test_accepted_but_exceptional_publication_is_reported_as_uncertain(self):
        publish=copying._publish
        def uncertain(stage,target):
            publish(stage,target)
            raise OSError('injected after acceptance')
        with mock.patch.object(copying,'_publish',side_effect=uncertain):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy()
        report=caught.exception.report
        self.assertIsNone(report['files'][0]['published'])
        self.assertEqual(report['summary']['publication_uncertain'],1)
        self.assertFalse(report['data_complete'])
        self.assertEqual((self.output/'a.json').read_bytes(),(self.work/'a.json').read_bytes())

    def test_actual_staging_bytes_are_verified_separately_from_the_source_hash(self):
        stream=copying._copy_stream
        def corrupt(source,destination,expected):
            stream(source,destination,expected)
            destination.seek(0)
            destination.write(b'9\n')
        with mock.patch.object(copying,'_copy_stream',side_effect=corrupt):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy('first')
        self.assertFalse(caught.exception.report['files'][0]['published'])
        self.assertFalse((self.output/'a.json').exists())

    def test_final_publication_is_verified_and_not_deleted_if_it_changes(self):
        publish=copying._publish
        def change(stage,target):
            publish(stage,target)
            with target.open('r+b') as stream:
                stream.write(b'9\n')
        with mock.patch.object(copying,'_publish',side_effect=change):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy('first')
        entry=caught.exception.report['files'][0]
        self.assertTrue(entry['published'])
        self.assertFalse(entry['verified'])
        self.assertFalse(caught.exception.report['data_complete'])
        self.assertEqual((self.output/'a.json').read_bytes(),b'9\n')

    def test_cleanup_retains_an_observed_replacement_with_a_warning(self):
        cleanup=copying._cleanup_published_stage
        def substitute(root,stage,identity):
            if stage.exists():
                stage.unlink()  # Disclosed fixture replacement after successful publication.
            stage.write_bytes(b'foreign staging replacement')
            return cleanup(root,stage,identity)
        with mock.patch.object(copying,'_cleanup_published_stage',side_effect=substitute):
            result=self.copy()
        self.assertTrue(result['ok'])
        self.assertEqual(len(result['warnings']),2)
        for entry in result['files']:
            self.assertEqual(Path(entry['staging_path']).read_bytes(),b'foreign staging replacement')
            self.assertEqual((self.output/entry['path']).read_bytes(),(self.work/entry['path']).read_bytes())

    def test_cleanup_failure_is_a_warning_and_keeps_its_owned_file(self):
        self.output.mkdir()
        stage=self.output/'owned.tmp'
        stage.write_bytes(b'fixture')
        identity=_file_identity(stage.stat())
        with mock.patch.object(Path,'unlink',side_effect=PermissionError('injected cleanup denial')):
            warning=copying._cleanup_published_stage(self.output,stage,identity)
        self.assertIn('could not remove',warning)
        self.assertEqual(stage.read_bytes(),b'fixture')

    def test_observed_root_replacement_is_rejected_without_deleting_foreign_content(self):
        guard=copying._root_guard
        moved=self.root/'moved-empty-output'
        changed=[]
        def replace(root,identity):
            if not changed:
                self.assertTrue(root.resolve().is_relative_to(self.root))
                self.assertTrue(moved.absolute().is_relative_to(self.root))
                root.rename(moved)  # Verified test-owned, empty directory; no user path is moved.
                root.mkdir()
                (root/'external.keep').write_bytes(b'external')
                changed.append(True)
            guard(root,identity)
        with mock.patch.object(copying,'_root_guard',side_effect=replace):
            with self.assertRaises(copying.FileCopyError):
                self.copy()
        self.assertEqual((self.output/'external.keep').read_bytes(),b'external')
        self.assertTrue(moved.is_dir())
        self.assertFalse((self.output/'a.json').exists())

    def test_stage_identity_replacement_cannot_pass_just_by_having_the_same_bytes(self):
        observe=copying.observe_file
        changed=[]
        def substitute(stage):
            if not changed and stage.name.startswith('.checkpoint-copy-'):
                saved=self.root/'original-stage.saved'
                self.assertTrue(stage.resolve().is_relative_to(self.root))
                self.assertTrue(saved.absolute().is_relative_to(self.root))
                stage.rename(saved)
                stage.write_bytes(saved.read_bytes())
                changed.append(True)
            return observe(stage)
        with mock.patch.object(copying,'observe_file',side_effect=substitute):
            with self.assertRaises(copying.FileCopyError):
                self.copy('first')
        self.assertFalse((self.output/'a.json').exists())
        self.assertTrue((self.root/'original-stage.saved').exists())

    def test_fsync_failure_preserves_unpublished_stage(self):
        with mock.patch.object(copying.os,'fsync',side_effect=OSError('injected sync failure')):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy('first')
        self.assertFalse(caught.exception.report['files'][0]['published'])
        self.assertTrue(Path(caught.exception.report['files'][0]['staging_path']).exists())
        self.assertFalse((self.output/'a.json').exists())

    def test_existing_outputs_and_reserved_or_overlapping_paths_are_rejected(self):
        for target in (self.output,self.root/'occupied-file'):
            if target==self.output:
                target.mkdir()
            else:
                target.write_bytes(b'foreign')
            with self.assertRaises(WorkflowError):
                copying.copy_files(self.db,'source',self.work,target,task_ids=('first',))
        for target in (self.work/'inside',self.db.with_name(self.db.name+'-wal'),
                       self.db.with_name(self.db.name+'.source.lock'),
                       self.db.with_name((self.db.name+'.SOURCE.LOCK').upper()),
                       self.db.with_name((self.db.name+'-wal').upper()),self.root/'absent-parent/new'):
            with self.subTest(target=target),self.assertRaises(WorkflowError):
                copying.copy_files(self.db,'source',self.work,target,task_ids=('first',))
        self.assertFalse((self.work/'inside').exists())
        self.assertFalse((self.root/'absent-parent').exists())

    def test_reservation_race_keeps_foreign_tree_and_uncertain_creation_is_reported(self):
        verify=copying.verify_files
        def occupy(*args,**kwargs):
            checked=verify(*args,**kwargs)
            self.output.mkdir()
            (self.output/'external.keep').write_bytes(b'external')
            return checked
        with mock.patch.object(copying,'verify_files',side_effect=occupy):
            with self.assertRaisesRegex(WorkflowError,'occupied'):
                self.copy()
        self.assertEqual(list(self.output.iterdir()),[self.output/'external.keep'])
        original=Path.mkdir
        for control in (KeyboardInterrupt(),OSError('injected after mkdir')):
            self.output=self.root/('unknown-interrupt' if isinstance(control,KeyboardInterrupt) else 'unknown-error')
            def mkdir(path,*args,**kwargs):
                result=original(path,*args,**kwargs)
                if path==self.output:
                    raise control
                return result
            with mock.patch.object(Path,'mkdir',mkdir):
                with self.assertRaises((copying.FileCopyInterrupted,copying.FileCopyError)) as caught:
                    self.copy('first')
            self.assertIsNone(caught.exception.report['output_created'])
            self.assertTrue(self.output.is_dir())

    def test_subset_does_not_read_or_copy_unselected_files(self):
        (self.work/'private.key').write_bytes(b'private fixture')
        opened=Path.open
        def guard(path,*args,**kwargs):
            if path.is_relative_to(self.work) and path!=self.work/'a.json':
                raise AssertionError('unselected source read')
            return opened(path,*args,**kwargs)
        with mock.patch.object(Path,'open',guard):
            self.copy('first')
        self.assertEqual([p.name for p in self.output.iterdir()],['a.json'])

    def test_empty_and_multichunk_files_copy_with_bounded_writes(self):
        work=self.root/'large-source'
        work.mkdir()
        (work/'empty.bin').write_bytes(b'')
        payload=b'z'*(1024*1024+37)
        (work/'large.bin').write_bytes(payload)
        workflow=parse_workflow({'name':'sizes','tasks':[
            {'id':name,'op':'hash_file','params':{'path':name+'.bin'}} for name in ('empty','large')]})
        run_workflow(workflow,self.db,work,'sizes')
        stream=copying._copy_stream
        lengths=[]
        class Writer:
            def __init__(self,real): self.real=real
            def write(self,data):
                lengths.append(len(data))
                return self.real.write(data)
            def flush(self): return self.real.flush()
            def fileno(self): return self.real.fileno()
        def measured(source,destination,expected):
            return stream(source,Writer(destination),expected)
        with mock.patch.object(copying,'_copy_stream',side_effect=measured):
            copying.copy_files(self.db,'sizes',work,self.output,task_ids=('empty','large'))
        self.assertEqual(lengths,[1024*1024,37])
        self.assertEqual((self.output/'empty.bin').read_bytes(),b'')
        self.assertEqual((self.output/'large.bin').read_bytes(),payload)

    def test_native_versions_and_foreign_root_metadata_remain_read_only(self):
        for version in (1,2):
            path=self.root/f'v{version}.sqlite'
            with closing(sqlite3.connect(self.db)) as src,closing(sqlite3.connect(path)) as dst:
                for statement in _SCHEMA: dst.execute(statement)
                if version==2: dst.execute(_ADD_RETRY_DEADLINE)
                dst.executemany('INSERT INTO runs VALUES (?,?,?,?)',src.execute('SELECT id,workflow_digest,workflow_json,status FROM runs'))
                cols='run_id,task_id,position,status,attempts,result_json,error'+(',retry_not_before' if version==2 else '')
                dst.executemany('INSERT INTO tasks VALUES ('+','.join('?' for _ in cols.split(','))+')',src.execute('SELECT '+cols+' FROM tasks'))
                dst.executemany('INSERT INTO events VALUES (?,?,?,?,?,?)',src.execute('SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events'))
                dst.execute(f'PRAGMA user_version={version}')
                dst.commit()
            raw=path.read_bytes()
            copied=copying.copy_files(path,'source',self.work,self.root/f'copy-v{version}',task_ids=('first','second'))
            self.assertTrue(copied['ok'])
            self.assertEqual(path.read_bytes(),raw)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute('PRAGMA user_version').fetchone()[0],version)
        with closing(sqlite3.connect(self.db)) as db:
            snapshot=json.loads(db.execute('SELECT workflow_json FROM runs').fetchone()[0])
            snapshot['workdir']='/foreign/work' if Path('C:/').is_absolute() else 'Z:/foreign/work'
            db.execute('UPDATE runs SET workflow_json=?',(json.dumps(snapshot),))
            db.commit()
        self.assertEqual(self.copy('first')['run']['workdir'],snapshot['workdir'])

    def test_destination_aliases_are_rejected_before_any_output_is_created(self):
        data=(self.work/'a.json').read_bytes()
        for label in ('A.json','a.json'):
            (self.work/label).write_bytes(data)
        with closing(sqlite3.connect(self.db)) as db:
            for task,label in (('first','A.json'),('second','a.json')):
                db.execute('UPDATE tasks SET result_json=? WHERE task_id=?',
                    (json.dumps({'path':label,'bytes':len(data),'sha256':sha256(data).hexdigest()}),task))
            db.commit()
        with self.assertRaisesRegex(WorkflowError,'colliding destination'):
            self.copy()
        self.assertFalse(self.output.exists())

    def test_source_growth_during_streaming_is_rejected_before_publication(self):
        copy_stream=copying._copy_stream
        opened=Path.open
        changed=[]
        def grow(source,destination,expected):
            class Reader:
                def __init__(inner,real): inner.real=real
                def __enter__(inner): inner.real.__enter__(); return inner
                def __exit__(inner,*args): return inner.real.__exit__(*args)
                def fileno(inner): return inner.real.fileno()
                def read(inner,size):
                    data=inner.real.read(size)
                    if data and not changed:
                        with opened(source,'ab') as writer:
                            writer.write(b'x')
                        changed.append(True)
                    return data
            def wrapped(path,mode='r',*args,**kwargs):
                stream=opened(path,mode,*args,**kwargs)
                return Reader(stream) if path==source and mode=='rb' else stream
            with mock.patch.object(Path,'open',wrapped):
                return copy_stream(source,destination,expected)
        with mock.patch.object(copying,'_copy_stream',side_effect=grow):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy('first')
        self.assertEqual(changed,[True])
        self.assertIn('changed during reading',str(caught.exception))
        self.assertFalse((self.output/'a.json').exists())

    def test_descriptor_wrapper_interrupt_is_not_masked_by_a_second_close(self):
        def interrupted(descriptor,*args,**kwargs):
            os.close(descriptor)  # Disclosed ownership-uncertainty injection at the wrapper boundary.
            raise KeyboardInterrupt
        with mock.patch.object(copying.os,'fdopen',side_effect=interrupted):
            with self.assertRaises(copying.FileCopyInterrupted) as caught:
                self.copy('first')
        self.assertTrue(caught.exception.report['output_created'])
        self.assertFalse((self.output/'a.json').exists())
