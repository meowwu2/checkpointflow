"""Saved copy reports describe claims, not ownership or a resumable transaction."""

from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

from checkpointflow import copying, copycheck
from checkpointflow.exporting import export_run
from checkpointflow.model import WorkflowError
from tests import test_copying


class CopyCheckTests(unittest.TestCase):
    setUp = test_copying.SelectedCopyTests.setUp
    copy = test_copying.SelectedCopyTests.copy
    source_files = test_copying.SelectedCopyTests.source_files

    def capture_failure(self, *, partial=True):
        original=copying._copy_stream
        def fail(source,stream,expected):
            if source.name=='b.json':
                (self.output/'external.keep').write_bytes(b'not owned')
                if partial:
                    stream.write(b'partial')
                raise OSError('injected second-file failure')
            return original(source,stream,expected)
        with mock.patch.object(copying,'_copy_stream',side_effect=fail):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy()
        return caught.exception.report

    def snapshot(self,root):
        return {p.relative_to(root).as_posix():(p.read_bytes(),p.stat().st_mtime_ns)
                for p in root.rglob('*') if p.is_file() and not p.is_symlink()}

    def test_success_is_read_only_and_does_not_require_log_source_or_report_authentication(self):
        report=self.copy()
        saved=deepcopy(report)
        before=self.snapshot(self.output),self.source_files(),self.db.read_bytes(),export_run(self.db,'source')
        with mock.patch('checkpointflow.journal.Journal.__init__',side_effect=AssertionError('no log opening')):
            checked=copycheck.check_copy(report,self.output)
        self.assertTrue(checked['ok'])
        self.assertTrue(checked['selected_bytes_match'])
        self.assertTrue(checked['inventory']['complete'])
        self.assertEqual(checked['inventory']['unlisted'],[])
        self.assertFalse(checked['scope']['ownership_authenticated'])
        self.assertFalse(checked['scope']['execution_admission'])
        self.assertFalse(checked['scope']['resumable'])
        self.assertEqual(report,saved)
        self.assertEqual((self.snapshot(self.output),self.source_files(),self.db.read_bytes(),export_run(self.db,'source')),before)

    def test_partial_failure_separates_verified_prefix_missing_target_stage_and_unlisted_metadata(self):
        report=self.capture_failure()
        before=self.snapshot(self.output),self.db.read_bytes(),export_run(self.db,'source')
        opened=[]
        original=copycheck._compare_file
        def observe(entry,path):
            opened.append(path)
            self.assertNotEqual(path.name,'external.keep')
            return original(entry,path)
        with mock.patch.object(copycheck,'_compare_file',side_effect=observe):
            checked=copycheck.check_copy({'error':'failed','type':'FileCopyError','copy':report},self.output)
        self.assertFalse(checked['ok'])
        self.assertEqual(checked['files'][0]['target']['status'],'ok')
        self.assertTrue(checked['files'][0]['reported']['verified'])
        self.assertEqual(checked['files'][1]['target']['status'],'missing')
        self.assertEqual(checked['files'][1]['staging']['status'],'modified')
        self.assertEqual(checked['inventory']['unlisted'],[{'path':'external.keep','kind':'file'}])
        self.assertEqual((self.snapshot(self.output),self.db.read_bytes(),export_run(self.db,'source')),before)

    def test_current_match_does_not_resolve_uncertain_publication_or_claim_foreign_ownership(self):
        publish=copying._publish
        def accepted(stage,target):
            publish(stage,target)
            raise KeyboardInterrupt
        with mock.patch.object(copying,'_publish',side_effect=accepted):
            with self.assertRaises(copying.FileCopyInterrupted) as caught:
                self.copy('first')
        report=caught.exception.report
        self.assertIsNone(report['files'][0]['published'])
        checked=copycheck.check_copy(report,self.output)
        self.assertTrue(checked['ok'])
        self.assertTrue(checked['selected_bytes_match'])
        self.assertIsNone(checked['files'][0]['reported']['published'])
        self.assertFalse(checked['files'][0]['reported']['verified'])
        self.assertEqual(checked['summary']['publication_uncertain'],1)
        self.assertFalse(checked['reported']['data_complete'])
        self.assertFalse(checked['scope']['ownership_authenticated'])

    def test_same_foreign_bytes_do_not_turn_a_rejected_publication_into_acceptance(self):
        publish=copying._publish
        def occupy(stage,target):
            target.write_bytes((self.work/'a.json').read_bytes())
            publish(stage,target)
        with mock.patch.object(copying,'_publish',side_effect=occupy):
            with self.assertRaises(copying.FileCopyError) as caught:
                self.copy('first')
        checked=copycheck.check_copy(caught.exception.report,self.output)
        self.assertTrue(checked['ok'])
        self.assertFalse(checked['files'][0]['reported']['published'])
        self.assertFalse(checked['files'][0]['reported']['verified'])
        self.assertFalse(checked['scope']['ownership_authenticated'])
        self.assertEqual((self.output/'a.json').read_bytes(),(self.work/'a.json').read_bytes())

    def test_current_drift_is_distinct_from_previous_verified_claim_and_missing_stage_is_allowed(self):
        report=self.copy()
        (self.output/'a.json').write_bytes(b'9\n')
        checked=copycheck.check_copy(report,self.output)
        self.assertFalse(checked['ok'])
        self.assertEqual(checked['files'][0]['target']['status'],'modified')
        self.assertTrue(checked['files'][0]['reported']['verified'])
        self.assertTrue(checked['reported']['data_complete'])
        entry=report['files'][1]
        entry['staging_path']=str(self.output/'nested/.checkpoint-copy-missing.tmp')
        (self.output/'a.json').write_bytes((self.work/'a.json').read_bytes())
        self.assertTrue(copycheck.check_copy(report,self.output)['ok'])
        self.assertEqual(copycheck.check_copy(report,self.output)['files'][1]['staging']['status'],'missing')

    def test_old_windows_root_and_stage_are_only_labels_not_host_filesystem_inputs(self):
        report=self.capture_failure()
        old=Path(report['output'])
        for entry in report['files']:
            if entry['staging_path']:
                relative=Path(entry['staging_path']).relative_to(old).as_posix()
                entry['staging_path']='Z:/offline-copy/'+relative
        report['output']='Z:/offline-copy'
        resolve=Path.resolve
        def guarded(path,*args,**kwargs):
            if str(path).startswith('Z:'):
                raise AssertionError('reported root must not be resolved')
            return resolve(path,*args,**kwargs)
        with mock.patch.object(Path,'resolve',guarded):
            checked=copycheck.check_copy(report,self.output)
        self.assertEqual(checked['files'][0]['target']['status'],'ok')
        self.assertEqual(checked['files'][1]['staging']['status'],'modified')
        self.assertEqual(checked['reported']['output'],'Z:/offline-copy')

    def test_all_referenced_shapes_and_collisions_are_rejected_before_directory_access(self):
        original=self.copy()
        changes=[lambda r:r.update(format_version=True),lambda r:r.update(files=[]),
                 lambda r:r.update(output='relative'),lambda r:r.update(output_created=1),
                 lambda r:r['files'][0].update(path='../outside'),lambda r:r['files'][0].update(path='/absolute'),
                 lambda r:r['files'][0].update(path='a/./b'),lambda r:r['files'][0].update(path='.'),
                 lambda r:r['files'][0].update(expected={'bytes':True,'sha256':'a'*64}),
                 lambda r:r['files'][0].update(phase=[]),lambda r:r['files'][0].update(published=1),
                 lambda r:r['files'][0].update(verified=1),lambda r:r['files'][0].update(published=None),
                 lambda r:r['files'][0].update(staging_path=str(self.root/'.checkpoint-copy-outside.tmp')),
                 lambda r:r['files'][0].update(staging_path=str(self.output/'nested/.checkpoint-copy-wrong.tmp')),
                 lambda r:r['files'][0].update(staging_path=str(self.output/'ordinary.tmp')),
                 lambda r:r['files'][1].update(path='A.JSON'),lambda r:r['files'][1].update(path='a.json/child'),
                 lambda r:r.update(data_complete=False),lambda r:r.update(phase='copying'),
                 lambda r:r['files'][0].update(phase='staging'),lambda r:r['files'][0].pop('staging_path')]
        for change in changes:
            damaged=deepcopy(original)
            change(damaged)
            with self.subTest(change=changes.index(change)),mock.patch.object(copycheck,'resolve_mapped_workdir',side_effect=AssertionError('validation must precede root IO')):
                with self.assertRaises(WorkflowError):
                    copycheck.check_copy(damaged,self.output)
        with self.assertRaises(WorkflowError):
            copycheck.check_copy({'copy':original,'type':'other','error':'bad'},self.output)

    def test_resource_limits_and_invalid_roots_do_not_create_paths(self):
        report=self.copy()
        for limit in (True,0,10001,1.5):
            with self.subTest(limit=limit),self.assertRaises(WorkflowError):
                copycheck.check_copy(report,self.root/'missing',max_entries=limit)
        for kind in ('files','label','total'):
            bad=deepcopy(report)
            if kind=='files': bad['files']=[deepcopy(bad['files'][0]) for _ in range(1001)]
            elif kind=='label': bad['files'][0]['path']='a'*4097
            else:
                bad['files']=[{**bad['files'][0],'path':str(i)+'x'*3000} for i in range(1000)]
            with self.subTest(kind=kind),self.assertRaises(WorkflowError),mock.patch.object(copycheck,'resolve_mapped_workdir',side_effect=AssertionError('no root IO')):
                copycheck.check_copy(bad,self.root/'missing')
        with self.assertRaises(WorkflowError):
            copycheck.check_copy(report,self.root/'missing')
        self.assertFalse((self.root/'missing').exists())

    def test_loader_accepts_utf8_bom_and_rejects_duplicate_nonfinite_nonregular_and_oversize(self):
        report=self.copy()
        path=self.root/'report.json'
        path.write_text(json.dumps(report),encoding='utf-8-sig')
        self.assertEqual(copycheck.load_copy_report(path),report)
        for raw in ('{"format":1,"format":2}','{"ignored":NaN}','{"ignored":{"x":1,"x":2}}'):
            path.write_text(raw,encoding='utf-8')
            with self.assertRaises(WorkflowError):
                copycheck.load_copy_report(path)
        path.write_bytes(b'x'*33)
        with mock.patch.object(copycheck,'_MAX_REPORT_BYTES',32),self.assertRaises(WorkflowError):
            copycheck.load_copy_report(path)
        with self.assertRaises(WorkflowError):
            copycheck.load_copy_report(self.output)

    def test_loader_observable_growth_is_rejected(self):
        path=self.root/'report.json'
        path.write_bytes(b'{}')
        opening=Path.open
        class Changed:
            def __enter__(self):
                self.stream=opening(path,'rb')
                return self
            def __exit__(self,*args): self.stream.close()
            def fileno(self): return self.stream.fileno()
            def read(self,count):
                data=self.stream.read(count)
                with opening(path,'ab') as writer: writer.write(b' ')
                return data
        def open_changed(p,*args,**kwargs):
            return Changed() if p==path and args==('rb',) else opening(p,*args,**kwargs)
        with mock.patch.object(Path,'open',open_changed),self.assertRaises(WorkflowError):
            copycheck.load_copy_report(path)

    def test_entry_limit_counts_known_files_and_directories_and_does_not_hide_truncation(self):
        report=self.copy()
        (self.output/'extra').mkdir()
        (self.output/'extra/more.bin').write_bytes(b'unknown')
        checked=copycheck.check_copy(report,self.output,max_entries=1)
        self.assertTrue(checked['selected_bytes_match'])
        self.assertFalse(checked['ok'])
        self.assertEqual(checked['inventory']['scanned_entries'],1)
        self.assertFalse(checked['inventory']['complete'])
        complete=copycheck.check_copy(report,self.output,max_entries=100)
        self.assertTrue(complete['ok'])
        self.assertEqual({e['path'] for e in complete['inventory']['unlisted']},{'extra','extra/more.bin'})

    def test_directory_failures_preserve_results_and_mark_inventory_incomplete(self):
        report=self.copy()
        foreign=self.output/'unlisted-directory'
        foreign.mkdir()
        scan=os.scandir
        def denied(path):
            if Path(path)==foreign: raise PermissionError('injected unreadable directory')
            return scan(path)
        before=self.snapshot(self.output)
        with mock.patch.object(copycheck.os,'scandir',side_effect=denied):
            checked=copycheck.check_copy(report,self.output)
        self.assertTrue(checked['selected_bytes_match'])
        self.assertFalse(checked['ok'])
        self.assertFalse(checked['inventory']['complete'])
        self.assertEqual(checked['inventory']['errors'][0]['path'],'unlisted-directory')
        self.assertEqual(self.snapshot(self.output),before)

    def test_reparse_points_are_not_opened_or_traversed_on_any_platform(self):
        report=self.copy()
        foreign=self.output/'junction'
        foreign.mkdir()
        (foreign/'unlisted.bin').write_bytes(b'outside-like content')
        scan=os.scandir
        self.assertTrue(copycheck._link(SimpleNamespace(st_mode=stat.S_IFDIR,st_file_attributes=0x400)))
        class Entries:
            def __init__(self,path): self.path=Path(path)
            def __enter__(self):
                self.stream=scan(self.path)
                def items():
                    for entry in self.stream:
                        if self.path==foreign.parent and entry.name==foreign.name:
                            yield SimpleNamespace(name=entry.name,stat=lambda **kw:SimpleNamespace(st_mode=stat.S_IFDIR,st_file_attributes=0x400))
                        else:
                            yield entry
                return items()
            def __exit__(self,*args): self.stream.close()
        def guarded(path):
            if Path(path)==foreign: raise AssertionError('must not traverse links')
            return Entries(path)
        with mock.patch.object(copycheck.os,'scandir',side_effect=guarded):
            checked=copycheck.check_copy(report,self.output)
        self.assertTrue(checked['ok'])
        self.assertIn({'path':'junction','kind':'link'},checked['inventory']['unlisted'])
        target=self.output/'a.json'
        lstat=Path.lstat
        def linked(path,*args,**kwargs):
            if path==target: return SimpleNamespace(st_mode=stat.S_IFREG,st_file_attributes=0x400)
            return lstat(path,*args,**kwargs)
        with mock.patch.object(Path,'lstat',linked):
            checked=copycheck.check_copy(report,self.output)
        self.assertFalse(checked['ok'])
        self.assertEqual(checked['files'][0]['target']['status'],'link')

    def test_native_symlink_target_and_unlisted_directory_are_not_followed(self):
        report=self.copy()
        target=self.output/'a.json'
        target.unlink()
        try:
            target.symlink_to(self.work/'a.json')
            (self.output/'linkdir').symlink_to(self.work,target_is_directory=True)
        except OSError as exc:
            self.skipTest(f'native symbolic link unavailable: {exc}')
        checked=copycheck.check_copy(report,self.output)
        self.assertFalse(checked['ok'])
        self.assertEqual(checked['files'][0]['target']['status'],'link')
        self.assertIn({'path':'linkdir','kind':'link'},checked['inventory']['unlisted'])
        self.assertFalse(any(e['path'].startswith('linkdir/') for e in checked['inventory']['unlisted']))

    def test_fifo_and_directories_are_reported_without_opening_content(self):
        report=self.copy()
        target=self.output/'a.json'
        target.unlink()
        target.mkdir()
        checked=copycheck.check_copy(report,self.output)
        self.assertEqual(checked['files'][0]['target']['status'],'not_file')
        if hasattr(os,'mkfifo'):
            target.rmdir()
            os.mkfifo(target)
            self.assertEqual(copycheck.check_copy(report,self.output)['files'][0]['target']['status'],'not_file')
