"""Explicit historical-version choices are independent copying diagnostics."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from unittest import mock

import checkpointflow.filecheck as filecheck
from checkpointflow.exporting import export_run
from checkpointflow.integrity import preflight_mapped_run
from checkpointflow.journal import Journal, _SCHEMA, _ADD_RETRY_DEADLINE
from checkpointflow.locking import run_lock
from checkpointflow.manifest import build_manifest
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.runner import run_workflow


class SelectedFileTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local/test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.db = self.root / "journal.sqlite"
        self.work = self.root / "original"
        self.target = self.root / "candidate"
        self.work.mkdir()
        (self.work / "input.bin").write_bytes(b"before")
        read = {"path":"input.bin", "superseded_by":"writer"}
        workflow = parse_workflow({"name":"selected-files", "tasks":[
            {"id":"reader", "op":"hash_file", "params":read},
            {"id":"reader2", "op":"hash_file", "needs":["reader"], "params":read},
            {"id":"writer", "op":"write_json", "needs":["reader","reader2"], "params":{"path":"input.bin","data":42}},
            {"id":"gate", "op":"fail_once", "needs":["writer"]},
            {"id":"report", "op":"collect", "needs":["gate"], "params":{"path":"report.json"}},
            {"id":"unread", "op":"hash_file", "needs":["gate"], "params":{"path":"unread.bin", "expected":{"bytes":6,"sha256":sha256(b'before').hexdigest()}}},
        ]})
        self.assertEqual(run_workflow(workflow,self.db,self.work,"source",jobs=2)["status"],"failed")
        shutil.copytree(self.work,self.target)

    def verify(self, *tasks):
        return filecheck.verify_files(self.db,"source",self.target,task_ids=tasks)

    def files(self):
        return {p.relative_to(self.target).as_posix():(p.read_bytes(),p.stat().st_mtime_ns)
                for p in self.target.rglob('*') if p.is_file()}

    def test_writer_and_reader_choose_different_historical_versions_without_guessing_latest(self):
        versions = build_manifest(self.db,"source",task_ids=("reader","writer"))["files"][0]["versions"]
        self.assertEqual(versions[-1]["references"][0]["task_id"],"reader")  # Sorted last is the old version here.
        before, files = export_run(self.db,"source"), self.files()
        writer = self.verify("writer")
        self.assertTrue(writer["ok"])
        self.assertEqual(writer["summary"]["checked"],1)
        self.assertEqual(writer["files"][0]["references"][0]["task_id"],"writer")
        reader = self.verify("reader")
        self.assertFalse(reader["ok"])
        self.assertEqual(reader["files"][0]["status"],"modified")
        self.assertEqual(reader["files"][0]["expected"]["sha256"],sha256(b'before').hexdigest())
        self.assertEqual(export_run(self.db,"source"),before)
        self.assertEqual(self.files(),files)

    def test_selected_old_bytes_can_match_without_authorizing_full_recovery(self):
        (self.target/'input.bin').write_bytes(b'before')  # Explicitly prepare a copy of the old historical version.
        result=self.verify('reader')
        self.assertTrue(result['ok'])
        self.assertFalse(result['scope']['execution_admission'])
        self.assertFalse(result['scope']['declared_paths_checked'])
        self.assertEqual(result['supersessions'][0]['status'],'declared_unverified')
        self.assertFalse(preflight_mapped_run(self.db,'source',self.target)['ok'])

    def test_conflicting_versions_fail_before_target_resolution_or_file_reads(self):
        with mock.patch.object(filecheck,'resolve_mapped_workdir',side_effect=AssertionError('target accessed')):
            with self.assertRaisesRegex(WorkflowError,'different historical versions'):
                self.verify('reader','writer')

    def test_same_version_references_are_checked_once(self):
        (self.target/'input.bin').write_bytes(b'before')
        from checkpointflow.fingerprints import observe_file
        with mock.patch('checkpointflow.integrity._observe',side_effect=observe_file) as observed:
            result=self.verify('reader2','reader')
        self.assertTrue(result['ok'])
        self.assertEqual(observed.call_count,1)
        self.assertEqual([r['task_id'] for r in result['files'][0]['references']],['reader','reader2'])

    def test_unobserved_input_and_pending_output_cannot_be_used_as_historical_evidence(self):
        for task in ('unread','report'):
            with self.subTest(task=task), mock.patch.object(filecheck,'resolve_mapped_workdir',side_effect=AssertionError('target accessed')):
                with self.assertRaisesRegex(WorkflowError,'successful recorded'):
                    self.verify(task)

    def test_explicit_selection_is_required_before_any_database_creation(self):
        missing=self.root/'missing/journal.sqlite'
        for choice in (None,(),[],('writer','writer'),('writer',True)):
            with self.subTest(choice=choice):
                with self.assertRaises(WorkflowError):
                    filecheck.verify_files(missing,'source',self.target,task_ids=choice)
        self.assertFalse(missing.parent.exists())

    def test_missing_and_nonregular_files_are_distinguished(self):
        path=self.target/'input.bin'
        path.unlink()
        missing=self.verify('writer')
        self.assertEqual(missing['files'][0]['status'],'missing')
        self.assertFalse(missing['ok'])
        path.mkdir()
        nonregular=self.verify('writer')
        self.assertEqual(nonregular['files'][0]['status'],'not_file')
        self.assertIsNone(nonregular['files'][0]['observed'])

    def test_same_bytes_retargeted_to_another_path_are_not_opened(self):
        other=self.target/'other.bin'
        shutil.copy2(self.target/'input.bin',other)
        with mock.patch.object(filecheck,'safe_path',return_value=other), \
                mock.patch('checkpointflow.integrity._observe',side_effect=AssertionError('retargeted file read')):
            result=self.verify('writer')
        self.assertFalse(result['ok'])
        self.assertEqual(result['files'][0]['status'],'retargeted')
        self.assertEqual(result['files'][0]['resolved_path'],'other.bin')
        self.assertIsNone(result['files'][0]['observed'])

    def test_native_symlink_retarget_and_escape_are_rejected_without_content_reads(self):
        path=self.target/'input.bin'
        other=self.target/'other.bin'
        shutil.copy2(path,other)
        path.unlink()
        try:
            path.symlink_to(other)
        except (OSError,NotImplementedError) as exc:
            self.skipTest(f'native symbolic link unavailable: {exc}')
        with mock.patch('checkpointflow.integrity._observe',side_effect=AssertionError('link content read')):
            self.assertEqual(self.verify('writer')['files'][0]['status'],'retargeted')
        path.unlink()
        outside=self.root/'outside.bin'
        outside.write_bytes(other.read_bytes())
        path.symlink_to(outside)
        with mock.patch('checkpointflow.integrity._observe',side_effect=AssertionError('outside content read')):
            self.assertEqual(self.verify('writer')['files'][0]['status'],'invalid')

    def test_read_errors_and_control_interrupt_keep_log_and_files_unchanged(self):
        raw, files=self.db.read_bytes(),self.files()
        with mock.patch('checkpointflow.integrity._observe',side_effect=OSError('injected read error')):
            result=self.verify('writer')
        self.assertEqual(result['files'][0]['status'],'unreadable')
        with mock.patch('checkpointflow.integrity._observe',side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.verify('writer')
        self.assertEqual(self.db.read_bytes(),raw)
        self.assertEqual(self.files(),files)
        self.assertTrue(self.verify('writer')['ok'])

    def test_offline_foreign_root_and_execution_lock_do_not_affect_selected_checks(self):
        with closing(sqlite3.connect(self.db)) as db:
            snapshot=json.loads(db.execute('SELECT workflow_json FROM runs').fetchone()[0])
            snapshot['workdir']='/foreign/work' if Path('C:/').is_absolute() else 'Z:/foreign/work'
            db.execute('UPDATE runs SET workflow_json=?',(json.dumps(snapshot),))
            db.commit()
        offline=self.root/'offline-original'
        self.assertTrue(self.work.resolve().is_relative_to(self.root))
        self.assertTrue(offline.absolute().is_relative_to(self.root))
        self.work.rename(offline)
        raw=self.db.read_bytes()
        with run_lock(self.db,'source'):
            result=self.verify('writer')
        self.assertTrue(result['ok'])
        self.assertEqual(result['run']['workdir'],snapshot['workdir'])
        self.assertEqual(self.db.read_bytes(),raw)
        self.assertFalse(self.work.exists())

    def test_unselected_files_and_oversized_results_are_not_dependencies(self):
        with closing(sqlite3.connect(self.db)) as db:
            db.execute("UPDATE tasks SET result_json=? WHERE task_id='reader'",('not JSON'*10000,))
            db.commit()
        from checkpointflow.fingerprints import observe_file
        with mock.patch('checkpointflow.integrity._observe',side_effect=observe_file) as observed:
            self.assertTrue(self.verify('writer')['ok'])
        self.assertEqual([call.args[0].name for call in observed.call_args_list],['input.bin'])

    def test_captured_manifest_is_not_reread_after_a_real_wal_commit(self):
        captured=build_manifest(self.db,'source',task_ids=('writer',))
        def advance(*args,**kwargs):
            with closing(sqlite3.connect(self.db)) as db:
                result=json.loads(db.execute("SELECT result_json FROM tasks WHERE task_id='writer'").fetchone()[0])
                result['sha256']=sha256(b'changed').hexdigest()
                db.execute("UPDATE tasks SET attempts=2,result_json=? WHERE task_id='writer'",(json.dumps(result),))
                db.commit()
            return captured
        with mock.patch.object(filecheck,'build_manifest',side_effect=advance) as capture:
            report=self.verify('writer')
        self.assertEqual(capture.call_count,1)
        self.assertTrue(report['ok'])
        self.assertEqual(report['files'][0]['references'][0]['attempts'],1)
        self.assertFalse(self.verify('writer')['ok'])
        self.assertEqual(captured['files'][0]['versions'][0]['references'][0]['attempts'],1)

    def test_real_v1_v2_logs_preserve_version_bytes_and_results(self):
        expected=self.verify('writer')
        for version in (1,2):
            path=self.root/f'v{version}.sqlite'
            with closing(sqlite3.connect(self.db)) as src,closing(sqlite3.connect(path)) as dst:
                for statement in _SCHEMA:
                    dst.execute(statement)
                if version==2:
                    dst.execute(_ADD_RETRY_DEADLINE)
                dst.executemany('INSERT INTO runs VALUES (?,?,?,?)',src.execute('SELECT id,workflow_digest,workflow_json,status FROM runs'))
                cols='run_id,task_id,position,status,attempts,result_json,error'+(',retry_not_before' if version==2 else '')
                dst.executemany('INSERT INTO tasks VALUES ('+','.join('?' for _ in cols.split(','))+')',src.execute('SELECT '+cols+' FROM tasks'))
                dst.executemany('INSERT INTO events VALUES (?,?,?,?,?,?)',src.execute('SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events'))
                dst.execute(f'PRAGMA user_version={version}')
                dst.commit()
            raw=path.read_bytes()
            self.assertEqual(filecheck.verify_files(path,'source',self.target,task_ids=('writer',)),expected)
            self.assertEqual(path.read_bytes(),raw)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute('PRAGMA user_version').fetchone()[0],version)

    def test_invalid_candidates_and_database_overlap_never_create_paths(self):
        for target in (None,'',self.root/'missing',self.db,self.root):
            with self.subTest(target=target):
                with self.assertRaises(WorkflowError):
                    filecheck.verify_files(self.db,'source',target,task_ids=('writer',))
        self.assertFalse((self.root/'missing').exists())

    def test_incompatible_historical_labels_fail_before_resolving_candidate(self):
        labels=['C:/foreign.bin']
        if os.name=='nt':
            labels+=['input.bin:stream','CON','tail.','tail ','literal\\name.bin']
        for label in labels:
            with self.subTest(label=label):
                with closing(sqlite3.connect(self.db)) as db:
                    result=json.loads(db.execute("SELECT result_json FROM tasks WHERE task_id='writer'").fetchone()[0])
                    result['path']=label
                    db.execute("UPDATE tasks SET result_json=? WHERE task_id='writer'",(json.dumps(result),))
                    db.commit()
                with mock.patch.object(filecheck,'resolve_mapped_workdir',side_effect=AssertionError('candidate accessed')):
                    with self.assertRaises(WorkflowError):
                        self.verify('writer')

    def test_historical_resolved_label_is_used_instead_of_the_declared_alias(self):
        # Disclosed metadata fixture models an old resolved alias; no native link is claimed here.
        renamed=self.target/'historical.bin'
        shutil.copy2(self.target/'input.bin',renamed)
        with closing(sqlite3.connect(self.db)) as db:
            result=json.loads(db.execute("SELECT result_json FROM tasks WHERE task_id='writer'").fetchone()[0])
            result['path']='historical.bin'
            db.execute("UPDATE tasks SET result_json=? WHERE task_id='writer'",(json.dumps(result),))
            db.commit()
        report=self.verify('writer')
        self.assertTrue(report['ok'])
        self.assertEqual(report['files'][0]['path'],'historical.bin')
        self.assertEqual(report['files'][0]['references'][0]['declared_path'],'input.bin')
        self.assertFalse(report['scope']['declared_paths_checked'])
