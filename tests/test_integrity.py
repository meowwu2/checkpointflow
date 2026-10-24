from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.integrity import check_run
from checkpointflow.journal import Journal
from checkpointflow.locking import run_lock
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.runner import run_workflow


class IntegrityTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.database = self.directory / "state" / "journal.sqlite"
        self.workdir = self.directory / "work"
        self.run_id = "integrity"

    def start(self, path="artifact.json"):
        workflow = parse_workflow({"name": "integrity", "tasks": [
            {"id": "output", "op": "write_json", "params": {"path": path, "data": {"value": 1}}}
        ]})
        result = run_workflow(workflow, self.database, self.workdir, self.run_id)
        return result["tasks"]["output"]["result"]

    def set_result(self, result):
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE tasks SET result_json = ? WHERE task_id = 'output'",
                               (json.dumps(result),))
            connection.commit()

    def test_invalid_recorded_metadata_never_reads_an_artifact(self):
        good = self.start()
        invalid = [None, [], {}, {**good, "bytes": True}, {**good, "bytes": -1},
                   {**good, "sha256": "g" * 64}, {**good, "sha256": "abcd"},
                   {**good, "path": None}, {**good, "path": "../outside.json"},
                   {**good, "path": str(self.directory / "outside.json")},
                   {**good, "path": "./artifact.json"}, {**good, "path": "."},
                   {**good, "path": "bad\0path"}]
        for result in invalid:
            with self.subTest(result=result):
                self.set_result(result)
                with mock.patch("checkpointflow.integrity._observe",
                                side_effect=AssertionError("invalid metadata must not read files")):
                    report = check_run(self.database, self.run_id)
                entry = report["artifacts"][0]
                self.assertEqual(entry["status"], "invalid")
                self.assertIsNone(entry["expected"])
                self.assertIsNone(entry["observed"])
                self.assertFalse(report["ok"])

    def test_file_permission_failure_is_reported_without_checkpoint_changes(self):
        self.start()
        with Journal(self.database, read_only=True) as journal:
            before = journal.read_run_snapshot(self.run_id), journal.events(self.run_id)
        with mock.patch.object(Path, "open", side_effect=PermissionError("injected read denial")):
            report = check_run(self.database, self.run_id)
        self.assertEqual(report["artifacts"][0]["status"], "unreadable")
        self.assertIn("read denial", report["artifacts"][0]["error"])
        with Journal(self.database, read_only=True) as journal:
            self.assertEqual((journal.read_run_snapshot(self.run_id), journal.events(self.run_id)), before)

    def test_check_does_not_take_the_execution_lock(self):
        self.start()
        with run_lock(self.database, self.run_id):
            self.assertTrue(check_run(self.database, self.run_id)["ok"])

    def test_missing_work_directory_is_not_recreated(self):
        self.start()
        (self.workdir / "artifact.json").unlink()
        self.workdir.rmdir()
        report = check_run(self.database, self.run_id)
        self.assertEqual(report["artifacts"][0]["status"], "missing")
        self.assertFalse(self.workdir.exists())

    def test_backslash_path_retains_host_publishing_semantics(self):
        recorded = self.start(r"dir\name.json")
        report = check_run(self.database, self.run_id)
        self.assertTrue(report["ok"])
        self.assertEqual(report["artifacts"][0]["path"], recorded["path"])

    def test_hash_file_results_are_inputs_not_published_artifacts(self):
        self.workdir.mkdir()
        (self.workdir / "input.bin").write_bytes(b"input")
        workflow = parse_workflow({"name": "hash-only", "tasks": [
            {"id": "read", "op": "hash_file", "params": {"path": "input.bin"}}
        ]})
        run_workflow(workflow, self.database, self.workdir, self.run_id)
        (self.workdir / "input.bin").write_bytes(b"different")
        report = check_run(self.database, self.run_id)
        self.assertTrue(report["ok"])
        self.assertEqual(report["artifacts"], [])
        self.assertEqual(report["summary"]["checked"], 0)
        self.assertEqual(report["skipped"], [{"task_id": "read", "reason": "not_output"}])

    @unittest.skipUnless(hasattr(os, "mkfifo"), "named pipes require POSIX")
    def test_fifo_is_reported_without_opening_it(self):
        self.start()
        target = self.workdir / "artifact.json"
        target.unlink()
        os.mkfifo(target)
        with mock.patch.object(Path, "open", side_effect=AssertionError("must not open FIFO")):
            report = check_run(self.database, self.run_id)
        self.assertEqual(report["artifacts"][0]["status"], "not_file")

    def test_symlink_escape_is_invalid_even_if_outside_content_matches(self):
        recorded = self.start()
        target = self.workdir / "artifact.json"
        outside = self.directory / "outside.json"
        outside.write_bytes(target.read_bytes())
        target.unlink()
        try:
            target.symlink_to(outside)
        except OSError:
            self.skipTest("symlink creation is unavailable on this host")
        report = check_run(self.database, self.run_id)
        self.assertEqual(report["artifacts"][0]["status"], "invalid")
        self.assertEqual(sha256(outside.read_bytes()).hexdigest(), recorded["sha256"])

    def test_observable_edit_during_read_is_reported_as_unreadable(self):
        self.start()
        original_open = Path.open
        target = self.workdir / "artifact.json"

        class EditingReader:
            def __init__(self, stream):
                self.stream = stream
                self.edited = False

            def __enter__(self):
                self.stream.__enter__()
                return self

            def __exit__(self, *args):
                return self.stream.__exit__(*args)

            def fileno(self):
                return self.stream.fileno()

            def read(self, size):
                chunk = self.stream.read(size)
                if not self.edited:
                    self.edited = True
                    with original_open(target, "ab") as writer:
                        writer.write(b"changed")
                return chunk

        def editing_open(path, *args, **kwargs):
            return EditingReader(original_open(path, *args, **kwargs))

        with mock.patch.object(Path, "open", editing_open):
            report = check_run(self.database, self.run_id)
        self.assertEqual(report["artifacts"][0]["status"], "unreadable")
        self.assertIn("changed", report["artifacts"][0]["error"])

    def test_missing_checkpoint_is_a_command_error_without_file_repair(self):
        self.start()
        target = self.workdir / "artifact.json"
        content = target.read_bytes()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("DELETE FROM tasks WHERE task_id = 'output'")
            connection.commit()
        with self.assertRaisesRegex(WorkflowError, "checkpoints"):
            check_run(self.database, self.run_id)
        self.assertEqual(target.read_bytes(), content)
