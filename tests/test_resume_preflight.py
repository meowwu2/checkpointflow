"""Exercise optional file evidence admission at the locked recovery boundary."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.integrity import preflight_run
from checkpointflow.journal import Journal, _SCHEMA
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, parse_workflow
import checkpointflow.runner as runner


class ResumePreflightTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name).resolve()
        self.database = self.directory / "journal.sqlite"
        self.workdir = self.directory / "work"
        self.workdir.mkdir()
        self.run_id = "resume-preflight"

    def start_failed(self):
        (self.workdir / "source.bin").write_bytes(b"before")
        workflow = parse_workflow({"name": "resume-preflight", "tasks": [
            {"id": "reader", "op": "hash_file", "params": {"path": "source.bin"}},
            {"id": "output", "op": "write_json", "needs": ["reader"],
             "params": {"path": "published.json", "data": {"value": 1}}},
            {"id": "gate", "op": "fail_once", "needs": ["output"]},
            {"id": "report", "op": "collect", "needs": ["gate", "reader"],
             "params": {"path": "report.json"}},
        ]})
        result = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assertEqual(result["status"], "failed")
        return result

    def snapshot(self, database=None):
        database = self.database if database is None else database
        with Journal(database, read_only=True) as journal:
            return journal.read_run_snapshot(self.run_id), journal.events(self.run_id)

    def file_state(self):
        return {path.name: (path.read_bytes(), path.stat().st_mtime_ns)
                for path in self.workdir.iterdir() if path.is_file()}

    def mark_gate_running(self):
        with Journal(self.database) as journal:
            self.assertEqual(journal.start_task(self.run_id, "gate"), 2)

    def legacy_copy(self):
        legacy = self.directory / "legacy.sqlite"
        with closing(sqlite3.connect(self.database)) as source, \
                closing(sqlite3.connect(legacy)) as destination:
            for statement in _SCHEMA:
                destination.execute(statement)
            destination.executemany("INSERT INTO runs VALUES (?, ?, ?, ?)", source.execute(
                "SELECT id, workflow_digest, workflow_json, status FROM runs"))
            destination.executemany("INSERT INTO tasks VALUES (?, ?, ?, ?, ?, ?, ?)", source.execute(
                "SELECT run_id,task_id,position,status,attempts,result_json,error FROM tasks"))
            destination.executemany("INSERT INTO events VALUES (?, ?, ?, ?, ?, ?)", source.execute(
                "SELECT seq,run_id,kind,task_id,payload_json,created_at FROM events"))
            destination.execute("PRAGMA user_version = 1")
            destination.commit()
        return legacy

    def test_drift_refusal_preserves_records_budget_and_files_then_restoration_resumes(self):
        failed = self.start_failed()
        source = self.workdir / "source.bin"
        source.write_bytes(b"after!")
        before = self.snapshot()
        files = self.file_state()
        database_bytes = self.database.read_bytes()
        with mock.patch("checkpointflow.runner.execute_operation", side_effect=AssertionError("operation started")):
            with self.assertRaises(runner.ResumePreflightError) as caught:
                runner.resume_run(self.database, self.run_id, preflight=True, jobs=2)
        self.assertEqual(caught.exception.report["summary"]["modified"], 1)
        self.assertEqual(caught.exception.report["inputs"][0]["status"], "modified")
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.file_state(), files)
        self.assertEqual(self.database.read_bytes(), database_bytes)

        source.write_bytes(b"before")
        resumed = runner.resume_run(self.database, self.run_id, preflight=True, jobs=2)
        self.assertEqual(resumed["status"], "succeeded")
        for task_id in ("reader", "output"):
            self.assertEqual(resumed["tasks"][task_id], failed["tasks"][task_id])
        self.assertEqual(resumed["tasks"]["gate"]["attempts"], 2)
        published = self.workdir / "published.json"
        self.assertEqual((published.read_bytes(), published.stat().st_mtime_ns), files[published.name])

    def test_real_v1_refusal_preserves_version_and_pass_upgrades_after_admission(self):
        failed = self.start_failed()
        legacy = self.legacy_copy()
        source = self.workdir / "source.bin"
        source.write_bytes(b"after!")
        before = self.snapshot(legacy)
        database_bytes = legacy.read_bytes()
        with self.assertRaises(runner.ResumePreflightError):
            runner.resume_run(legacy, self.run_id, preflight=True)
        self.assertEqual(legacy.read_bytes(), database_bytes)
        self.assertEqual(self.snapshot(legacy), before)
        with closing(sqlite3.connect(legacy)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone(), (1,))
            self.assertNotIn("retry_not_before", [row[1] for row in connection.execute("PRAGMA table_info(tasks)")])
        source.write_bytes(b"before")
        resumed = runner.resume_run(legacy, self.run_id, preflight=True)
        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["tasks"]["reader"], failed["tasks"]["reader"])
        with closing(sqlite3.connect(legacy)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone(), (3,))

    def test_refusal_does_not_recover_a_lingering_running_attempt(self):
        self.start_failed()
        self.mark_gate_running()
        (self.workdir / "source.bin").unlink()
        before = self.snapshot()
        with self.assertRaises(runner.ResumePreflightError):
            runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(before[0][1]["gate"]["status"], "running")
        self.assertEqual(before[0][1]["gate"]["attempts"], 2)

    def test_evidence_probe_owns_run_lock_and_lock_conflict_does_not_probe(self):
        self.start_failed()
        before = self.snapshot()

        def probe(database, run_id):
            self.assertEqual(self.snapshot(), before)
            with self.assertRaises(RunLockedError):
                with run_lock(self.database, self.run_id):
                    pass
            return preflight_run(database, run_id)

        with mock.patch("checkpointflow.runner.preflight_run", side_effect=probe) as checked:
            result = runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertEqual(result["status"], "succeeded")
        checked.assert_called_once()
        unchanged = self.snapshot()
        with run_lock(self.database, self.run_id), \
                mock.patch("checkpointflow.runner.preflight_run", side_effect=AssertionError("lockless probe")):
            with self.assertRaises(RunLockedError):
                runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertEqual(self.snapshot(), unchanged)

    def test_unobserved_input_can_take_its_first_successful_read(self):
        workflow = parse_workflow({"name": "unobserved", "tasks": [
            {"id": "reader", "op": "hash_file", "params": {"path": "later.bin"}},
        ]})
        failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assertEqual(failed["tasks"]["reader"]["attempts"], 1)
        (self.workdir / "later.bin").write_bytes(b"available now")
        evidence = preflight_run(self.database, self.run_id)
        self.assertEqual(evidence["summary"]["checked"], 0)
        self.assertEqual(evidence["summary"]["unobserved_inputs"], 1)
        result = runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["tasks"]["reader"]["attempts"], 2)

    def test_cancellation_committed_during_probe_wins_over_drift_and_probe_errors(self):
        for raise_error in (False, True):
            with self.subTest(probe_raises=raise_error):
                self.database = self.directory / f"cancel-{raise_error}.sqlite"
                self.start_failed()
                self.mark_gate_running()
                (self.workdir / "source.bin").write_bytes(b"after!")
                before = self.snapshot()

                def cancel_during_probe(database, run_id):
                    evidence = preflight_run(database, run_id)
                    self.assertFalse(evidence["ok"])
                    pending = runner.cancel_run(database, run_id)
                    self.assertTrue(pending["cancel_requested"])
                    if raise_error:
                        raise WorkflowError("probe failed after cancellation")
                    return evidence

                with mock.patch("checkpointflow.runner.preflight_run", side_effect=cancel_during_probe), \
                        mock.patch("checkpointflow.runner.execute_operation", side_effect=AssertionError("claim after cancel")):
                    result = runner.resume_run(self.database, self.run_id, preflight=True)
                self.assertEqual(result["status"], "cancelled")
                self.assertEqual(result["tasks"]["gate"]["attempts"], 2)
                self.assertEqual(result["tasks"]["reader"], before[0][1]["reader"])
                self.assertFalse((self.workdir / "report.json").exists())

    def test_terminal_and_pending_cancel_paths_bypass_file_probes(self):
        self.start_failed()
        succeeded = runner.resume_run(self.database, self.run_id)
        (self.workdir / "source.bin").unlink()
        before = self.snapshot()
        with mock.patch("checkpointflow.runner.preflight_run", side_effect=AssertionError("terminal probe")):
            self.assertEqual(runner.resume_run(self.database, self.run_id, preflight=True), succeeded)
        self.assertEqual(self.snapshot(), before)

        self.database = self.directory / "cancelled.sqlite"
        self.start_failed()
        cancelled = runner.cancel_run(self.database, self.run_id)
        before = self.snapshot()
        with mock.patch("checkpointflow.runner.preflight_run", side_effect=AssertionError("cancelled probe")):
            self.assertEqual(runner.resume_run(self.database, self.run_id, preflight=True), cancelled)
        self.assertEqual(self.snapshot(), before)

        self.database = self.directory / "pending-cancel.sqlite"
        self.start_failed()
        self.mark_gate_running()
        runner.cancel_run(self.database, self.run_id)
        with mock.patch("checkpointflow.runner.preflight_run", side_effect=AssertionError("cancel pending probe")):
            result = runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 2)

    def test_legitimate_later_overwrite_is_explicitly_conservative_and_default_can_resume(self):
        workflow = parse_workflow({"name": "ordered-overwrite", "tasks": [
            {"id": "first", "op": "write_json", "params": {"path": "shared.json", "data": 1}},
            {"id": "second", "op": "write_json", "needs": ["first"],
             "params": {"path": "shared.json", "data": 2}},
            {"id": "gate", "op": "fail_once", "needs": ["second"]},
        ]})
        failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        before = self.snapshot()
        with self.assertRaises(runner.ResumePreflightError) as caught:
            runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertEqual(caught.exception.report["summary"]["modified"], 1)
        self.assertEqual(self.snapshot(), before)
        result = runner.resume_run(self.database, self.run_id)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["tasks"]["first"], failed["tasks"]["first"])
        self.assertEqual(result["tasks"]["second"], failed["tasks"]["second"])
        self.assertEqual(json.loads((self.workdir / "shared.json").read_bytes()), 2)

    def test_non_boolean_option_is_rejected_before_creating_any_state(self):
        missing = self.directory / "missing" / "journal.sqlite"
        for value in (0, 1, None, "yes", [], {}):
            with self.subTest(value=value):
                with self.assertRaises(WorkflowError):
                    runner.resume_run(missing, self.run_id, preflight=value)
                self.assertFalse(missing.parent.exists())

    def test_keyboard_interrupt_in_probe_propagates_with_records_intact(self):
        self.start_failed()
        before = self.snapshot()
        interruption = KeyboardInterrupt()
        with mock.patch("checkpointflow.runner.preflight_run", side_effect=interruption):
            with self.assertRaises(KeyboardInterrupt) as caught:
                runner.resume_run(self.database, self.run_id, preflight=True)
        self.assertIs(caught.exception, interruption)
        self.assertEqual(self.snapshot(), before)
        with run_lock(self.database, self.run_id):
            pass
