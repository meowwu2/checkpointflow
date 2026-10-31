"""Persisted blocker reports preserve execution state and expose control limits."""

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.diagnostics import diagnose_run
from checkpointflow.journal import Journal, JournalError
from checkpointflow.model import WorkflowError, canonical_json, parse_workflow, workflow_digest


class DiagnosticTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "journal.sqlite"
        self.workdir = self.root / "work-never-created"

    def seed(self, tasks):
        workflow = parse_workflow({"name": "persisted-diagnosis", "tasks": tasks})
        journal = Journal(self.database)
        self.addCleanup(journal.close)
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        journal.initialize_run("selected", workflow_digest(workflow), snapshot,
                               tuple(task.id for task in workflow.tasks))
        return journal

    def test_mixed_snapshot_explains_immediate_dependencies_failures_and_counts(self):
        journal = self.seed([
            {"id": "report", "op": "collect", "needs": ["gate", "done"], "params": {"path": "out.json"}},
            {"id": "ready", "op": "fail_once"},
            {"id": "done", "op": "fail_once"},
            {"id": "gate", "op": "fail_once", "needs": ["done"]},
        ])
        journal.start_task("selected", "done")
        journal.succeed_task("selected", "done", {"preserved": True})
        journal.start_task("selected", "gate")
        journal.fail_task("selected", "gate", "RetryableOperationError: a string is not a retry decision")
        journal.finish_run("selected", "failed")
        before = journal.read_run_record("selected")

        report = diagnose_run(self.database, "selected", now=1000)

        self.assertEqual(list(report["tasks"]), ["done", "gate", "ready", "report"])
        self.assertEqual({key: value["reason"] for key, value in report["tasks"].items()},
                         {"done": "completed", "gate": "failed_attempt", "ready": "ready", "report": "dependencies"})
        self.assertEqual(report["tasks"]["report"]["blocked_by"], ["gate"])
        self.assertEqual(report["tasks"]["gate"]["error"], before[1]["gate"]["error"])
        self.assertIsNone(report["tasks"]["gate"]["max_attempts"])
        self.assertIsNone(report["tasks"]["gate"]["remaining_attempts"])
        self.assertNotIn("result", report["tasks"]["done"])
        self.assertEqual(report["evaluated_at"], 1000.0)
        self.assertEqual(report["counts"]["total"], 4)
        self.assertEqual(report["counts"]["started_attempts"], 2)
        self.assertEqual(report["counts"]["by_status"], {"pending": 2, "running": 0, "succeeded": 1, "failed": 1})
        self.assertEqual(sum(report["counts"]["by_reason"].values()), 4)
        self.assertEqual(len(report["counts"]["by_reason"]), 10)
        self.assertEqual(journal.read_run_record("selected"), before)

    def test_stored_retry_deadline_reports_wait_due_and_wall_clock_anomaly(self):
        journal = self.seed([{"id": "work", "op": "fail_once",
                              "retry": {"max_attempts": 3, "delay_seconds": 30}}])
        journal.start_task("selected", "work")
        journal.fail_task("selected", "work", "temporary")
        journal.schedule_retry("selected", "work", max_attempts=3, delay_seconds=30,
                               error_type="TransientError", not_before=1030)
        for observed, reason, wait in ((1000, "retry_wait", 30), (999, "retry_wait", 31),
                                       (998, "retry_clock_anomaly", 32), (1030, "ready", 0),
                                       (1040, "ready", 0)):
            with self.subTest(observed=observed):
                state = diagnose_run(self.database, "selected", now=observed)["tasks"]["work"]
                self.assertEqual(state["reason"], reason)
                self.assertEqual(state["retry_not_before"], 1030.0)
                self.assertEqual(state["wait_seconds"], wait)
                self.assertEqual(state["remaining_attempts"], 2)
                self.assertEqual(state["error"], "temporary")
        self.assertEqual(journal.task_states("selected")["work"]["attempts"], 1)

    def test_interrupted_last_attempt_is_exhausted_without_making_new_decisions(self):
        journal = self.seed([{"id": "work", "op": "fail_once", "retry": {"max_attempts": 1}}])
        journal.start_task("selected", "work")
        journal.recover_interrupted("selected")
        before = journal.read_run_record("selected")

        report = diagnose_run(self.database, "selected", now=1000)

        self.assertEqual(report["tasks"]["work"]["status"], "pending")
        self.assertEqual(report["tasks"]["work"]["reason"], "retry_exhausted")
        self.assertEqual(report["tasks"]["work"]["remaining_attempts"], 0)
        self.assertEqual(journal.read_run_record("selected"), before)
        self.assertNotIn("task_retry_exhausted", [event["kind"] for event in before[2]])

    def test_cancel_request_preserves_inflight_ownership_then_terminal_precedence(self):
        journal = self.seed([
            {"id": "done", "op": "fail_once"},
            {"id": "flight", "op": "fail_once", "retry": {"max_attempts": 1}},
            {"id": "later", "op": "fail_once", "needs": ["flight"]},
        ])
        journal.start_task("selected", "done")
        journal.succeed_task("selected", "done", {"saved": True})
        journal.start_task("selected", "flight")
        journal.request_cancel("selected")

        pending = diagnose_run(self.database, "selected", now=1000)

        self.assertTrue(pending["cancel_requested"])
        self.assertEqual(pending["tasks"]["done"]["reason"], "completed")
        self.assertEqual(pending["tasks"]["flight"]["reason"], "recorded_running")
        self.assertEqual(pending["tasks"]["flight"]["remaining_attempts"], 0)
        self.assertEqual(pending["tasks"]["later"]["reason"], "cancel_requested")
        self.assertEqual(pending["tasks"]["later"]["blocked_by"], ["flight"])
        journal.fail_task("selected", "flight", "real failure after request")
        journal.acknowledge_cancel("selected")
        before = journal.read_run_record("selected")
        terminal = diagnose_run(self.database, "selected", now=1000)
        self.assertEqual(terminal["status"], "cancelled")
        self.assertFalse(terminal["cancel_requested"])
        self.assertEqual(terminal["tasks"]["flight"]["reason"], "run_cancelled")
        self.assertEqual(terminal["tasks"]["flight"]["error"], "real failure after request")
        self.assertEqual(terminal["tasks"]["later"]["reason"], "run_cancelled")
        self.assertEqual(terminal["tasks"]["done"]["reason"], "completed")
        self.assertEqual(journal.read_run_record("selected"), before)

    def test_success_at_attempt_cap_is_completed_and_empty_run_counts_are_zero(self):
        journal = self.seed([{"id": "work", "op": "fail_once", "retry": {"max_attempts": 1}}])
        journal.start_task("selected", "work")
        journal.succeed_task("selected", "work", {"success": True})
        journal.finish_run("selected", "succeeded")
        completed = diagnose_run(self.database, "selected", now=0)
        self.assertEqual(completed["tasks"]["work"]["reason"], "completed")
        self.assertEqual(completed["tasks"]["work"]["remaining_attempts"], 0)
        empty = parse_workflow({"name": "empty", "tasks": []})
        snapshot = json.dumps({"workflow": json.loads(canonical_json(empty)), "workdir": str(self.workdir)})
        journal.initialize_run("empty", workflow_digest(empty), snapshot, ())
        journal.finish_run("empty", "succeeded")
        empty_report = diagnose_run(self.database, "empty", now=0)
        self.assertEqual(empty_report["tasks"], {})
        self.assertEqual(empty_report["counts"]["total"], 0)
        self.assertEqual(empty_report["counts"]["started_attempts"], 0)
        self.assertTrue(all(value == 0 for value in empty_report["counts"]["by_reason"].values()))

    def test_diagnosis_ignores_corrupt_results_history_and_inaccessible_workdir(self):
        journal = self.seed([{"id": "work", "op": "fail_once"}])
        journal.start_task("selected", "work")
        journal.succeed_task("selected", "work", {"saved": True})
        journal._db().execute("UPDATE tasks SET result_json = '{' WHERE run_id = 'selected'")
        journal._db().execute("UPDATE events SET payload_json = '{' WHERE run_id = 'selected'")
        original_resolve = Path.resolve

        def guard_workdir(path, *args, **kwargs):
            if path == self.workdir or self.workdir in path.parents:
                raise AssertionError("diagnosis resolved the work directory")
            return original_resolve(path, *args, **kwargs)

        with patch.object(Path, "resolve", guard_workdir), \
             patch("checkpointflow.journal._decode_json", side_effect=AssertionError("decoded stored results/history")):
            report = diagnose_run(self.database, "selected", now=1000)

        self.assertEqual(report["tasks"]["work"]["reason"], "completed")
        self.assertFalse(self.workdir.exists())
        self.assertNotIn("events", report)

    def test_missing_database_and_unknown_run_do_not_create_or_mutate_state(self):
        missing = self.root / "not-created" / "journal.sqlite"
        with self.assertRaisesRegex(WorkflowError, "journal does not exist"):
            diagnose_run(missing, "selected", now=0)
        self.assertFalse(missing.parent.exists())
        journal = self.seed([])
        before = journal.read_run_record("selected")
        with self.assertRaisesRegex(JournalError, "Unknown run"):
            diagnose_run(self.database, "missing", now=0)
        self.assertEqual(journal.read_run_record("selected"), before)

    def test_invalid_clock_values_fail_without_advancing_attempts_or_events(self):
        journal = self.seed([{"id": "work", "op": "fail_once"}])
        before = journal.read_run_record("selected")
        for value in (True, False, -1, "1000", float("nan"), float("inf"), 10**1000):
            with self.subTest(value_type=type(value).__name__):
                with self.assertRaisesRegex(WorkflowError, "diagnostic clock"):
                    diagnose_run(self.database, "selected", now=value)
        with patch("checkpointflow.diagnostics.time.time", return_value=None):
            with self.assertRaisesRegex(WorkflowError, "diagnostic clock"):
                diagnose_run(self.database, "selected")
        self.assertEqual(journal.read_run_record("selected"), before)

    def test_default_clock_is_sampled_once_after_snapshot_has_been_read(self):
        self.seed([])
        snapshot_read = []
        original = Journal.read_diagnostic_snapshot

        def observe(journal, run_id):
            value = original(journal, run_id)
            snapshot_read.append(True)
            return value

        def clock():
            self.assertEqual(snapshot_read, [True])
            return 1234.5

        with patch.object(Journal, "read_diagnostic_snapshot", observe), \
             patch("checkpointflow.diagnostics.time.time", side_effect=clock) as sampled:
            report = diagnose_run(self.database, "selected")
        self.assertEqual(report["evaluated_at"], 1234.5)
        sampled.assert_called_once_with()

    def test_malformed_checkpoint_types_are_not_silently_coerced(self):
        journal = self.seed([{"id": "work", "op": "fail_once"}])
        for column, value, message in (("attempts", 0.5, "stored attempts"),
                                        ("attempts", "corrupt", "stored attempts"),
                                        ("error", b"not text", "stored error")):
            with self.subTest(column=column, value=value):
                journal._db().execute(f"UPDATE tasks SET {column} = ? WHERE run_id = 'selected'", (value,))
                with self.assertRaisesRegex(WorkflowError, message):
                    diagnose_run(self.database, "selected", now=0)
                journal._db().execute("UPDATE tasks SET attempts = 0, error = NULL WHERE run_id = 'selected'")

    def test_deadline_without_retry_policy_is_rejected_instead_of_predicting_work(self):
        journal = self.seed([{"id": "work", "op": "fail_once"}])
        journal._db().execute("UPDATE tasks SET retry_not_before = 1000 WHERE run_id = 'selected'")
        with self.assertRaisesRegex(WorkflowError, "no retry policy"):
            diagnose_run(self.database, "selected", now=999)

    def test_pinned_identity_checkpoint_set_and_dependency_cycles_are_validated(self):
        journal = self.seed([{"id": "first", "op": "fail_once"}, {"id": "second", "op": "fail_once"}])
        original = journal.get_run("selected")
        journal._db().execute("UPDATE runs SET workflow_digest = 'changed' WHERE id = 'selected'")
        with self.assertRaisesRegex(WorkflowError, "fingerprint"):
            diagnose_run(self.database, "selected", now=0)
        journal._db().execute("UPDATE runs SET workflow_digest = ? WHERE id = 'selected'", (original["digest"],))
        journal._db().execute("UPDATE tasks SET task_id = 'renamed' WHERE task_id = 'second'")
        with self.assertRaisesRegex(WorkflowError, "checkpoints do not match"):
            diagnose_run(self.database, "selected", now=0)
        journal._db().execute("UPDATE tasks SET task_id = 'second' WHERE task_id = 'renamed'")
        cyclic = parse_workflow({"name": "cycle", "tasks": [
            {"id": "first", "op": "fail_once", "needs": ["second"]},
            {"id": "second", "op": "fail_once", "needs": ["first"]},
        ]})
        snapshot = json.dumps({"workflow": json.loads(canonical_json(cyclic)), "workdir": str(self.workdir)})
        journal._db().execute("UPDATE runs SET workflow_json = ?, workflow_digest = ? WHERE id = 'selected'",
                              (snapshot, workflow_digest(cyclic)))
        with self.assertRaisesRegex(WorkflowError, "dependency cycle"):
            diagnose_run(self.database, "selected", now=0)

    def test_impossible_terminal_checkpoints_are_reported_as_corruption(self):
        journal = self.seed([{"id": "work", "op": "fail_once"}])
        for run_status, task_status, flag, message in (
            ("succeeded", "pending", 0, "succeeded run"),
            ("succeeded", "succeeded", 1, "succeeded run"),
            ("cancelled", "running", 0, "cancelled run"),
            ("cancelled", "pending", 1, "cancelled run"),
        ):
            with self.subTest(run_status=run_status, task_status=task_status, flag=flag):
                journal._db().execute("UPDATE runs SET status = ?, cancel_requested = ? WHERE id = 'selected'",
                                      (run_status, flag))
                journal._db().execute("UPDATE tasks SET status = ? WHERE run_id = 'selected'", (task_status,))
                with self.assertRaisesRegex(WorkflowError, message):
                    diagnose_run(self.database, "selected", now=0)


if __name__ == "__main__":
    unittest.main()
