"""Verify cooperative cancellation at durable claim and result boundaries."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import checkpointflow.runner as runner
from checkpointflow.journal import Journal
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest
from checkpointflow.retry import RetryableOperationError


REPOSITORY = Path(__file__).resolve().parents[1]


class CancellationRunnerTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "cancel-runner"

    def workflow(self, *, retry=False):
        prepare = {"id": "prepare", "op": "write_json",
                   "params": {"path": "input.json", "data": {"value": "published"}}}
        if retry:
            prepare["retry"] = {"max_attempts": 3, "delay_seconds": 10}
        return parse_workflow({"name": "cooperative-cancel", "tasks": [
            prepare,
            {"id": "report", "op": "collect", "needs": ["prepare"],
             "params": {"path": "report.json"}},
        ]})

    def snapshot(self):
        with Journal(self.database, read_only=True) as journal:
            return journal.get_run(self.run_id), journal.task_states(self.run_id), journal.events(self.run_id)

    def initialize_pending(self, workflow=None):
        workflow = self.workflow() if workflow is None else workflow
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), snapshot,
                                   tuple(task.id for task in workflow.tasks))

    def assert_terminal_cancel(self, result):
        self.assertEqual(result["status"], "cancelled")
        self.assertIs(result["cancel_requested"], False)
        run, _, events = self.snapshot()
        self.assertEqual(run["status"], "cancelled")
        self.assertIs(run["cancel_requested"], False)
        self.assertEqual([event["kind"] for event in events].count("run_cancel_requested"), 1)
        self.assertEqual([event["kind"] for event in events].count("run_cancelled"), 1)
        self.assertEqual(events[-1]["kind"], "run_cancelled")

    def test_unclaimed_pending_run_cancels_immediately_without_creating_workdir(self):
        self.initialize_pending()
        before_tasks = self.snapshot()[1]

        cancelled = runner.cancel_run(self.database, self.run_id)

        self.assert_terminal_cancel(cancelled)
        self.assertEqual(cancelled["tasks"], before_tasks)
        self.assertTrue(all(task["attempts"] == 0 for task in cancelled["tasks"].values()))
        self.assertFalse(self.workdir.exists())
        before = self.snapshot()
        self.assertEqual(runner.cancel_run(self.database, self.run_id), cancelled)
        self.assertEqual(runner.resume_run(self.database, self.run_id), cancelled)
        self.assertEqual(self.snapshot(), before)

    def test_inactive_failed_run_cancels_without_resetting_success_or_failure_checkpoints(self):
        workflow = parse_workflow({"name": "failed-then-cancelled", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": 1}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
        ]})
        failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        source = self.workdir / "input.json"
        before_source = source.read_bytes(), source.stat().st_mtime_ns

        cancelled = runner.cancel_run(self.database, self.run_id)

        self.assert_terminal_cancel(cancelled)
        self.assertEqual(cancelled["tasks"], failed["tasks"])
        self.assertEqual(cancelled["tasks"]["gate"]["status"], "failed")
        self.assertEqual(cancelled["tasks"]["gate"]["attempts"], 1)
        self.assertEqual((source.read_bytes(), source.stat().st_mtime_ns), before_source)

    def test_claimed_operation_records_real_success_before_cancel_stops_dependents(self):
        original = runner.execute_operation
        requests = []

        def request_while_running(task, root, attempt, inputs):
            requests.append(runner.cancel_run(self.database, self.run_id))
            self.assertEqual(requests[-1]["status"], "running")
            self.assertIs(requests[-1]["cancel_requested"], True)
            self.assertEqual(requests[-1]["tasks"][task.id]["status"], "running")
            return original(task, root, attempt, inputs)

        with patch("checkpointflow.runner.execute_operation", side_effect=request_while_running) as execute:
            cancelled = runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)

        self.assert_terminal_cancel(cancelled)
        self.assertEqual(execute.call_count, 1)
        self.assertEqual(len(requests), 1)
        self.assertEqual(cancelled["tasks"]["prepare"]["status"], "succeeded")
        self.assertEqual(cancelled["tasks"]["prepare"]["attempts"], 1)
        self.assertIsNotNone(cancelled["tasks"]["prepare"]["result"])
        self.assertEqual(json.loads((self.workdir / "input.json").read_bytes()), {"value": "published"})
        self.assertEqual(cancelled["tasks"]["report"]["status"], "pending")
        self.assertEqual(cancelled["tasks"]["report"]["attempts"], 0)
        self.assertFalse((self.workdir / "report.json").exists())
        kinds = [event["kind"] for event in self.snapshot()[2]]
        self.assertLess(kinds.index("run_cancel_requested"), kinds.index("task_succeeded"))
        self.assertLess(kinds.index("task_succeeded"), kinds.index("run_cancelled"))

    def test_claimed_operation_records_real_failure_without_scheduling_a_retry_after_request(self):
        original = runner.execute_operation

        def publish_request_and_fail(task, root, attempt, inputs):
            original(task, root, attempt, inputs)
            pending = runner.cancel_run(self.database, self.run_id)
            self.assertEqual(pending["status"], "running")
            self.assertIs(pending["cancel_requested"], True)
            raise RetryableOperationError("operation failed after cancellation request")

        with patch("checkpointflow.runner.execute_operation", side_effect=publish_request_and_fail) as execute, \
             patch("checkpointflow.runner.time.sleep") as sleep:
            cancelled = runner.run_workflow(self.workflow(retry=True), self.database, self.workdir, self.run_id)

        self.assert_terminal_cancel(cancelled)
        self.assertEqual(execute.call_count, 1)
        sleep.assert_not_called()
        self.assertEqual(cancelled["tasks"]["prepare"]["status"], "failed")
        self.assertEqual(cancelled["tasks"]["prepare"]["attempts"], 1)
        self.assertIn("operation failed after cancellation request", cancelled["tasks"]["prepare"]["error"])
        self.assertEqual(cancelled["tasks"]["report"]["attempts"], 0)
        self.assertTrue((self.workdir / "input.json").is_file())
        kinds = [event["kind"] for event in self.snapshot()[2]]
        self.assertNotIn("task_retry_scheduled", kinds)
        self.assertLess(kinds.index("run_cancel_requested"), kinds.index("task_failed"))
        self.assertLess(kinds.index("task_failed"), kinds.index("run_cancelled"))

    def test_cancel_during_retry_wait_is_observed_without_another_attempt_or_sleep_chunk(self):
        workflow = parse_workflow({"name": "cancel-wait", "tasks": [
            {"id": "gate", "op": "fail_once", "retry": {"max_attempts": 3, "delay_seconds": 60}},
            {"id": "report", "op": "write_json", "needs": ["gate"],
             "params": {"path": "never.json", "data": {}}},
        ]})
        waits = []

        def cancel_in_wait(seconds):
            waits.append(seconds)
            self.assertEqual(len(waits), 1, "cancellation must be observed before another sleep chunk")
            self.assertGreater(seconds, 0)
            self.assertLessEqual(seconds, 0.25)
            self.assertEqual(self.snapshot()[1]["gate"]["attempts"], 1)
            self.assertEqual(runner.cancel_run(self.database, self.run_id)["status"], "cancelled")

        with patch("checkpointflow.runner.time.time", return_value=100.0), \
             patch("checkpointflow.runner.time.sleep", side_effect=cancel_in_wait):
            cancelled = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)

        self.assert_terminal_cancel(cancelled)
        self.assertEqual(len(waits), 1)
        self.assertEqual(cancelled["tasks"]["gate"]["status"], "failed")
        self.assertEqual(cancelled["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(cancelled["tasks"]["report"]["attempts"], 0)
        self.assertFalse((self.workdir / "never.json").exists())
        with Journal(self.database, read_only=True) as journal:
            self.assertIsNone(journal.retry_deadline(self.run_id, "gate"))

    def test_process_death_with_pending_request_recovers_interrupted_claim_before_ack_without_rerun(self):
        definition = self.root / "workflow.json"
        definition.write_text(canonical_json(self.workflow()), encoding="utf-8")
        script = """
import os
import sys
import checkpointflow.runner as runner
from checkpointflow.model import load_workflow
original = runner.execute_operation
def publish_request_and_exit(task, root, attempt, inputs):
    original(task, root, attempt, inputs)
    runner.cancel_run(sys.argv[2], 'cancel-runner')
    os._exit(96)
runner.execute_operation = publish_request_and_exit
runner.run_workflow(load_workflow(sys.argv[1]), sys.argv[2], sys.argv[3], 'cancel-runner')
"""
        process = subprocess.run(
            [sys.executable, "-c", script, str(definition), str(self.database), str(self.workdir)],
            cwd=REPOSITORY, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, 96, process.stderr or process.stdout)
        before = self.snapshot()
        self.assertEqual(before[0]["status"], "running")
        self.assertIs(before[0]["cancel_requested"], True)
        self.assertEqual(before[1]["prepare"]["status"], "running")
        self.assertEqual(before[1]["prepare"]["attempts"], 1)
        source = self.workdir / "input.json"
        source_state = source.read_bytes(), source.stat().st_mtime_ns

        with patch("checkpointflow.runner.execute_operation") as execute, \
             patch("checkpointflow.runner.time.sleep") as sleep:
            cancelled = runner.resume_run(self.database, self.run_id)

        execute.assert_not_called()
        sleep.assert_not_called()
        self.assert_terminal_cancel(cancelled)
        self.assertEqual(cancelled["tasks"]["prepare"]["status"], "pending")
        self.assertEqual(cancelled["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(cancelled["tasks"]["report"]["attempts"], 0)
        self.assertEqual((source.read_bytes(), source.stat().st_mtime_ns), source_state)
        events = self.snapshot()[2]
        self.assertEqual(events[:len(before[2])], before[2])
        self.assertEqual([event["kind"] for event in events[len(before[2]):]],
                         ["task_interrupted", "run_cancelled"])

    def test_cancelled_resume_ignores_broken_snapshot_and_workdir_without_new_history(self):
        self.initialize_pending()
        cancelled = runner.cancel_run(self.database, self.run_id)
        self.workdir.write_bytes(b"an operator-owned file replaces the work directory")
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE runs SET workflow_json = '{' WHERE id = ?", (self.run_id,))
            connection.commit()
        before = self.snapshot()

        with patch("checkpointflow.runner.load_run_definition", side_effect=AssertionError("must not resolve workdir")), \
             patch("checkpointflow.runner.execute_operation") as execute, \
             patch("checkpointflow.runner.time.sleep") as sleep:
            for _ in range(2):
                self.assertEqual(runner.resume_run(self.database, self.run_id), cancelled)

        execute.assert_not_called()
        sleep.assert_not_called()
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.workdir.read_bytes(), b"an operator-owned file replaces the work directory")

    def test_cancel_request_after_committed_success_is_a_noop(self):
        completed = runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)
        self.assertEqual(completed["status"], "succeeded")
        before = self.snapshot()

        self.assertEqual(runner.cancel_run(self.database, self.run_id), completed)

        self.assertEqual(self.snapshot(), before)
        self.assertIs(completed["cancel_requested"], False)
        self.assertNotIn("run_cancel_requested", [event["kind"] for event in before[2]])

    def test_request_between_last_result_and_final_commit_wins_over_success(self):
        original_finish = Journal.finish_run
        requests = []

        def request_before_finish(journal, run_id, status):
            if status == "succeeded":
                requests.append(runner.cancel_run(self.database, self.run_id))
                self.assertEqual(requests[-1]["status"], "cancelled")
            return original_finish(journal, run_id, status)

        with patch.object(Journal, "finish_run", new=request_before_finish):
            cancelled = runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)

        self.assert_terminal_cancel(cancelled)
        self.assertEqual(len(requests), 1)
        self.assertTrue(all(state["status"] == "succeeded" for state in cancelled["tasks"].values()))
        self.assertTrue((self.workdir / "report.json").is_file())
        self.assertNotIn("run_succeeded", [event["kind"] for event in self.snapshot()[2]])

    def test_empty_workflow_cancel_before_final_commit_has_no_directory_effect(self):
        workflow = parse_workflow({"name": "empty-cancel-race", "tasks": []})
        original_finish = Journal.finish_run
        requested = []

        def request_before_finish(journal, run_id, status):
            if status == "succeeded":
                requested.append(runner.cancel_run(self.database, run_id))
            return original_finish(journal, run_id, status)

        with patch.object(Journal, "finish_run", new=request_before_finish), \
             patch("checkpointflow.runner.execute_operation") as execute:
            cancelled = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assert_terminal_cancel(cancelled)
        self.assertEqual(len(requested), 1)
        self.assertEqual(cancelled["tasks"], {})
        execute.assert_not_called()
        self.assertFalse(self.workdir.exists())
        self.assertEqual([event["kind"] for event in self.snapshot()[2]],
                         ["run_created", "run_cancel_requested", "run_cancelled"])

    def test_atomic_claim_rejects_request_that_arrives_after_runner_poll(self):
        original_start = Journal.start_task
        requests = []

        def request_before_claim(journal, run_id, task_id, **kwargs):
            requests.append(runner.cancel_run(self.database, self.run_id))
            return original_start(journal, run_id, task_id, **kwargs)

        with patch.object(Journal, "start_task", new=request_before_claim), \
             patch("checkpointflow.runner.execute_operation") as execute:
            cancelled = runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)

        self.assert_terminal_cancel(cancelled)
        execute.assert_not_called()
        self.assertEqual(len(requests), 1)
        self.assertTrue(all(state["attempts"] == 0 for state in cancelled["tasks"].values()))
        self.assertFalse(self.workdir.exists())
        self.assertNotIn("task_started", [event["kind"] for event in self.snapshot()[2]])

    def test_atomic_schedule_rejects_request_that_arrives_after_failure_poll(self):
        workflow = parse_workflow({"name": "cancel-schedule-race", "tasks": [
            {"id": "gate", "op": "fail_once", "retry": {"max_attempts": 3, "delay_seconds": 10}},
        ]})
        original_schedule = Journal.schedule_retry
        requests = []

        def request_before_schedule(journal, run_id, task_id, **kwargs):
            requests.append(runner.cancel_run(self.database, self.run_id))
            return original_schedule(journal, run_id, task_id, **kwargs)

        with patch.object(Journal, "schedule_retry", new=request_before_schedule), \
             patch("checkpointflow.runner.time.sleep") as sleep:
            cancelled = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)

        self.assert_terminal_cancel(cancelled)
        sleep.assert_not_called()
        self.assertEqual(len(requests), 1)
        self.assertEqual(cancelled["tasks"]["gate"]["status"], "failed")
        self.assertEqual(cancelled["tasks"]["gate"]["attempts"], 1)
        self.assertNotIn("task_retry_scheduled", [event["kind"] for event in self.snapshot()[2]])


if __name__ == "__main__":
    unittest.main()
