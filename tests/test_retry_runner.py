"""Behavioral boundaries for durable, explicitly bounded operation retries."""

from contextlib import closing
import errno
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
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.retry import RetryableOperationError


REPOSITORY = Path(__file__).resolve().parents[1]


class RetryRunnerTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "retry-runner"

    def workflow(self, max_attempts=3, delay_seconds=0):
        return parse_workflow({"name": "bounded-retry", "tasks": [
            {"id": "prepare", "op": "write_json",
             "params": {"path": "input.json", "data": {"value": "preserved"}}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"],
             "retry": {"max_attempts": max_attempts, "delay_seconds": delay_seconds}},
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
        ]})

    def single_writer(self, max_attempts=2):
        return parse_workflow({"name": "classified-fault", "tasks": [
            {"id": "work", "op": "write_json", "retry": {"max_attempts": max_attempts},
             "params": {"path": "output.json", "data": {"ready": True}}},
        ]})

    def snapshot(self, database=None):
        with Journal(self.database if database is None else database, read_only=True) as journal:
            return journal.get_run(self.run_id), journal.task_states(self.run_id), journal.events(self.run_id)

    def test_fail_once_auto_retry_preserves_inputs_and_runs_dependents_once(self):
        with patch("checkpointflow.runner.time.time", return_value=1000), \
             patch("checkpointflow.runner.time.sleep"):
            completed = runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)

        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["report"]["attempts"], 1)
        self.assertIsNone(completed["tasks"]["gate"]["error"])
        report = json.loads((self.workdir / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["prepare"], completed["tasks"]["prepare"]["result"])
        self.assertEqual(report["gate"], {"attempt": 2, "recovered": True})
        events = self.snapshot()[2]
        gate_events = [event for event in events if event["task_id"] == "gate"]
        self.assertEqual([event["kind"] for event in gate_events], [
            "task_started", "task_failed", "task_retry_scheduled", "task_started", "task_succeeded",
        ])
        self.assertEqual(gate_events[2]["payload"], {
            "attempt": 1, "next_attempt": 2, "max_attempts": 3,
            "delay_seconds": 0, "error_type": "RetryableOperationError", "not_before": 1000,
        })
        self.assertNotIn("run_failed", [event["kind"] for event in events])
        before = self.snapshot()
        with patch("checkpointflow.runner.execute_operation") as execute:
            self.assertEqual(runner.resume_run(self.database, self.run_id), completed)
        execute.assert_not_called()
        self.assertEqual(self.snapshot(), before)

    def test_wait_has_committed_failure_no_sql_write_transaction_and_retains_run_lock(self):
        clock = [1000.0]

        def observe_wait(delay):
            self.assertGreater(delay, 0)
            self.assertLessEqual(delay, 0.25)
            run, tasks, events = self.snapshot()
            self.assertEqual(tasks["gate"]["status"], "failed")
            self.assertEqual(tasks["gate"]["attempts"], 1)
            self.assertEqual(events[-1]["kind"], "task_retry_scheduled")
            self.assertEqual(events[-1]["payload"]["next_attempt"], 2)
            self.assertEqual(events[-1]["payload"]["delay_seconds"], 7.25)
            self.assertEqual(run["status"], "running")
            with closing(sqlite3.connect(self.database, isolation_level=None, timeout=0)) as connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.rollback()
            with self.assertRaises(RunLockedError):
                with run_lock(self.database, self.run_id):
                    pass
            clock[0] += delay

        with patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=observe_wait) as sleep:
            completed = runner.run_workflow(self.workflow(delay_seconds=7.25),
                                            self.database, self.workdir, self.run_id)
        self.assertAlmostEqual(sum(call.args[0] for call in sleep.call_args_list), 7.25)
        self.assertEqual(completed["status"], "succeeded")

    def test_only_whitelisted_transient_os_errors_are_automatically_retried(self):
        original = runner.execute_operation
        for number in (errno.EAGAIN, errno.EBUSY, errno.EINTR, errno.ETIMEDOUT):
            with self.subTest(errno=number):
                database = self.root / f"error-{number}" / "journal.sqlite"
                workdir = self.root / f"work-{number}"

                def fail_first(task, root, attempt, inputs):
                    if attempt == 1:
                        raise OSError(number, "temporary operation failure")
                    return original(task, root, attempt, inputs)

                with patch("checkpointflow.runner.execute_operation", side_effect=fail_first), \
                     patch("checkpointflow.runner.time.sleep"):
                    completed = runner.run_workflow(self.single_writer(), database, workdir, self.run_id)
                self.assertEqual(completed["status"], "succeeded")
                self.assertEqual(completed["tasks"]["work"]["attempts"], 2)
                kinds = [event["kind"] for event in self.snapshot(database)[2]]
                self.assertEqual(kinds.count("task_retry_scheduled"), 1)
                self.assertEqual(kinds.count("task_failed"), 1)

    def test_permanent_and_unclassified_errors_stop_without_automatic_retry(self):
        faults = [OSError(errno.EACCES, "permission denied"),
                  OSError(errno.ENOENT, "missing input"), OSError(errno.ENOSPC, "disk full"),
                  RuntimeError("permanent failure"), WorkflowError("invalid input")]
        for index, fault in enumerate(faults):
            with self.subTest(fault=type(fault).__name__, detail=str(fault)):
                database = self.root / str(index) / "journal.sqlite"
                workdir = self.root / f"work-{index}"
                with patch("checkpointflow.runner.execute_operation", side_effect=fault) as execute, \
                     patch("checkpointflow.runner.time.sleep") as sleep:
                    failed = runner.run_workflow(self.single_writer(3), database, workdir, self.run_id)
                self.assertEqual(failed["status"], "failed")
                self.assertEqual(failed["tasks"]["work"]["attempts"], 1)
                self.assertEqual(execute.call_count, 1)
                sleep.assert_not_called()
                self.assertNotIn("task_retry_scheduled", [event["kind"] for event in self.snapshot(database)[2]])

    def test_conflicting_existing_output_is_not_automatically_retried_or_overwritten(self):
        self.workdir.mkdir()
        output = self.workdir / "output.json"
        content = b'{"owned": "by operator"}\n'
        output.write_bytes(content)
        workflow = parse_workflow({"name": "conflict", "tasks": [
            {"id": "work", "op": "write_json", "retry": {"max_attempts": 3},
             "params": {"path": "output.json", "data": {}, "on_conflict": "error"}},
        ]})
        with patch("checkpointflow.runner.time.sleep") as sleep:
            failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["work"]["attempts"], 1)
        self.assertEqual(output.read_bytes(), content)
        sleep.assert_not_called()
        self.assertNotIn("task_retry_scheduled", [event["kind"] for event in self.snapshot()[2]])

    def test_manual_resumes_share_total_budget_for_nonretryable_failures(self):
        with patch("checkpointflow.runner.execute_operation", side_effect=RuntimeError("manual retry")), \
             patch("checkpointflow.runner.time.sleep") as sleep:
            failed = runner.run_workflow(self.single_writer(3), self.database, self.workdir, self.run_id)
            self.assertEqual(failed["tasks"]["work"]["attempts"], 1)
            for expected_attempts in (2, 3):
                failed = runner.resume_run(self.database, self.run_id)
                self.assertEqual(failed["status"], "failed")
                self.assertEqual(failed["tasks"]["work"]["attempts"], expected_attempts)
        sleep.assert_not_called()
        before = self.snapshot()
        with patch("checkpointflow.runner.execute_operation") as execute:
            failed = runner.resume_run(self.database, self.run_id)
        execute.assert_not_called()
        self.assertEqual(failed["tasks"]["work"]["attempts"], 3)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual([event["kind"] for event in before[2]].count("task_retry_exhausted"), 1)

    def test_backup_preserves_retry_policy_and_budget_without_advancing_source_run(self):
        from checkpointflow.backup import backup_journal
        workflow = parse_workflow({"name": "backup-retry-budget", "tasks": [
            {"id": "digest", "op": "hash_file", "params": {"path": "missing.json"},
             "retry": {"max_attempts": 2}},
        ]})
        failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["digest"]["attempts"], 1)
        original = self.snapshot()
        destination = self.root / "retry-backup.sqlite"

        backup_journal(self.database, destination)

        copied = self.snapshot(destination)
        self.assertEqual(copied, original)
        stored_tasks = json.loads(copied[0]["workflow_json"])["workflow"]["tasks"]
        self.assertEqual(stored_tasks[0]["retry"]["max_attempts"], 2)
        exhausted = runner.resume_run(destination, self.run_id)
        self.assertEqual(exhausted["status"], "failed")
        self.assertEqual(exhausted["tasks"]["digest"]["attempts"], 2)
        before = self.snapshot(destination)
        self.assertEqual([event["kind"] for event in before[2]].count("task_retry_exhausted"), 1)
        with patch("checkpointflow.runner.execute_operation") as execute, \
             patch("checkpointflow.runner.time.sleep") as sleep:
            self.assertEqual(runner.resume_run(destination, self.run_id), exhausted)
        execute.assert_not_called()
        sleep.assert_not_called()
        self.assertEqual(self.snapshot(destination), before)
        self.assertEqual(self.snapshot(), original)
        self.assertEqual(self.snapshot()[1]["digest"]["attempts"], 1)

    def test_retryable_failure_stops_at_cap_and_never_starts_dependents(self):
        original = runner.execute_operation
        clock = [1000.0]

        def always_fail_gate(task, root, attempt, inputs):
            if task.id == "gate":
                raise RetryableOperationError("still unavailable")
            return original(task, root, attempt, inputs)

        def advance(delay):
            clock[0] += delay

        with patch("checkpointflow.runner.execute_operation", side_effect=always_fail_gate), \
             patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=advance) as sleep:
            failed = runner.run_workflow(self.workflow(3, 2), self.database, self.workdir, self.run_id)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(failed["tasks"]["gate"]["attempts"], 3)
        self.assertEqual(failed["tasks"]["report"]["status"], "pending")
        self.assertEqual(failed["tasks"]["report"]["attempts"], 0)
        self.assertFalse((self.workdir / "report.json").exists())
        self.assertAlmostEqual(sum(call.args[0] for call in sleep.call_args_list), 4)
        self.assertTrue(all(0 < call.args[0] <= 0.25 for call in sleep.call_args_list))
        events = self.snapshot()[2]
        scheduled = [event["payload"] for event in events if event["kind"] == "task_retry_scheduled"]
        self.assertEqual([(item["attempt"], item["next_attempt"]) for item in scheduled], [(1, 2), (2, 3)])
        self.assertEqual([event["kind"] for event in events].count("task_retry_exhausted"), 1)

    def test_absent_policy_keeps_manual_legacy_recovery_without_retry_events(self):
        workflow = parse_workflow({"name": "legacy", "tasks": [{"id": "gate", "op": "fail_once"}]})
        with patch("checkpointflow.runner.time.sleep") as sleep:
            failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
            completed = runner.resume_run(self.database, self.run_id)
        sleep.assert_not_called()
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertFalse(any(event["kind"].startswith("task_retry_") for event in self.snapshot()[2]))

    def test_completed_empty_workflow_and_resume_do_not_create_workdir(self):
        workflow = parse_workflow({"name": "empty", "tasks": []})
        completed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"], {})
        self.assertFalse(self.workdir.exists())
        before = self.snapshot()

        self.assertEqual(runner.resume_run(self.database, self.run_id), completed)

        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.snapshot(), before)

    def test_exhausted_resume_is_a_noop_and_does_not_recreate_workdir(self):
        workflow = parse_workflow({"name": "one-attempt", "tasks": [
            {"id": "work", "op": "fail_once", "retry": {"max_attempts": 1}},
        ]})
        with patch("checkpointflow.runner.time.sleep") as sleep:
            failed = runner.run_workflow(workflow, self.database, self.workdir, self.run_id)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["work"]["attempts"], 1)
        sleep.assert_not_called()
        self.workdir.rmdir()
        before = self.snapshot()
        self.assertEqual([event["kind"] for event in before[2]].count("task_retry_exhausted"), 1)
        with patch("checkpointflow.runner.execute_operation") as execute, \
             patch("checkpointflow.runner.time.sleep") as sleep:
            for _ in range(2):
                self.assertEqual(runner.resume_run(self.database, self.run_id), failed)
        execute.assert_not_called()
        sleep.assert_not_called()
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.snapshot(), before)

    def test_keyboard_interrupt_propagates_and_is_recovered_as_interrupted_attempt(self):
        with patch("checkpointflow.runner.execute_operation", side_effect=KeyboardInterrupt), \
             patch("checkpointflow.runner.time.sleep") as sleep:
            with self.assertRaises(KeyboardInterrupt):
                runner.run_workflow(self.single_writer(3), self.database, self.workdir, self.run_id)
        sleep.assert_not_called()
        run, tasks, events = self.snapshot()
        self.assertEqual(run["status"], "running")
        self.assertEqual(tasks["work"]["status"], "running")
        self.assertEqual(tasks["work"]["attempts"], 1)
        self.assertEqual([event["kind"] for event in events], ["run_created", "task_started"])
        completed = runner.resume_run(self.database, self.run_id)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["work"]["attempts"], 2)
        self.assertEqual([event["kind"] for event in self.snapshot()[2]][2:4],
                         ["task_interrupted", "task_started"])

    def test_retry_after_published_side_effect_reuses_same_content_without_replacement(self):
        original = runner.execute_operation
        published = {}

        def publish_then_fail(task, root, attempt, inputs):
            result = original(task, root, attempt, inputs)
            if attempt == 1:
                output = root / "output.json"
                published.update(content=output.read_bytes(), modified_at=output.stat().st_mtime_ns,
                                 result=result)
                raise RetryableOperationError("published before transient failure")
            return result

        with patch("checkpointflow.runner.execute_operation", side_effect=publish_then_fail), \
             patch("checkpointflow.runner.time.sleep"):
            completed = runner.run_workflow(self.single_writer(), self.database, self.workdir, self.run_id)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["work"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["work"]["result"], published["result"])
        self.assertEqual((self.workdir / "output.json").read_bytes(), published["content"])
        self.assertEqual((self.workdir / "output.json").stat().st_mtime_ns, published["modified_at"])

    def test_process_death_on_final_attempt_consumes_budget_without_repeating_publication(self):
        workflow = self.single_writer(1)
        self.run_child(workflow, """
original = runner.execute_operation
def crash(task, root, attempt, inputs):
    original(task, root, attempt, inputs)
    os._exit(94)
runner.execute_operation = crash
""", 94)
        run, tasks, events = self.snapshot()
        self.assertEqual(run["status"], "running")
        self.assertEqual(tasks["work"]["status"], "running")
        self.assertEqual(tasks["work"]["attempts"], 1)
        output = self.workdir / "output.json"
        self.assertEqual(json.loads(output.read_bytes()), {"ready": True})
        output.unlink()
        self.workdir.rmdir()

        with patch("checkpointflow.runner.execute_operation") as execute, \
             patch("checkpointflow.runner.time.sleep") as sleep:
            failed = runner.resume_run(self.database, self.run_id)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["work"]["attempts"], 1)
        self.assertEqual(failed["tasks"]["work"]["status"], "failed")
        execute.assert_not_called()
        sleep.assert_not_called()
        self.assertFalse(self.workdir.exists())
        kinds = [event["kind"] for event in self.snapshot()[2]]
        self.assertEqual(kinds[:len(events)], [event["kind"] for event in events])
        self.assertLess(kinds.index("task_interrupted"), kinds.index("task_retry_exhausted"))
        self.assertEqual(kinds.count("task_started"), 1)
        before = self.snapshot()
        self.assertEqual(runner.resume_run(self.database, self.run_id), failed)
        self.assertEqual(self.snapshot(), before)

    def test_process_death_during_wait_preserves_failure_and_remaining_budget(self):
        self.run_child(self.workflow(max_attempts=3, delay_seconds=60), """
def exit_during_wait(delay):
    os._exit(95)
runner.time.sleep = exit_during_wait
""", 95)
        run, tasks, events = self.snapshot()
        self.assertEqual(tasks["prepare"]["status"], "succeeded")
        self.assertEqual(tasks["gate"]["status"], "failed")
        self.assertEqual(tasks["gate"]["attempts"], 1)
        self.assertEqual(events[-1]["kind"], "task_retry_scheduled")
        self.assertEqual(events[-1]["payload"]["next_attempt"], 2)
        self.assertEqual(events[-1]["payload"]["delay_seconds"], 60)
        self.assertEqual(run["status"], "running")
        source = self.workdir / "input.json"
        modified_at = source.stat().st_mtime_ns
        deadline = events[-1]["payload"]["not_before"]
        clock = [deadline - 15]

        def advance(delay):
            self.assertGreater(delay, 0)
            self.assertLessEqual(delay, 0.25)
            self.assertEqual(self.snapshot()[1]["gate"]["attempts"], 1)
            clock[0] += delay

        with patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=advance) as sleep:
            completed = runner.resume_run(self.database, self.run_id)

        self.assertAlmostEqual(sum(call.args[0] for call in sleep.call_args_list), 15)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["prepare"], tasks["prepare"])
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["report"]["attempts"], 1)
        self.assertEqual(source.stat().st_mtime_ns, modified_at)
        after = self.snapshot()[2]
        self.assertEqual(after[:len(events)], events)
        self.assertEqual([event["kind"] for event in after].count("task_retry_scheduled"), 1)
        self.assertNotIn("task_interrupted", [event["kind"] for event in after])

    def run_child(self, workflow, hook, expected_exit):
        from checkpointflow.model import canonical_json
        definition = self.root / "workflow.json"
        definition.write_text(canonical_json(workflow), encoding="utf-8")
        script = """
import os
import sys
import checkpointflow.runner as runner
from checkpointflow.model import load_workflow
""" + hook + """
runner.run_workflow(load_workflow(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4])
"""
        process = subprocess.run(
            [sys.executable, "-c", script, str(definition), str(self.database),
             str(self.workdir), self.run_id], cwd=REPOSITORY,
            capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, expected_exit, process.stderr or process.stdout)


if __name__ == "__main__":
    unittest.main()
