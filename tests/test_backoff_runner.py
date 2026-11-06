"""Bounded backoff timing across automatic retries and recovery boundaries."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import checkpointflow.runner as runner
from checkpointflow.backup import backup_journal
from checkpointflow.diagnostics import diagnose_run
from checkpointflow.journal import Journal
from checkpointflow.model import WorkflowError, parse_workflow
from checkpointflow.retry import RetryableOperationError


REPOSITORY = Path(__file__).resolve().parents[1]


class WaitingExit(BaseException):
    """Suspend an executor after a committed retry decision."""


class BackoffRunnerTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.database = self.root / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "backoff"

    def workflow(self, *, max_attempts=6):
        return parse_workflow({"name": "bounded-backoff", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"], "retry": {
                "max_attempts": max_attempts, "delay_seconds": 2,
                "backoff": {"factor": 2, "max_delay_seconds": 10},
            }},
        ]})

    def snapshot(self, database=None):
        with Journal(self.database if database is None else database, read_only=True) as journal:
            return (journal.get_run(self.run_id), journal.task_states(self.run_id),
                    journal.events(self.run_id), journal.retry_deadline(self.run_id, "gate"))

    def clock_patches(self, clock, sleep):
        return (patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]),
                patch("checkpointflow.runner.time.monotonic", side_effect=lambda: clock[1]),
                patch("checkpointflow.runner.time.sleep", side_effect=sleep))

    def suspend_after_third_failure(self):
        clock = [100.0, 50.0]
        operation = runner.execute_operation

        def execute(task, root, attempt, inputs):
            if task.id == "gate":
                raise RetryableOperationError("transient fixture")
            return operation(task, root, attempt, inputs)

        def wait(seconds):
            if self.snapshot()[1]["gate"]["attempts"] == 3:
                raise WaitingExit()
            clock[0] += seconds
            clock[1] += seconds

        wall, monotonic, sleeping = self.clock_patches(clock, wait)
        with wall, monotonic, sleeping, patch.object(runner, "execute_operation", side_effect=execute):
            with self.assertRaises(WaitingExit):
                runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)
        recorded = self.snapshot()
        self.assertEqual(recorded[1]["gate"]["attempts"], 3)
        self.assertEqual(recorded[1]["gate"]["status"], "failed")
        self.assertEqual(recorded[3], 114.0)
        return recorded

    def test_serial_and_parallel_record_actual_exponential_delays_and_cap(self):
        for jobs in (1, 2):
            with self.subTest(jobs=jobs):
                database = self.root / f"jobs-{jobs}.sqlite"
                workdir = self.root / f"work-{jobs}"
                clock = [100.0, 50.0]
                started = []
                operation = runner.execute_operation

                def execute(task, root, attempt, inputs):
                    if task.id == "gate":
                        started.append((attempt, clock[0]))
                        if attempt < 5:
                            raise RetryableOperationError("temporary fixture")
                    return operation(task, root, attempt, inputs)

                def wait(seconds):
                    self.assertTrue(0 < seconds <= 0.25)
                    clock[0] += seconds
                    clock[1] += seconds

                wall, monotonic, sleeping = self.clock_patches(clock, wait)
                with wall, monotonic, sleeping, patch.object(runner, "execute_operation", side_effect=execute):
                    result = runner.run_workflow(self.workflow(), database, workdir, self.run_id, jobs=jobs)
                self.assertEqual(result["status"], "succeeded")
                self.assertEqual(started, [(1, 100.0), (2, 102.0), (3, 106.0), (4, 114.0), (5, 124.0)])
                self.assertEqual(result["tasks"]["prepare"]["attempts"], 1)
                events = self.snapshot(database)[2]
                scheduled = [event["payload"] for event in events if event["kind"] == "task_retry_scheduled"]
                self.assertEqual([item["delay_seconds"] for item in scheduled], [2, 4, 8, 10])
                self.assertEqual([item["not_before"] for item in scheduled], [102, 106, 114, 124])
                self.assertIsNone(self.snapshot(database)[3])

    def test_backup_resume_waits_remaining_later_delay_and_diagnosis_agrees(self):
        before = self.suspend_after_third_failure()
        diagnosis = diagnose_run(self.database, self.run_id, now=109.0)
        self.assertEqual(diagnosis["tasks"]["gate"]["reason"], "retry_wait")
        self.assertEqual(diagnosis["tasks"]["gate"]["wait_seconds"], 5.0)
        self.assertEqual(diagnosis["tasks"]["gate"]["remaining_attempts"], 3)
        destination = self.root / "copy.sqlite"
        backup_journal(self.database, destination)
        self.assertEqual(self.snapshot(destination), before)
        artifact = self.workdir / "input.json"
        original_file = artifact.read_bytes(), artifact.stat().st_mtime_ns
        clock = [109.0, 60.0]
        waits = []

        def wait(seconds):
            waits.append(seconds)
            self.assertEqual(self.snapshot(destination), before)
            clock[0] += seconds
            clock[1] += seconds

        wall, monotonic, sleeping = self.clock_patches(clock, wait)
        with wall, monotonic, sleeping:
            result = runner.resume_run(destination, self.run_id, jobs=2)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 4)
        self.assertEqual(result["tasks"]["prepare"], before[1]["prepare"])
        self.assertAlmostEqual(sum(waits), 5.0)
        self.assertEqual((artifact.read_bytes(), artifact.stat().st_mtime_ns), original_file)
        self.assertEqual(self.snapshot(), before)

    def test_cancellation_during_later_wait_preserves_lifetime_attempts(self):
        before = self.suspend_after_third_failure()
        clock = [109.0, 60.0]

        def cancel_while_waiting(seconds):
            cancelled = runner.cancel_run(self.database, self.run_id)
            self.assertEqual(cancelled["status"], "cancelled")
            clock[0] += seconds
            clock[1] += seconds

        wall, monotonic, sleeping = self.clock_patches(clock, cancel_while_waiting)
        with wall, monotonic, sleeping, patch.object(runner, "execute_operation") as execute:
            result = runner.resume_run(self.database, self.run_id, jobs=2)
        execute.assert_not_called()
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 3)
        self.assertEqual(result["tasks"]["prepare"], before[1]["prepare"])
        after = self.snapshot()
        self.assertIsNone(after[3])
        self.assertEqual(runner.resume_run(self.database, self.run_id), result)
        self.assertEqual(self.snapshot(), after)

    def test_interrupted_attempt_consumes_backoff_progression_and_cap(self):
        clock = [100.0, 50.0]
        operation = runner.execute_operation

        def interrupt_gate(task, root, attempt, inputs):
            if task.id == "gate":
                raise KeyboardInterrupt()
            return operation(task, root, attempt, inputs)

        def wait(seconds):
            clock[0] += seconds
            clock[1] += seconds

        wall, monotonic, sleeping = self.clock_patches(clock, wait)
        with wall, monotonic, sleeping, patch.object(runner, "execute_operation", side_effect=interrupt_gate):
            with self.assertRaises(KeyboardInterrupt):
                runner.run_workflow(self.workflow(max_attempts=3), self.database, self.workdir, self.run_id)
        self.assertEqual(self.snapshot()[1]["gate"]["status"], "running")
        self.assertEqual(self.snapshot()[1]["gate"]["attempts"], 1)

        def fail_gate(task, root, attempt, inputs):
            if task.id == "gate":
                raise RetryableOperationError("persistent transient fixture")
            return operation(task, root, attempt, inputs)

        wall, monotonic, sleeping = self.clock_patches(clock, wait)
        with wall, monotonic, sleeping, patch.object(runner, "execute_operation", side_effect=fail_gate):
            result = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["tasks"]["gate"]["attempts"], 3)
        events = self.snapshot()[2]
        scheduled = [event["payload"] for event in events if event["kind"] == "task_retry_scheduled"]
        self.assertEqual([item["delay_seconds"] for item in scheduled], [4.0])
        self.assertEqual(scheduled[0]["not_before"], 104.0)
        self.assertTrue(any(event["kind"] == "task_interrupted" for event in events))
        before = self.snapshot()
        with patch.object(runner, "execute_operation") as execute:
            self.assertEqual(runner.resume_run(self.database, self.run_id, jobs=2), result)
        execute.assert_not_called()
        self.assertEqual(self.snapshot(), before)

    def test_future_deadline_guard_uses_current_attempt_delay_not_global_cap(self):
        before = self.suspend_after_third_failure()
        diagnosis = diagnose_run(self.database, self.run_id, now=104.0)
        self.assertEqual(diagnosis["tasks"]["gate"]["reason"], "retry_clock_anomaly")
        with patch("checkpointflow.runner.time.time", return_value=104.0), \
                patch("checkpointflow.runner.time.sleep") as sleep, \
                patch.object(runner, "execute_operation") as execute:
            with self.assertRaisesRegex(WorkflowError, "deadline exceeds"):
                runner.resume_run(self.database, self.run_id)
        sleep.assert_not_called()
        execute.assert_not_called()
        self.assertEqual(self.snapshot(), before)

    def test_stalled_clock_wait_budget_uses_current_attempt_delay(self):
        before = self.suspend_after_third_failure()
        elapsed = [50.0]
        waits = []

        def wait(seconds):
            waits.append(seconds)
            elapsed[0] += seconds

        with patch("checkpointflow.runner.time.time", return_value=109.0), \
                patch("checkpointflow.runner.time.monotonic", side_effect=lambda: elapsed[0]), \
                patch("checkpointflow.runner.time.sleep", side_effect=wait), \
                patch.object(runner, "execute_operation") as execute:
            with self.assertRaisesRegex(WorkflowError, "clock did not reach"):
                runner.resume_run(self.database, self.run_id)
        execute.assert_not_called()
        self.assertAlmostEqual(sum(waits), 9.0)
        self.assertTrue(all(0 < value <= 0.25 for value in waits))
        self.assertEqual(self.snapshot(), before)
