"""Verify durable retry waits with controlled clocks and no real sleeping."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import checkpointflow.runner as runner
from checkpointflow.backup import backup_journal
from checkpointflow.journal import Journal
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, parse_workflow


REPOSITORY = Path(__file__).resolve().parents[1]


class WaitingProcessExit(BaseException):
    """Stop a test executor at its sleep boundary without logging a task failure."""


class RetryDeadlineRunnerTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "deadline-runner"

    def workflow(self):
        return parse_workflow({"name": "durable-wait", "tasks": [
            {"id": "gate", "op": "fail_once", "retry": {"max_attempts": 3, "delay_seconds": 10}},
        ]})

    def snapshot(self, database=None):
        database = self.database if database is None else database
        with Journal(database, read_only=True) as journal:
            return (journal.get_run(self.run_id), journal.task_states(self.run_id),
                    journal.events(self.run_id), journal.retry_deadline(self.run_id, "gate"))

    def suspend_at_wait(self):
        with patch("checkpointflow.runner.time.time", return_value=100.0), \
             patch("checkpointflow.runner.time.sleep", side_effect=WaitingProcessExit) as sleep:
            with self.assertRaises(WaitingProcessExit):
                runner.run_workflow(self.workflow(), self.database, self.workdir, self.run_id)
        sleep.assert_called_once()
        self.assertGreater(sleep.call_args.args[0], 0)
        self.assertLessEqual(sleep.call_args.args[0], 0.25)
        run, tasks, events, deadline = self.snapshot()
        self.assertEqual(run["status"], "running")
        self.assertEqual(tasks["gate"]["status"], "failed")
        self.assertEqual(tasks["gate"]["attempts"], 1)
        self.assertEqual(deadline, 110.0)
        self.assertEqual(events[-1]["kind"], "task_retry_scheduled")
        self.assertEqual(events[-1]["payload"]["not_before"], deadline)
        self.workdir.rmdir()
        return run, tasks, events, deadline

    def test_resume_waits_only_remaining_time_before_creating_directory_and_starting(self):
        before = self.suspend_at_wait()
        clock = [104.0]
        started = []
        original = runner.execute_operation

        def wait(remaining):
            self.assertGreater(remaining, 0)
            self.assertLessEqual(remaining, 0.25)
            self.assertFalse(self.workdir.exists())
            self.assertEqual(self.snapshot(), before)
            # A waiting executor owns its run lock, but no SQLite write transaction.
            with closing(sqlite3.connect(self.database, isolation_level=None, timeout=0)) as connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.rollback()
            with self.assertRaises(RunLockedError):
                with run_lock(self.database, self.run_id):
                    pass
            clock[0] += remaining

        def execute(task, root, attempt, inputs):
            started.append((attempt, clock[0]))
            self.assertGreaterEqual(clock[0], before[3])
            self.assertIsNone(self.snapshot()[3])
            return original(task, root, attempt, inputs)

        with patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=wait) as sleep, \
             patch("checkpointflow.runner.execute_operation", side_effect=execute):
            completed = runner.resume_run(self.database, self.run_id)

        self.assertAlmostEqual(sum(call.args[0] for call in sleep.call_args_list), 6.0)
        self.assertEqual(started, [(2, 110.0)])
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertTrue(self.workdir.is_dir())
        after = self.snapshot()
        self.assertEqual(after[2][:len(before[2])], before[2])
        self.assertIsNone(after[3])

    def test_stalled_wall_clock_cannot_extend_one_wait_without_a_bound(self):
        before = self.suspend_at_wait()
        elapsed = [50.0]

        def waited(seconds):
            elapsed[0] += seconds

        with patch("checkpointflow.runner.time.time", return_value=104.0), \
             patch("checkpointflow.runner.time.monotonic", side_effect=lambda: elapsed[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=waited) as sleep, \
             patch("checkpointflow.runner.execute_operation") as execute:
            with self.assertRaisesRegex(WorkflowError, "clock did not reach"):
                runner.resume_run(self.database, self.run_id)
        self.assertAlmostEqual(sum(call.args[0] for call in sleep.call_args_list), 11.0)
        self.assertTrue(all(0 < call.args[0] <= 0.25 for call in sleep.call_args_list))
        execute.assert_not_called()
        self.assertEqual(self.snapshot(), before)
        self.assertFalse(self.workdir.exists())

    def test_expired_deadline_starts_immediately_without_rewaiting_full_policy_delay(self):
        before = self.suspend_at_wait()
        with patch("checkpointflow.runner.time.time", return_value=111.0), \
             patch("checkpointflow.runner.time.sleep") as sleep:
            completed = runner.resume_run(self.database, self.run_id)

        sleep.assert_not_called()
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        after = self.snapshot()
        self.assertEqual(after[2][:len(before[2])], before[2])
        self.assertEqual([event["kind"] for event in after[2]].count("task_retry_scheduled"), 1)
        self.assertIsNone(after[3])

    def test_early_sleep_return_rechecks_wall_clock_and_waits_again(self):
        self.suspend_at_wait()
        clock = [104.0]
        waits = []
        original = runner.execute_operation

        def wait(remaining):
            waits.append(remaining)
            self.assertGreater(remaining, 0)
            self.assertLessEqual(remaining, 0.25)
            self.assertFalse(self.workdir.exists())
            self.assertEqual(self.snapshot()[1]["gate"]["attempts"], 1)
            clock[0] += remaining / 2 if len(waits) == 1 else remaining

        def execute(task, root, attempt, inputs):
            self.assertEqual(clock[0], 110.0)
            self.assertAlmostEqual(sum(waits), 6.125)
            return original(task, root, attempt, inputs)

        with patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=wait), \
             patch("checkpointflow.runner.execute_operation", side_effect=execute):
            completed = runner.resume_run(self.database, self.run_id)

        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertAlmostEqual(sum(waits), 6.125)

    def test_clock_rollback_refuses_execution_without_clamping_or_new_attempt(self):
        before = self.suspend_at_wait()

        with patch("checkpointflow.runner.time.time", return_value=98.0), \
             patch("checkpointflow.runner.time.sleep") as sleep, \
             patch("checkpointflow.runner.execute_operation") as execute:
            with self.assertRaisesRegex(WorkflowError, "(?i)clock|deadline"):
                runner.resume_run(self.database, self.run_id)

        sleep.assert_not_called()
        execute.assert_not_called()
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.snapshot(), before)
        with run_lock(self.database, self.run_id):
            pass

    def test_repeated_wait_interruptions_preserve_deadline_attempts_and_history(self):
        before = self.suspend_at_wait()
        for now in (104.0, 108.0):
            with self.subTest(now=now):
                with patch("checkpointflow.runner.time.time", return_value=now), \
                     patch("checkpointflow.runner.time.sleep", side_effect=WaitingProcessExit) as sleep, \
                     patch("checkpointflow.runner.execute_operation") as execute:
                    with self.assertRaises(WaitingProcessExit):
                        runner.resume_run(self.database, self.run_id)
                sleep.assert_called_once()
                self.assertGreater(sleep.call_args.args[0], 0)
                self.assertLessEqual(sleep.call_args.args[0], 0.25)
                execute.assert_not_called()
                self.assertFalse(self.workdir.exists())
                self.assertEqual(self.snapshot(), before)

    def test_backup_preserves_pending_deadline_and_budget_until_sequential_copy_resume(self):
        original = self.suspend_at_wait()
        destination = self.root / "waiting-copy.sqlite"

        backup_journal(self.database, destination)

        self.assertEqual(self.snapshot(destination), original)
        clock = [104.0]

        def wait(remaining):
            self.assertGreater(remaining, 0)
            self.assertLessEqual(remaining, 0.25)
            self.assertFalse(self.workdir.exists())
            self.assertEqual(self.snapshot(destination)[1]["gate"]["attempts"], 1)
            self.assertEqual(self.snapshot(destination)[3], 110.0)
            clock[0] += remaining

        with patch("checkpointflow.runner.time.time", side_effect=lambda: clock[0]), \
             patch("checkpointflow.runner.time.sleep", side_effect=wait) as sleep:
            completed = runner.resume_run(destination, self.run_id)

        self.assertAlmostEqual(sum(call.args[0] for call in sleep.call_args_list), 6.0)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertIsNone(self.snapshot(destination)[3])
        self.assertEqual(self.snapshot(), original)

    def test_legacy_schedule_event_with_null_deadline_does_not_invent_a_wait(self):
        self.suspend_at_wait()
        # A v1 migration leaves legacy decisions unchanged and the new deadline
        # NULL. Represent that migrated row without inventing a historical time.
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute(
                "UPDATE tasks SET retry_not_before = NULL WHERE run_id = ? AND task_id = 'gate'",
                (self.run_id,),
            )
            row = connection.execute(
                "SELECT seq, payload_json FROM events WHERE run_id = ? AND kind = 'task_retry_scheduled'",
                (self.run_id,),
            ).fetchone()
            payload = json.loads(row[1])
            del payload["not_before"]
            connection.execute("UPDATE events SET payload_json = ? WHERE seq = ?", (json.dumps(payload), row[0]))
            connection.commit()
        before = self.snapshot()
        self.assertIsNone(before[3])

        with patch("checkpointflow.runner.time.time", return_value=104.0), \
             patch("checkpointflow.runner.time.sleep") as sleep:
            completed = runner.resume_run(self.database, self.run_id)

        sleep.assert_not_called()
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(self.snapshot()[2][:len(before[2])], before[2])


if __name__ == "__main__":
    unittest.main()
