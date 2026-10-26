"""Durable retry decisions and lifetime attempt-budget exhaustion."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest

from checkpointflow.journal import Journal, JournalError


class RetryJournalTest(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "journal.sqlite"
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.initialize_run("retry", "digest", "{}", ("work", "later"))

    def fail_attempt(self, error="RetryableError: temporarily unavailable"):
        attempt = self.journal.start_task("retry", "work")
        self.journal.fail_task("retry", "work", error)
        return attempt

    def schedule(self, **overrides):
        parameters = {"max_attempts": 3, "delay_seconds": 0.25, "error_type": "RetryableError"}
        parameters.update(overrides)
        return self.journal.schedule_retry("retry", "work", **parameters)

    def test_retry_schedule_records_decision_without_changing_checkpoint(self):
        self.fail_attempt()
        before = self.journal.read_run_snapshot("retry")
        self.assertIsNone(self.schedule())
        self.assertEqual(self.journal.read_run_snapshot("retry"), before)
        event = self.journal.events("retry")[-1]
        self.assertEqual((event["kind"], event["task_id"]), ("task_retry_scheduled", "work"))
        self.assertEqual(event["payload"], {
            "attempt": 1, "next_attempt": 2, "max_attempts": 3,
            "delay_seconds": 0.25, "error_type": "RetryableError",
        })
        self.assertEqual(self.journal.start_task("retry", "work"), 2)

    def test_retry_parameters_reject_invalid_values_without_events(self):
        self.fail_attempt()
        before = self.journal.events("retry")
        for cap in (0, 101, True, 2.0, "2", None):
            with self.subTest(cap=cap), self.assertRaises(JournalError):
                self.schedule(max_attempts=cap)
            with self.subTest(exhaust_cap=cap), self.assertRaises(JournalError):
                self.journal.exhaust_task("retry", "work", max_attempts=cap)
        for delay in (-1, 61, float("inf"), float("-inf"), float("nan"), True, "1", None):
            with self.subTest(delay=delay), self.assertRaises(JournalError):
                self.schedule(delay_seconds=delay)
        for error_type in ("", " ", None, 7):
            with self.subTest(error_type=error_type), self.assertRaises(JournalError):
                self.schedule(error_type=error_type)
        self.assertEqual(self.journal.events("retry"), before)
        self.schedule(delay_seconds=0)
        self.schedule(max_attempts=100, delay_seconds=60)

    def test_schedule_requires_failed_task_with_remaining_budget(self):
        for state in ("pending", "running", "succeeded"):
            run_id = f"schedule-{state}"
            self.journal.initialize_run(run_id, "digest", "{}", ("work",))
            if state != "pending":
                self.journal.start_task(run_id, "work")
            if state == "succeeded":
                self.journal.succeed_task(run_id, "work", {})
            with self.subTest(state=state), self.assertRaises(JournalError):
                self.journal.schedule_retry(run_id, "work", max_attempts=3,
                                            delay_seconds=0, error_type="RetryableError")
        self.fail_attempt()
        with self.assertRaisesRegex(JournalError, "attempt limit"):
            self.schedule(max_attempts=1)

    def test_exhaustion_preserves_cause_and_is_durable_idempotent(self):
        self.fail_attempt("RetryableError: original cause")
        self.journal.exhaust_task("retry", "work", max_attempts=1)
        state = self.journal.task_states("retry")["work"]
        self.assertEqual(state["status"], "failed")
        self.assertEqual(state["attempts"], 1)
        self.assertIsNone(state["result"])
        self.assertEqual(state["error"],
                         "retry limit exhausted after 1 started attempts; last error: RetryableError: original cause")
        self.assertEqual(self.journal.events("retry")[-1]["payload"], {"attempt": 1, "max_attempts": 1})
        self.journal.finish_run("retry", "failed")
        before = self.journal.read_run_snapshot("retry"), self.journal.events("retry")
        self.journal.close()
        with Journal(self.path) as reopened:
            reopened.exhaust_task("retry", "work", max_attempts=1)
            reopened.finish_run("retry", "failed")
            self.assertEqual((reopened.read_run_snapshot("retry"), reopened.events("retry")), before)

    def test_exhaustion_uses_events_and_preserves_an_error_that_looks_like_a_summary(self):
        original = "retry limit exhausted after 1 started attempts"
        self.fail_attempt(original)
        self.journal.exhaust_task("retry", "work", max_attempts=1)
        self.assertEqual(self.journal.events("retry")[-1]["kind"], "task_retry_exhausted")
        self.assertTrue(self.journal.task_states("retry")["work"]["error"].endswith(f"last error: {original}"))

    def test_exhaustion_changed_cap_preserves_true_cause_without_summary_growth(self):
        self.fail_attempt("old cause")
        self.fail_attempt("current cause")
        self.journal.exhaust_task("retry", "work", max_attempts=1)
        first_error = self.journal.task_states("retry")["work"]["error"]
        self.journal.exhaust_task("retry", "work", max_attempts=2)
        self.assertEqual(self.journal.task_states("retry")["work"]["error"], first_error)
        self.assertTrue(first_error.endswith("last error: current cause"))
        self.assertNotIn("old cause", first_error)
        before = self.journal.events("retry")
        self.journal.exhaust_task("retry", "work", max_attempts=2)
        self.assertEqual(self.journal.events("retry"), before)

    def test_interrupted_final_attempt_can_be_exhausted_without_another_start(self):
        self.assertEqual(self.journal.start_task("retry", "work"), 1)
        self.assertEqual(self.journal.recover_interrupted("retry"), 1)
        self.journal.exhaust_task("retry", "work", max_attempts=1)
        state = self.journal.task_states("retry")["work"]
        self.assertEqual(state, {"status": "failed", "attempts": 1, "result": None,
                                 "error": "retry limit exhausted after 1 started attempts"})
        self.assertEqual([event["kind"] for event in self.journal.events("retry")],
                         ["run_created", "task_started", "task_interrupted", "task_retry_exhausted"])

    def test_exhaustion_rejects_unspent_running_and_successful_tasks(self):
        with self.assertRaisesRegex(JournalError, "not reached"):
            self.journal.exhaust_task("retry", "work", max_attempts=1)
        self.journal.start_task("retry", "work")
        with self.assertRaises(JournalError):
            self.journal.exhaust_task("retry", "work", max_attempts=1)
        self.journal.succeed_task("retry", "work", {})
        with self.assertRaises(JournalError):
            self.journal.exhaust_task("retry", "work", max_attempts=1)

    def test_completed_run_rejects_retry_decisions(self):
        for task_id in ("work", "later"):
            self.journal.start_task("retry", task_id)
            self.journal.succeed_task("retry", task_id, {})
        self.journal.finish_run("retry", "succeeded")
        before = self.journal.read_run_snapshot("retry"), self.journal.events("retry")
        with self.assertRaisesRegex(JournalError, "already succeeded"):
            self.schedule()
        with self.assertRaisesRegex(JournalError, "already succeeded"):
            self.journal.exhaust_task("retry", "work", max_attempts=1)
        self.assertEqual((self.journal.read_run_snapshot("retry"), self.journal.events("retry")), before)

    def test_missing_runs_tasks_and_read_only_modes_raise_public_errors(self):
        for run_id, task_id in (("missing", "work"), ("retry", "missing")):
            with self.subTest(run_id=run_id, task_id=task_id):
                with self.assertRaises(JournalError):
                    self.journal.schedule_retry(run_id, task_id, max_attempts=3,
                                                delay_seconds=0, error_type="RetryableError")
                with self.assertRaises(JournalError):
                    self.journal.exhaust_task(run_id, task_id, max_attempts=1)
        self.fail_attempt()
        self.journal.exhaust_task("retry", "work", max_attempts=1)
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "read-only"):
                reader.schedule_retry("retry", "work", max_attempts=3,
                                      delay_seconds=0, error_type="RetryableError")
            with self.assertRaisesRegex(JournalError, "read-only"):
                reader.exhaust_task("retry", "work", max_attempts=1)

    def test_exhaustion_race_records_one_event(self):
        self.fail_attempt()

        def exhaust():
            with Journal(self.path) as journal:
                journal.exhaust_task("retry", "work", max_attempts=1)

        with ThreadPoolExecutor(max_workers=2) as executor:
            list(executor.map(lambda _: exhaust(), range(2)))
        self.assertEqual(sum(event["kind"] == "task_retry_exhausted"
                             for event in self.journal.events("retry")), 1)

    def test_retry_event_insert_failure_rolls_back_state_and_log_together(self):
        self.fail_attempt()
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute("""CREATE TRIGGER reject_retry BEFORE INSERT ON events
                WHEN NEW.kind IN ('task_retry_scheduled', 'task_retry_exhausted')
                BEGIN SELECT RAISE(ABORT, 'retry event rejected'); END""")
        before = self.journal.read_run_snapshot("retry"), self.journal.events("retry")
        with self.assertRaisesRegex(JournalError, "retry event rejected"):
            self.schedule()
        with self.assertRaisesRegex(JournalError, "retry event rejected"):
            self.journal.exhaust_task("retry", "work", max_attempts=1)
        self.assertEqual((self.journal.read_run_snapshot("retry"), self.journal.events("retry")), before)
        self.journal.start_task("retry", "work")
        self.journal.recover_interrupted("retry")
        before = self.journal.read_run_snapshot("retry"), self.journal.events("retry")
        with self.assertRaisesRegex(JournalError, "retry event rejected"):
            self.journal.exhaust_task("retry", "work", max_attempts=2)
        self.assertEqual((self.journal.read_run_snapshot("retry"), self.journal.events("retry")), before)

    def test_no_interrupted_tasks_leaves_failed_run_and_event_log_unchanged(self):
        self.fail_attempt()
        self.journal.finish_run("retry", "failed")
        before = self.journal.read_run_snapshot("retry"), self.journal.events("retry")
        self.assertEqual(self.journal.recover_interrupted("retry"), 0)
        self.journal.finish_run("retry", "failed")
        self.assertEqual((self.journal.read_run_snapshot("retry"), self.journal.events("retry")), before)
        self.assertEqual(self.journal._db().execute("PRAGMA user_version").fetchone()[0], 1)


if __name__ == "__main__":
    unittest.main()
