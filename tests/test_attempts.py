"""Historical attempts stay tied to their recorded lifecycle and wall clocks."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.attempts import report_attempts
from checkpointflow.journal import Journal, JournalError
from checkpointflow.model import WorkflowError


class AttemptReportTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.path = self.root / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)
        # Historical events need no workflow parsing or output data.
        self.writer.initialize_run("selected", "digest", "{}", ("work", "never"))

    def lifecycle(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "original failure")
        self.writer.start_task("selected", "work")
        self.writer.recover_interrupted("selected")
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"private": "result omitted"})
        return self.writer.events("selected")

    def timestamps(self, start, finish):
        self.writer._db().execute(
            "UPDATE events SET created_at = ? WHERE kind = 'task_started'", (start,),
        )
        self.writer._db().execute(
            "UPDATE events SET created_at = ? WHERE kind = 'task_failed'", (finish,),
        )

    def test_failed_interrupted_and_succeeded_attempts_keep_original_history(self):
        events = self.lifecycle()
        before = self.writer.read_run_record("selected")

        report = report_attempts(self.path, "selected", "work")

        self.assertEqual(set(report), {"run_id", "task_id", "attempts", "page"})
        self.assertEqual([row["attempt"] for row in report["attempts"]], [1, 2, 3])
        self.assertEqual([row["status"] for row in report["attempts"]],
                         ["failed", "interrupted", "succeeded"])
        self.assertEqual([row["error"] for row in report["attempts"]], ["original failure", None, None])
        self.assertEqual([row["start_seq"] for row in report["attempts"]], [2, 4, 6])
        self.assertEqual([row["end_seq"] for row in report["attempts"]], [3, 5, 7])
        self.assertEqual(report["page"]["through"], events[-1]["seq"])
        self.assertTrue(all("result" not in row for row in report["attempts"]))
        self.assertEqual(report, report_attempts(self.path, "selected", "work"))
        self.assertEqual(self.writer.read_run_record("selected"), before)

    def test_prefix_before_completion_remains_recorded_running_after_real_success(self):
        self.writer.start_task("selected", "work")
        initial = report_attempts(self.path, "selected", "work", limit=1)
        through = initial["page"]["through"]
        self.assertEqual(initial["attempts"][0]["status"], "recorded_running")
        self.assertIsNone(initial["attempts"][0]["end_seq"])
        self.assertIsNone(initial["attempts"][0]["elapsed_seconds"])
        self.writer.succeed_task("selected", "work", {"published": True})

        frozen = report_attempts(self.path, "selected", "work", limit=1, through=through)

        self.assertEqual(frozen, initial)
        self.assertEqual(report_attempts(self.path, "selected", "work")["attempts"][0]["status"], "succeeded")
        self.assertEqual(self.writer.task_states("selected")["work"]["attempts"], 1)

    def test_pages_preserve_start_sequence_gaps_and_join_to_whole_report(self):
        self.writer.initialize_run("other", "digest", "{}", ("outside",))
        self.writer.start_task("other", "outside")
        self.lifecycle()
        whole = report_attempts(self.path, "selected", "work")
        first = report_attempts(self.path, "selected", "work", limit=2)
        second = report_attempts(
            self.path, "selected", "work", limit=2,
            after=first["page"]["next_after"], through=first["page"]["through"],
        )
        self.assertEqual(first["attempts"] + second["attempts"], whole["attempts"])
        self.assertEqual(first["page"]["next_after"], first["attempts"][-1]["start_seq"])
        self.assertFalse(second["page"]["has_more"])
        endpoint = report_attempts(
            self.path, "selected", "work", after=whole["page"]["through"],
            through=whole["page"]["through"],
        )
        self.assertEqual(endpoint["attempts"], [])
        self.assertIsNone(endpoint["page"]["next_after"])

    def test_wall_clock_duration_handles_offsets_precision_and_reversal(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "failure")
        for start, finish, elapsed, issue in (
            ("2026-11-01T13:00:00.100000+01:00", "2026-11-01T12:00:02.350000+00:00", 2.25, None),
            ("2026-11-01T12:00:02+00:00", "2026-11-01T12:00:01+00:00", None, "clock_reversed"),
            ("2026-11-01T12:00:00Z", "2026-11-01T12:00:00Z", 0.0, None),
        ):
            with self.subTest(start=start, finish=finish):
                self.timestamps(start, finish)
                row = report_attempts(self.path, "selected", "work")["attempts"][0]
                self.assertEqual(row["started_at"], start)
                self.assertEqual(row["finished_at"], finish)
                self.assertEqual(row["elapsed_seconds"], elapsed)
                self.assertEqual(row["time_issue"], issue)

    def test_invalid_or_naive_timestamps_remain_visible_without_fabricated_duration(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "failure")
        for start, finish in (
            ("not a date", "2026-11-01T12:00:02+00:00"),
            ("2026-11-01T12:00:00+00:00", "2026-11-01T12:00:02"),
            ("9999-12-31T23:59:59-23:59", "9999-12-31T23:59:59+00:00"),
        ):
            with self.subTest(start=start, finish=finish):
                self.timestamps(start, finish)
                row = report_attempts(self.path, "selected", "work")["attempts"][0]
                self.assertEqual((row["started_at"], row["finished_at"]), (start, finish))
                self.assertIsNone(row["elapsed_seconds"])
                self.assertEqual(row["time_issue"], "invalid_timestamp")

    def test_unfinished_attempt_checks_its_saved_start_clock_only(self):
        self.writer.start_task("selected", "work")
        self.writer._db().execute("UPDATE events SET created_at = 'invalid' WHERE kind = 'task_started'")

        row = report_attempts(self.path, "selected", "work")["attempts"][0]

        self.assertEqual(row["status"], "recorded_running")
        self.assertEqual(row["time_issue"], "invalid_timestamp")
        self.assertIsNone(row["elapsed_seconds"])
        self.assertIsNone(row["finished_at"])

    def test_invalid_start_attempt_numbers_and_regression_are_rejected(self):
        self.lifecycle()
        for payload in ("{}", "[]", '{"attempt":true}', '{"attempt":0}', '{"attempt":"1"}'):
            with self.subTest(payload=payload):
                self.writer._db().execute("UPDATE events SET payload_json = ? WHERE seq = 2", (payload,))
                with self.assertRaisesRegex(JournalError, "attempt"):
                    report_attempts(self.path, "selected", "work")
        self.writer._db().execute("UPDATE events SET payload_json = '{\"attempt\":1}' WHERE seq IN (2,4)")
        # A same-number interruption lets the report reach the duplicate start.
        self.writer._db().execute("UPDATE events SET payload_json = '{\"attempt\":1}' WHERE seq = 5")
        with self.assertRaisesRegex(JournalError, "must increase"):
            report_attempts(self.path, "selected", "work")

    def test_failure_errors_and_interruption_identity_are_validated(self):
        self.lifecycle()
        self.writer._db().execute("UPDATE events SET payload_json = '{\"error\":null}' WHERE seq = 3")
        with self.assertRaisesRegex(JournalError, "text error"):
            report_attempts(self.path, "selected", "work")
        self.writer._db().execute("UPDATE events SET payload_json = '{\"error\":\"original\"}' WHERE seq = 3")
        for payload in ('{"attempt":1}', '{"attempt":true}', '{}'):
            with self.subTest(payload=payload):
                self.writer._db().execute("UPDATE events SET payload_json = ? WHERE seq = 5", (payload,))
                with self.assertRaisesRegex(JournalError, "attempt"):
                    report_attempts(self.path, "selected", "work")

    def test_success_payload_result_and_definition_are_not_loaded(self):
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"private": "not returned"})
        self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE kind = 'task_succeeded'")
        self.writer._db().execute("UPDATE tasks SET result_json = '{' WHERE task_id = 'work'")
        self.writer._db().execute("UPDATE runs SET workflow_json = '{' WHERE id = 'selected'")
        workdir = self.root / "never-accessed"
        original_resolve = Path.resolve

        def guard_workdir(path, *args, **kwargs):
            if path == workdir or workdir in path.parents:
                raise AssertionError("attempt report resolved workdir")
            return original_resolve(path, *args, **kwargs)

        with patch.object(Path, "resolve", guard_workdir):
            report = report_attempts(self.path, "selected", "work")

        self.assertEqual(report["attempts"][0]["status"], "succeeded")
        self.assertIsNone(report["attempts"][0]["error"])
        self.assertNotIn("private", str(report))
        self.assertFalse(workdir.exists())

    def test_nontext_timestamps_are_corruption_not_stringified(self):
        self.writer.start_task("selected", "work")
        self.writer._db().execute("UPDATE events SET created_at = ? WHERE kind = 'task_started'", (b"blob",))
        with self.assertRaisesRegex(JournalError, "timestamps must be text"):
            report_attempts(self.path, "selected", "work")

    def test_missing_database_run_task_and_unstarted_task_are_side_effect_free(self):
        missing = self.root / "missing" / "journal.sqlite"
        with self.assertRaisesRegex(WorkflowError, "journal does not exist"):
            report_attempts(missing, "selected", "work")
        self.assertFalse(missing.parent.exists())
        before = self.writer.read_run_record("selected")
        for run_id, task_id in (("missing", "work"), ("selected", "missing")):
            with self.subTest(run_id=run_id, task_id=task_id):
                with self.assertRaises(JournalError):
                    report_attempts(self.path, run_id, task_id)
        empty = report_attempts(self.path, "selected", "never")
        self.assertEqual(empty["attempts"], [])
        self.assertFalse(empty["page"]["has_more"])
        self.assertEqual(self.writer.read_run_record("selected"), before)


if __name__ == "__main__":
    unittest.main()
