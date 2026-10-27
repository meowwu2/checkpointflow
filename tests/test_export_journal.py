"""Consistent run, checkpoint and event snapshots for read-only export."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.journal import Journal, JournalError


class ExportJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)
        self.writer.initialize_run("selected", "digest", "{}", ("work", "later"))

    def direct_record(self):
        return (self.writer.get_run("selected"), self.writer.task_states("selected"),
                self.writer.events("selected"))

    def test_record_stays_at_one_revision_across_commits_at_both_read_boundaries(self):
        self.writer.start_task("selected", "work")
        before = self.direct_record()
        commits = []
        callback_errors = []
        with Journal(self.path, read_only=True) as reader:
            def advance_writer(statement):
                try:
                    if "SELECT * FROM tasks" in statement and not commits:
                        commits.append("between-run-and-states")
                        self.writer.fail_task("selected", "work", "transient failure")
                        self.writer.finish_run("selected", "failed")
                    elif "SELECT * FROM events" in statement and len(commits) == 1:
                        commits.append("between-states-and-events")
                        self.writer.start_task("selected", "work")
                        self.writer.succeed_task("selected", "work", {"revision": 2})
                        self.writer.start_task("selected", "later")
                        self.writer.succeed_task("selected", "later", {"complete": True})
                        self.writer.finish_run("selected", "succeeded")
                except BaseException as error:
                    # SQLite suppresses trace callback exceptions, so assert them explicitly.
                    callback_errors.append(error)

            reader._db().set_trace_callback(advance_writer)
            captured = reader.read_run_record("selected")
            reader._db().set_trace_callback(None)
            self.assertEqual(callback_errors, [])
            self.assertEqual(commits, ["between-run-and-states", "between-states-and-events"])
            self.assertEqual(captured, before)
            self.assertFalse(reader._db().in_transaction)
            later = reader.read_run_record("selected")
            self.assertEqual(later, self.direct_record())
            self.assertEqual(later[0]["status"], "succeeded")
            self.assertEqual(later[1]["work"]["attempts"], 2)
            self.assertEqual(later[1]["later"]["status"], "succeeded")
            self.assertEqual(later[2][-1]["kind"], "run_succeeded")
            self.assertGreater(later[2][-1]["seq"], captured[2][-1]["seq"])

    def test_record_filters_other_runs_without_renumbering_global_event_sequences(self):
        self.writer.initialize_run("unrelated", "other-digest", "{}", ("outsider",))
        self.writer.start_task("selected", "work")
        self.writer.start_task("unrelated", "outsider")
        self.writer.fail_task("selected", "work", "failure")
        with Journal(self.path, read_only=True) as reader:
            run, states, events = reader.read_run_record("selected")
        self.assertEqual(run["id"], "selected")
        self.assertEqual(set(states), {"work", "later"})
        self.assertEqual(events, self.writer.events("selected"))
        self.assertEqual([event["kind"] for event in events],
                         ["run_created", "task_started", "task_failed"])
        self.assertEqual([event["seq"] for event in events], [1, 3, 5])
        self.assertNotIn("outsider", {event["task_id"] for event in events})

    def test_missing_run_rolls_back_and_keeps_connection_reusable(self):
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "Unknown run"):
                reader.read_run_record("missing")
            self.assertFalse(reader._db().in_transaction)
            self.assertEqual(reader.read_run_record("selected"), self.direct_record())

    def test_invalid_result_and_event_json_roll_back_and_observe_later_repair(self):
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"saved": "已完成"})
        expected = self.direct_record()
        for table, column, identity in (
            ("tasks", "result_json", "task_id = 'work'"),
            ("events", "payload_json", "kind = 'task_succeeded'"),
        ):
            with self.subTest(table=table):
                original = self.writer._db().execute(
                    f"SELECT {column} FROM {table} WHERE run_id = 'selected' AND {identity}"
                ).fetchone()[0]
                self.writer._db().execute(
                    f"UPDATE {table} SET {column} = ? WHERE run_id = 'selected' AND {identity}", ("{",)
                )
                with Journal(self.path, read_only=True) as reader:
                    with self.assertRaisesRegex(JournalError, "Invalid JSON"):
                        reader.read_run_record("selected")
                    self.assertFalse(reader._db().in_transaction)
                    self.writer._db().execute(
                        f"UPDATE {table} SET {column} = ? WHERE run_id = 'selected' AND {identity}", (original,)
                    )
                    self.assertEqual(reader.read_run_record("selected"), expected)

    def test_base_exception_rolls_back_without_swallowing_interruption(self):
        with Journal(self.path, read_only=True) as reader:
            with patch.object(reader, "events", side_effect=KeyboardInterrupt("stop export")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop export"):
                    reader.read_run_record("selected")
            self.assertFalse(reader._db().in_transaction)
            self.assertEqual(reader.read_run_record("selected"), self.direct_record())

    def test_nested_call_does_not_rollback_caller_owned_write_transaction(self):
        connection = self.writer._db()
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute("UPDATE runs SET workflow_digest = 'uncommitted' WHERE id = 'selected'")
            with self.assertRaisesRegex(JournalError, "active transaction"):
                self.writer.read_run_record("selected")
            self.assertTrue(connection.in_transaction)
            self.assertEqual(self.writer.get_run("selected")["digest"], "uncommitted")
            with Journal(self.path, read_only=True) as observer:
                self.assertEqual(observer.get_run("selected")["digest"], "digest")
        finally:
            connection.rollback()
        self.assertEqual(self.writer.read_run_record("selected")[0]["digest"], "digest")

    def test_nested_call_does_not_end_caller_owned_read_snapshot(self):
        with Journal(self.path, read_only=True) as reader:
            reader._db().execute("BEGIN")
            try:
                self.assertEqual(reader.get_run("selected")["status"], "running")
                self.writer.start_task("selected", "work")
                self.writer.fail_task("selected", "work", "failure")
                self.writer.finish_run("selected", "failed")
                with self.assertRaisesRegex(JournalError, "active transaction"):
                    reader.read_run_record("selected")
                self.assertTrue(reader._db().in_transaction)
                self.assertEqual(reader.get_run("selected")["status"], "running")
            finally:
                reader._db().rollback()
            self.assertEqual(reader.read_run_record("selected")[0]["status"], "failed")

    def test_read_only_record_observes_live_wal_without_recovery_or_business_writes(self):
        self.writer._db().execute("PRAGMA wal_autocheckpoint = 0")
        self.writer._db().execute("PRAGMA wal_checkpoint(TRUNCATE)")
        main_bytes = self.path.read_bytes()
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"from": "live WAL"})
        self.writer.start_task("selected", "later")
        expected = self.direct_record()
        self.assertGreater(Path(str(self.path) + "-wal").stat().st_size, 0)
        self.assertEqual(self.path.read_bytes(), main_bytes)
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.read_run_record("selected"), expected)
            self.assertEqual(reader.read_run_record("selected"), expected)
            self.assertFalse(reader._db().in_transaction)
        self.assertEqual(self.path.read_bytes(), main_bytes)
        self.assertEqual(self.direct_record(), expected)
        self.assertEqual(expected[1]["later"]["status"], "running")
        self.assertEqual(expected[2][-1]["kind"], "task_started")
        self.assertEqual(self.writer._db().execute("PRAGMA user_version").fetchone()[0], 1)


if __name__ == "__main__":
    unittest.main()
