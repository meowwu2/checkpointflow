"""Consistent read-only execution conditions without result/history loading."""

from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.journal import (
    Journal, JournalError, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA,
)


class DiagnosticJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)
        self.writer.initialize_run("selected", "digest", "{}", ("work", "later"))

    def scheduled_retry(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "暂时失败")
        self.writer.schedule_retry(
            "selected", "work", max_attempts=3, delay_seconds=10,
            error_type="TransientError", not_before=111.0,
        )

    def test_run_cancellation_and_deadlines_stay_at_one_wal_snapshot(self):
        self.scheduled_retry()
        before = self.writer.read_diagnostic_snapshot("selected")
        changes, errors = [], []
        with Journal(self.path, read_only=True) as reader:
            def advance_writer(statement):
                if "SELECT task_id, status, attempts, error" not in statement or changes:
                    return
                try:
                    self.writer.start_task("selected", "work", now=111.0)
                    self.writer.request_cancel("selected")
                    self.writer.succeed_task("selected", "work", {"kept": True})
                    changes.append("claimed-cancelled-and-settled")
                except BaseException as error:
                    errors.append(error)

            reader._db().set_trace_callback(advance_writer)
            captured = reader.read_diagnostic_snapshot("selected")
            reader._db().set_trace_callback(None)
            self.assertEqual(errors, [])
            self.assertEqual(changes, ["claimed-cancelled-and-settled"])
            self.assertEqual(captured, before)
            self.assertFalse(captured[0]["cancel_requested"])
            self.assertEqual(captured[1]["work"]["retry_not_before"], 111.0)
            self.assertFalse(reader._db().in_transaction)
            later = reader.read_diagnostic_snapshot("selected")
            self.assertTrue(later[0]["cancel_requested"])
            self.assertEqual(later[1]["work"]["status"], "succeeded")
            self.assertEqual(later[1]["work"]["attempts"], 2)
            self.assertIsNone(later[1]["work"]["retry_not_before"])

    def test_result_and_event_payloads_are_not_read_or_decoded(self):
        self.writer._db().execute(
            "UPDATE tasks SET result_json = ? WHERE run_id = 'selected'", ("{" + "x" * 100000,)
        )
        self.writer._db().execute("UPDATE events SET payload_json = '{'")
        with Journal(self.path, read_only=True) as reader:
            blocked_reads = []

            def authorize(action, table, column, *unused):
                if action == sqlite3.SQLITE_READ and (
                    table == "events" or (table == "tasks" and column == "result_json")
                ):
                    blocked_reads.append((table, column))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            reader._db().set_authorizer(authorize)
            try:
                with patch("checkpointflow.journal._decode_json", side_effect=AssertionError("unexpected decode")):
                    run, states = reader.read_diagnostic_snapshot("selected")
            finally:
                reader._db().set_authorizer(None)
            self.assertEqual(blocked_reads, [])
            self.assertEqual(run["workflow_json"], "{}")
            self.assertEqual(states["work"], {
                "status": "pending", "attempts": 0, "error": None, "retry_not_before": None,
            })

    def test_caller_write_transaction_remains_uncommitted_and_owned(self):
        connection = self.writer._db()
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute("UPDATE runs SET workflow_digest = 'pending' WHERE id = 'selected'")
            with self.assertRaisesRegex(JournalError, "active transaction"):
                self.writer.read_diagnostic_snapshot("selected")
            self.assertTrue(connection.in_transaction)
            self.assertEqual(self.writer.get_run("selected")["digest"], "pending")
            with Journal(self.path, read_only=True) as reader:
                self.assertEqual(reader.get_run("selected")["digest"], "digest")
        finally:
            connection.rollback()

    def test_caller_read_snapshot_is_not_ended(self):
        with Journal(self.path, read_only=True) as reader:
            connection = reader._db()
            connection.execute("BEGIN")
            try:
                self.assertEqual(reader.task_states("selected")["work"]["attempts"], 0)
                self.writer.start_task("selected", "work")
                with self.assertRaisesRegex(JournalError, "active transaction"):
                    reader.read_diagnostic_snapshot("selected")
                self.assertTrue(connection.in_transaction)
                self.assertEqual(reader.task_states("selected")["work"]["attempts"], 0)
            finally:
                connection.rollback()
            self.assertEqual(reader.read_diagnostic_snapshot("selected")[1]["work"]["attempts"], 1)

    def test_unknown_run_and_invalid_deadline_release_snapshot_for_reuse(self):
        self.scheduled_retry()
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "Unknown run"):
                reader.read_diagnostic_snapshot("missing")
            self.assertFalse(reader._db().in_transaction)
            for deadline in (-1.0, float("inf"), "not a timestamp"):
                with self.subTest(deadline=deadline):
                    self.writer._db().execute(
                        "UPDATE tasks SET retry_not_before = ? WHERE run_id = 'selected' AND task_id = 'work'",
                        (deadline,),
                    )
                    with self.assertRaisesRegex(JournalError, "finite nonnegative"):
                        reader.read_diagnostic_snapshot("selected")
                    self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("UPDATE tasks SET retry_not_before = NULL WHERE run_id = 'selected'")
            self.assertIsNone(reader.read_diagnostic_snapshot("selected")[1]["work"]["retry_not_before"])

    def test_interruption_and_sql_failure_rollback_only_owned_snapshot(self):
        with Journal(self.path, read_only=True) as reader:
            with patch.object(reader, "get_run", side_effect=KeyboardInterrupt("stop reading")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop reading"):
                    reader.read_diagnostic_snapshot("selected")
            self.assertFalse(reader._db().in_transaction)
            connection = reader._db()
            connection.set_authorizer(
                lambda action, table, column, *unused: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and table == "tasks" and column == "status"
                else sqlite3.SQLITE_OK
            )
            try:
                with self.assertRaises(JournalError):
                    reader.read_diagnostic_snapshot("selected")
                self.assertFalse(connection.in_transaction)
            finally:
                connection.set_authorizer(None)
            self.assertEqual(set(reader.read_diagnostic_snapshot("selected")[1]), {"work", "later"})

    def test_supported_legacy_versions_preserve_schema_bytes_and_running_attempts(self):
        for version in (1, 2, 3):
            with self.subTest(version=version):
                path = self.path.with_name(f"version-{version}.sqlite")
                with closing(sqlite3.connect(path)) as connection:
                    for position, statement in enumerate(_SCHEMA):
                        connection.execute(_RUNS_V3 if version == 3 and position == 0 else statement)
                    if version >= 2:
                        connection.execute(_ADD_RETRY_DEADLINE)
                    connection.execute(f"PRAGMA user_version = {version}")
                    connection.execute(
                        "INSERT INTO runs (id, workflow_digest, workflow_json, status) "
                        "VALUES ('legacy', 'digest', '{}', 'running')"
                    )
                    connection.execute(
                        "INSERT INTO tasks (run_id, task_id, position, status, attempts, result_json, error) "
                        "VALUES ('legacy', 'work', 0, 'running', 2, '{', '保留')"
                    )
                    if version >= 2:
                        connection.execute("UPDATE tasks SET retry_not_before = 111.0")
                    connection.execute(
                        "INSERT INTO events (run_id, kind, payload_json, created_at) "
                        "VALUES ('legacy', 'run_created', '{', 'unchanged')"
                    )
                    connection.commit()
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    run, states = reader.read_diagnostic_snapshot("legacy")
                    self.assertFalse(run["cancel_requested"])
                    self.assertEqual(states["work"], {
                        "status": "running", "attempts": 2, "error": "保留",
                        "retry_not_before": None if version == 1 else 111.0,
                    })
                    self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], version)
                self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
