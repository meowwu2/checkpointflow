"""Versioned journal migration and transactionally persisted retry deadlines."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.backup import backup_journal
from checkpointflow.exporting import export_run
from checkpointflow.journal import Journal, JournalError, _SCHEMA
from checkpointflow.model import parse_workflow, workflow_digest


class RetryDeadlineJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.path = self.root / "journal.sqlite"

    def legacy_fixture(self, path=None):
        """Build an actual v1 database, never a downgraded v2 database."""
        path = self.path if path is None else path
        definition = {"name": "legacy", "tasks": [
            {"id": task_id, "op": "fail_once"} for task_id in ("done", "gate", "waiting", "never")
        ]}
        workflow = parse_workflow(definition)
        digest = workflow_digest(workflow)
        snapshot = json.dumps({"workflow": definition, "workdir": str(self.root / "legacy-work")})
        result = {"message": "保留", "values": [True, None, 7]}
        events = [
            ("run_created", None, {"digest": digest}),
            ("task_started", "done", {"attempt": 1}),
            ("task_succeeded", "done", {"result": result}),
            ("task_started", "gate", {"attempt": 1}),
            ("task_failed", "gate", {"error": "legacy failure"}),
            ("task_retry_scheduled", "gate", {"attempt": 1, "next_attempt": 2,
                "max_attempts": 3, "delay_seconds": 30, "error_type": "TransientError"}),
            ("task_started", "waiting", {"attempt": 1}),
            ("task_failed", "waiting", {"error": "previous failure"}),
            ("task_started", "waiting", {"attempt": 2}),
        ]
        with closing(sqlite3.connect(path, isolation_level=None)) as connection:
            for statement in _SCHEMA:
                connection.execute(statement)
            connection.execute("PRAGMA user_version = 1")
            connection.execute("INSERT INTO runs VALUES ('legacy', ?, ?, 'running')", (digest, snapshot))
            connection.executemany("INSERT INTO tasks VALUES ('legacy', ?, ?, ?, ?, ?, ?)", [
                ("done", 0, "succeeded", 1, json.dumps(result), None),
                ("gate", 1, "failed", 1, None, "legacy failure"),
                ("waiting", 2, "running", 2, None, None),
                ("never", 3, "pending", 0, None, None),
            ])
            for kind, task_id, payload in events:
                connection.execute(
                    "INSERT INTO events (run_id, kind, task_id, payload_json, created_at) "
                    "VALUES ('legacy', ?, ?, ?, '2026-10-26T13:00:00+00:00')",
                    (kind, task_id, json.dumps(payload, ensure_ascii=False)),
                )
        return workflow

    def logical_data(self, path=None):
        path = self.path if path is None else path
        with closing(sqlite3.connect(path)) as connection:
            return (
                connection.execute("SELECT id,workflow_digest,workflow_json,status FROM runs ORDER BY id").fetchall(),
                connection.execute("SELECT run_id,task_id,position,status,attempts,result_json,error "
                                   "FROM tasks ORDER BY run_id,position").fetchall(),
                connection.execute("SELECT * FROM events ORDER BY seq").fetchall(),
                connection.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall(),
            )

    def failed_journal(self):
        journal = Journal(self.path)
        self.addCleanup(journal.close)
        journal.initialize_run("retry", "digest", "{}", ("work",))
        journal.start_task("retry", "work")
        journal.fail_task("retry", "work", "transient failure")
        return journal

    def schedule(self, journal, not_before=1000.0):
        journal.schedule_retry("retry", "work", max_attempts=3, delay_seconds=30,
                               error_type="TransientError", not_before=not_before)

    def test_v1_migration_preserves_every_logical_row_event_counter_and_export(self):
        workflow = self.legacy_fixture()
        before = self.logical_data()
        exported = export_run(self.path, "legacy")
        encoded = json.dumps(exported, sort_keys=True, ensure_ascii=True).encode()
        expected_hash = hashlib.sha256(encoded).hexdigest()
        with Journal(self.path) as journal:
            self.assertEqual(journal._db().execute("PRAGMA user_version").fetchone()[0], 3)
            journal.validate_schema()
            self.assertEqual(journal.get_run("legacy")["digest"], workflow_digest(workflow))
            self.assertEqual(journal.get_run("legacy")["workflow_json"], before[0][0][2])
            self.assertEqual([tuple(row) for row in journal._db().execute("SELECT retry_not_before FROM tasks")],
                             [(None,)] * 4)
            for task_id in ("done", "gate", "waiting", "never"):
                self.assertIsNone(journal.retry_deadline("legacy", task_id))
            self.assertEqual(self.logical_data(), before)
        after = export_run(self.path, "legacy")
        self.assertEqual(after, exported)
        self.assertEqual(hashlib.sha256(json.dumps(after, sort_keys=True, ensure_ascii=True).encode()).hexdigest(),
                         expected_hash)
        self.assertEqual(after["format_version"], 1)
        self.assertNotIn("retry_not_before", after["tasks"]["gate"])
        self.assertNotIn("not_before", after["events"][5]["payload"])
        with Journal(self.path) as reopened:
            self.assertEqual(reopened.get_run("legacy")["digest"], workflow_digest(workflow))
        self.assertEqual(self.logical_data(), before)

    def test_read_only_v1_export_and_backup_do_not_upgrade_or_change_source(self):
        self.legacy_fixture()
        before_bytes = self.path.read_bytes()
        before = self.logical_data()
        with Journal(self.path, read_only=True) as reader:
            reader.validate_schema()
            self.assertIsNone(reader.retry_deadline("legacy", "gate"))
            self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], 1)
        exported = export_run(self.path, "legacy")
        destination = self.root / "legacy-copy.sqlite"
        backup_journal(self.path, destination)
        self.assertEqual(self.path.read_bytes(), before_bytes)
        self.assertEqual(self.logical_data(), before)
        self.assertEqual(export_run(destination, "legacy"), exported)
        with Journal(destination, read_only=True) as copied:
            self.assertEqual(copied._db().execute("PRAGMA user_version").fetchone()[0], 1)
            self.assertNotIn("retry_not_before", [row[1] for row in copied._db().execute("PRAGMA table_info(tasks)")])

    def test_migration_alter_and_version_failures_roll_back_without_switching_delete_mode(self):
        original_connect = sqlite3.connect
        for failure in ("alter", "version"):
            with self.subTest(failure=failure):
                path = self.root / f"rollback-{failure}.sqlite"
                self.legacy_fixture(path)
                before = path.read_bytes(), self.logical_data(path)

                def connect_with_fault(*args, **kwargs):
                    connection = original_connect(*args, **kwargs)
                    if str(args[0]) == str(path):
                        def authorize(action, first, second, database, origin):
                            if failure == "alter" and action == sqlite3.SQLITE_ALTER_TABLE:
                                return sqlite3.SQLITE_DENY
                            if (failure == "version" and action == sqlite3.SQLITE_PRAGMA
                                    and first.lower() == "user_version" and second == "3"):
                                return sqlite3.SQLITE_DENY
                            return sqlite3.SQLITE_OK
                        connection.set_authorizer(authorize)
                    return connection

                with patch("checkpointflow.journal.sqlite3.connect", side_effect=connect_with_fault):
                    with self.assertRaises(JournalError):
                        Journal(path)
                self.assertEqual((path.read_bytes(), self.logical_data(path)), before)
                with closing(original_connect(path)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 1)
                    self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
                    self.assertNotIn("retry_not_before", [row[1] for row in connection.execute("PRAGMA table_info(tasks)")])

    def test_invalid_v1_schema_is_rejected_before_any_physical_mode_change(self):
        self.legacy_fixture()
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute("DROP INDEX events_run_seq")
        before = self.path.read_bytes()
        with self.assertRaisesRegex(JournalError, "schema mismatch"):
            Journal(self.path)
        self.assertEqual(self.path.read_bytes(), before)
        with closing(sqlite3.connect(self.path)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 1)
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")

    def test_post_commit_configuration_failure_keeps_the_completed_migration(self):
        self.legacy_fixture()
        before = self.logical_data()
        original_connect = sqlite3.connect

        def refuse_wal(*args, **kwargs):
            connection = original_connect(*args, **kwargs)
            if str(args[0]) == str(self.path):
                def authorize(action, first, second, database, origin):
                    if (action == sqlite3.SQLITE_PRAGMA and first.lower() == "journal_mode"
                            and second is not None and second.lower() == "wal"):
                        return sqlite3.SQLITE_DENY
                    return sqlite3.SQLITE_OK
                connection.set_authorizer(authorize)
            return connection

        with patch("checkpointflow.journal.sqlite3.connect", side_effect=refuse_wal):
            with self.assertRaises(JournalError):
                Journal(self.path)
        self.assertEqual(self.logical_data(), before)
        with Journal(self.path, read_only=True) as reader:
            reader.validate_schema()
            self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertEqual(reader._db().execute("PRAGMA journal_mode").fetchone()[0], "delete")
            self.assertIsNone(reader.retry_deadline("legacy", "gate"))

    def test_concurrent_writers_upgrade_once_and_preserve_existing_data(self):
        self.legacy_fixture()
        before = self.logical_data()

        def open_journal(_):
            with Journal(self.path) as journal:
                journal.validate_schema()
                return journal._db().execute("PRAGMA user_version").fetchone()[0]

        with ThreadPoolExecutor(max_workers=4) as executor:
            self.assertEqual(list(executor.map(open_journal, range(4))), [3] * 4)
        self.assertEqual(self.logical_data(), before)
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual([row[1] for row in reader._db().execute("PRAGMA table_info(tasks)")].count("retry_not_before"), 1)

    def test_deadline_is_durable_but_does_not_change_checkpoint_or_legacy_event_shape(self):
        journal = self.failed_journal()
        before = journal.task_states("retry")
        self.schedule(journal)
        self.assertEqual(journal.task_states("retry"), before)
        self.assertEqual(journal.events("retry")[-1]["payload"]["not_before"], 1000.0)
        journal.schedule_retry("retry", "work", max_attempts=3, delay_seconds=30, error_type="TransientError")
        self.assertNotIn("not_before", journal.events("retry")[-1]["payload"])
        self.assertEqual(journal.retry_deadline("retry", "work"), 1000.0)
        journal.close()
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.retry_deadline("retry", "work"), 1000.0)
            self.assertEqual(reader.task_states("retry"), before)

    def test_start_enforces_deadline_atomically_and_consumes_it_at_boundary(self):
        journal = self.failed_journal()
        self.schedule(journal)
        before = journal.read_run_record("retry")
        with self.assertRaisesRegex(JournalError, "retry deadline"):
            journal.start_task("retry", "work", now=999.99)
        with patch("checkpointflow.journal.time.time", return_value=999):
            with self.assertRaises(JournalError):
                journal.start_task("retry", "work")
        self.assertEqual(journal.read_run_record("retry"), before)
        self.assertEqual(journal.retry_deadline("retry", "work"), 1000.0)
        self.assertEqual(journal.start_task("retry", "work", now=1000), 2)
        self.assertIsNone(journal.retry_deadline("retry", "work"))
        self.assertEqual(journal.events("retry")[-1]["payload"], {"attempt": 2})
        journal.fail_task("retry", "work", "retry at epoch zero")
        self.schedule(journal, 0)
        self.assertEqual(journal.retry_deadline("retry", "work"), 0.0)
        self.assertEqual(journal.start_task("retry", "work", now=0), 3)

    def test_default_start_samples_wall_clock_after_acquiring_write_transaction(self):
        journal = self.failed_journal()
        self.schedule(journal, 110)
        before = journal.read_run_record("retry")
        clock = {"now": 110}

        def clock_moves_during_acquisition(statement):
            if statement == "BEGIN IMMEDIATE":
                clock["now"] = 109

        journal._db().set_trace_callback(clock_moves_during_acquisition)
        try:
            with patch("checkpointflow.journal.time.time", side_effect=lambda: clock["now"]):
                self.assertEqual(clock["now"], 110)
                with self.assertRaisesRegex(JournalError, "retry deadline"):
                    journal.start_task("retry", "work")
        finally:
            journal._db().set_trace_callback(None)
        self.assertEqual(clock["now"], 109)
        self.assertEqual(journal.retry_deadline("retry", "work"), 110.0)
        self.assertEqual(journal.read_run_record("retry"), before)

    def test_deadline_and_start_event_failures_roll_back_together(self):
        journal = self.failed_journal()
        before = journal.read_run_record("retry")
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute("""CREATE TRIGGER reject_retry BEFORE INSERT ON events
                WHEN NEW.kind = 'task_retry_scheduled'
                BEGIN SELECT RAISE(ABORT, 'retry rejected'); END""")
        with self.assertRaisesRegex(JournalError, "retry rejected"):
            self.schedule(journal)
        self.assertIsNone(journal.retry_deadline("retry", "work"))
        self.assertEqual(journal.read_run_record("retry"), before)
        journal._db().execute("DROP TRIGGER reject_retry")
        self.schedule(journal)
        before = journal.read_run_record("retry")
        journal._db().execute("""CREATE TRIGGER reject_start BEFORE INSERT ON events
            WHEN NEW.kind IN ('task_started', 'task_retry_scheduled', 'task_retry_exhausted')
            BEGIN SELECT RAISE(ABORT, 'start rejected'); END""")
        with self.assertRaisesRegex(JournalError, "start rejected"):
            journal.start_task("retry", "work", now=1000)
        self.assertEqual(journal.retry_deadline("retry", "work"), 1000.0)
        self.assertEqual(journal.read_run_record("retry"), before)
        with self.assertRaises(JournalError):
            self.schedule(journal, 2000)
        with self.assertRaises(JournalError):
            journal.exhaust_task("retry", "work", max_attempts=1)
        self.assertEqual(journal.retry_deadline("retry", "work"), 1000.0)
        self.assertEqual(journal.read_run_record("retry"), before)

    def test_invalid_deadlines_and_times_raise_public_errors_without_mutations(self):
        journal = self.failed_journal()
        before = journal.read_run_record("retry")
        for invalid in (-1, float("nan"), float("inf"), True, "10", b"10", 10**1000):
            with self.subTest(invalid=type(invalid)):
                with self.assertRaises(JournalError):
                    self.schedule(journal, invalid)
                with self.assertRaises(JournalError):
                    journal.start_task("retry", "work", now=invalid)
        self.assertEqual(journal.read_run_record("retry"), before)
        for stored in (-1, float("inf"), "bad timestamp", b"10"):
            with self.subTest(stored=stored):
                journal._db().execute("UPDATE tasks SET retry_not_before = ? WHERE task_id = 'work'", (stored,))
                with Journal(self.path, read_only=True) as reader:
                    with self.assertRaises(JournalError):
                        reader.retry_deadline("retry", "work")
                with self.assertRaises(JournalError):
                    journal.start_task("retry", "work", now=1000)
        self.assertEqual(journal.read_run_record("retry"), before)

    def test_exhaustion_and_success_clear_deadlines_and_exhaustion_remains_idempotent(self):
        journal = self.failed_journal()
        self.schedule(journal)
        journal.exhaust_task("retry", "work", max_attempts=1)
        self.assertIsNone(journal.retry_deadline("retry", "work"))
        before = journal.read_run_record("retry")
        journal.exhaust_task("retry", "work", max_attempts=1)
        self.assertEqual(journal.read_run_record("retry"), before)
        journal.start_task("retry", "work", now=0)
        journal._db().execute("UPDATE tasks SET retry_not_before = 2000 WHERE task_id = 'work'")
        journal.succeed_task("retry", "work", {})
        self.assertIsNone(journal.retry_deadline("retry", "work"))

    def test_deadline_missing_identity_and_read_only_mutations_are_public_errors(self):
        journal = self.failed_journal()
        for run_id, task_id in (("missing", "work"), ("retry", "missing")):
            with self.assertRaises(JournalError):
                journal.retry_deadline(run_id, task_id)
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "read-only"):
                self.schedule(reader)
            with self.assertRaisesRegex(JournalError, "read-only"):
                reader.start_task("retry", "work", now=1000)


if __name__ == "__main__":
    unittest.main()
