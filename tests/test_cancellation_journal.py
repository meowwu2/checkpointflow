"""Persistent cancellation transitions and lossless runs-table migration."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
from threading import Barrier
import unittest
from unittest.mock import patch

from checkpointflow.exporting import export_run
from checkpointflow.journal import (
    Journal, JournalError, RunCancellationRequested, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA,
)
from checkpointflow.model import parse_workflow, workflow_digest


class CancellationJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.path = self.root / "journal.sqlite"

    def journal(self):
        journal = Journal(self.path)
        self.addCleanup(journal.close)
        journal.initialize_run("cancel", "digest", "{}", ("finished", "active", "later"))
        journal.start_task("cancel", "finished")
        journal.succeed_task("cancel", "finished", {"saved": "完成"})
        return journal

    def legacy(self, path, version, *, runs_sql=None):
        workflow = parse_workflow({"name": "legacy", "tasks": [
            {"id": "done", "op": "fail_once"}, {"id": "work", "op": "fail_once"},
        ]})
        snapshot = json.dumps({"workflow": {"name": workflow.name, "tasks": [
            {"id": task.id, "op": task.op} for task in workflow.tasks
        ]}, "workdir": str(self.root / "legacy-work")})
        with closing(sqlite3.connect(path, isolation_level=None)) as connection:
            for position, statement in enumerate(_SCHEMA):
                connection.execute(runs_sql if position == 0 and runs_sql is not None else statement)
            if version == 2:
                connection.execute(_ADD_RETRY_DEADLINE)
            connection.execute(f"PRAGMA user_version = {version}")
            connection.execute("INSERT INTO runs VALUES ('legacy', ?, ?, 'failed')", (workflow_digest(workflow), snapshot))
            connection.execute("INSERT INTO tasks (run_id,task_id,position,status,attempts,result_json,error) "
                               "VALUES ('legacy','done',0,'succeeded',1,'{\"saved\":7}',NULL)")
            connection.execute("INSERT INTO tasks (run_id,task_id,position,status,attempts,result_json,error) "
                               "VALUES ('legacy','work',1,'failed',2,NULL,'old failure')")
            if version == 2:
                connection.execute("UPDATE tasks SET retry_not_before = 1234.5 WHERE task_id = 'work'")
            connection.execute("INSERT INTO events VALUES (7,'legacy','run_created',NULL,'{}','old timestamp')")
            connection.execute("INSERT INTO events VALUES (11,'legacy','task_failed','work',"
                               "'{\"error\":\"old failure\"}','old timestamp')")
            connection.execute("CREATE TABLE notes (run_id TEXT REFERENCES runs(id), note TEXT)")
            connection.execute("INSERT INTO notes VALUES ('legacy','preserve me')")
            connection.execute("CREATE INDEX notes_note ON notes(note)")
            connection.execute("CREATE INDEX extra_task_attempts ON tasks(attempts)")

    @staticmethod
    def legacy_data(path):
        with closing(sqlite3.connect(path)) as connection:
            fields = [row[1] for row in connection.execute("PRAGMA table_info(tasks)")]
            deadline = "retry_not_before" if "retry_not_before" in fields else "NULL"
            return (
                connection.execute("SELECT id,workflow_digest,workflow_json,status FROM runs ORDER BY id").fetchall(),
                connection.execute("SELECT run_id,task_id,position,status,attempts,result_json,error, "
                                   f"{deadline} FROM tasks ORDER BY position").fetchall(),
                connection.execute("SELECT * FROM events ORDER BY seq").fetchall(),
                connection.execute("SELECT * FROM sqlite_sequence ORDER BY name").fetchall(),
                connection.execute("SELECT * FROM notes").fetchall(),
            )

    def test_idle_request_cancels_once_preserving_checkpoints_and_clearing_waits(self):
        journal = self.journal()
        journal.start_task("cancel", "active")
        journal.fail_task("cancel", "active", "preserved failure")
        journal.schedule_retry("cancel", "active", max_attempts=3, delay_seconds=30,
                               error_type="Transient", not_before=1234)
        journal.finish_run("cancel", "failed")
        before = journal.task_states("cancel")
        self.assertTrue(journal.request_cancel("cancel"))
        self.assertEqual(journal.get_run("cancel")["status"], "cancelled")
        self.assertFalse(journal.get_run("cancel")["cancel_requested"])
        self.assertEqual(journal.task_states("cancel"), before)
        self.assertIsNone(journal.retry_deadline("cancel", "active"))
        self.assertEqual([event["kind"] for event in journal.events("cancel")][-2:],
                         ["run_cancel_requested", "run_cancelled"])
        recorded = journal.read_run_record("cancel")
        self.assertFalse(journal.request_cancel("cancel"))
        self.assertFalse(journal.acknowledge_cancel("cancel"))
        self.assertEqual(journal.recover_interrupted("cancel"), 0)
        self.assertEqual(journal.read_run_record("cancel"), recorded)

    def test_pending_request_guards_future_mutations_but_claimed_step_can_finish(self):
        journal = self.journal()
        journal.start_task("cancel", "active")
        before = journal.task_states("cancel")
        self.assertTrue(journal.request_cancel("cancel"))
        self.assertTrue(journal.get_run("cancel")["cancel_requested"])
        self.assertEqual(journal.task_states("cancel"), before)
        events = journal.events("cancel")
        self.assertFalse(journal.request_cancel("cancel"))
        with self.assertRaisesRegex(JournalError, "tasks are running"):
            journal.acknowledge_cancel("cancel")
        for mutation in (
            lambda: journal.start_task("cancel", "later"),
            lambda: journal.schedule_retry("cancel", "active", max_attempts=3, delay_seconds=0, error_type="Transient"),
            lambda: journal.exhaust_task("cancel", "active", max_attempts=1),
            lambda: journal.finish_run("cancel", "succeeded"),
            lambda: journal.finish_run("cancel", "failed"),
            lambda: journal.raise_if_cancelled("cancel"),
        ):
            with self.assertRaises(RunCancellationRequested):
                mutation()
        self.assertEqual(journal.events("cancel"), events)
        journal.succeed_task("cancel", "active", {"claimed": "settled"})
        settled = journal.task_states("cancel")
        self.assertTrue(journal.acknowledge_cancel("cancel"))
        self.assertEqual(journal.task_states("cancel"), settled)
        self.assertFalse(journal.get_run("cancel")["cancel_requested"])
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaises(RunCancellationRequested):
                reader.raise_if_cancelled("cancel")
        with self.assertRaises(RunCancellationRequested):
            journal.start_task("cancel", "later")

    def test_claimed_failure_after_request_preserves_real_failure_cause(self):
        journal = self.journal()
        journal.start_task("cancel", "active")
        journal.request_cancel("cancel")
        journal.fail_task("cancel", "active", "failure after cancellation request")
        self.assertTrue(journal.request_cancel("cancel"))
        self.assertEqual(journal.task_states("cancel")["active"]["error"], "failure after cancellation request")
        self.assertEqual(journal.task_states("cancel")["active"]["attempts"], 1)

    def test_recovery_of_stale_claim_acknowledges_request_without_new_attempt(self):
        journal = self.journal()
        journal.start_task("cancel", "active")
        journal.request_cancel("cancel")
        expected_saved = journal.task_states("cancel")["finished"]
        journal.close()
        with Journal(self.path) as reopened:
            self.assertEqual(reopened.recover_interrupted("cancel"), 1)
            self.assertEqual(reopened.get_run("cancel")["status"], "cancelled")
            self.assertEqual(reopened.task_states("cancel")["finished"], expected_saved)
            self.assertEqual(reopened.task_states("cancel")["active"]["status"], "pending")
            self.assertEqual(reopened.task_states("cancel")["active"]["attempts"], 1)
            self.assertEqual([event["kind"] for event in reopened.events("cancel")][-2:],
                             ["task_interrupted", "run_cancelled"])

    def test_success_committed_before_request_wins_without_new_events(self):
        journal = self.journal()
        for task_id in ("active", "later"):
            journal.start_task("cancel", task_id)
            journal.succeed_task("cancel", task_id, {})
        journal.finish_run("cancel", "succeeded")
        before = journal.read_run_record("cancel")
        self.assertFalse(journal.request_cancel("cancel"))
        self.assertFalse(journal.acknowledge_cancel("cancel"))
        journal.raise_if_cancelled("cancel")
        self.assertEqual(journal.read_run_record("cancel"), before)

    def test_request_and_ack_event_failures_rollback_all_changes(self):
        journal = self.journal()
        for kind in ("run_cancel_requested", "run_cancelled"):
            with self.subTest(kind=kind):
                journal._db().execute(f"""CREATE TRIGGER reject_cancel BEFORE INSERT ON events
                    WHEN NEW.kind = '{kind}'
                    BEGIN SELECT RAISE(ABORT, 'cancel event rejected'); END""")
                before = journal.read_run_record("cancel")
                with self.assertRaisesRegex(JournalError, "cancel event rejected"):
                    journal.request_cancel("cancel")
                self.assertEqual(journal.read_run_record("cancel"), before)
                journal._db().execute("DROP TRIGGER reject_cancel")
        journal.start_task("cancel", "active")
        journal.request_cancel("cancel")
        journal.fail_task("cancel", "active", "settled failure")
        journal._db().execute("UPDATE tasks SET retry_not_before = 999 WHERE task_id = 'active'")
        journal._db().execute("""CREATE TRIGGER reject_ack BEFORE INSERT ON events
            WHEN NEW.kind = 'run_cancelled'
            BEGIN SELECT RAISE(ABORT, 'ack rejected'); END""")
        before = journal.read_run_record("cancel")
        with self.assertRaisesRegex(JournalError, "ack rejected"):
            journal.acknowledge_cancel("cancel")
        self.assertEqual(journal.retry_deadline("cancel", "active"), 999)
        self.assertEqual(journal.read_run_record("cancel"), before)

    def test_parallel_requests_persist_one_request_and_one_ack(self):
        self.journal()
        barrier = Barrier(2)

        def cancel(_):
            with Journal(self.path) as journal:
                barrier.wait(timeout=5)
                return journal.request_cancel("cancel")

        with ThreadPoolExecutor(max_workers=2) as executor:
            self.assertCountEqual(list(executor.map(cancel, range(2))), [True, False])
        with Journal(self.path, read_only=True) as reader:
            kinds = [event["kind"] for event in reader.events("cancel")]
            self.assertEqual(kinds.count("run_cancel_requested"), 1)
            self.assertEqual(kinds.count("run_cancelled"), 1)

    def test_start_race_cannot_claim_a_task_after_the_request_commit(self):
        journal = self.journal()
        barrier = Barrier(2)

        def compete(action):
            with Journal(self.path) as contender:
                barrier.wait(timeout=5)
                try:
                    return contender.start_task("cancel", "active") if action == "start" else contender.request_cancel("cancel")
                except RunCancellationRequested:
                    return "cancelled-before-start"

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(compete, ("start", "cancel")))
        events = journal.events("cancel")
        requested_seq = next(event["seq"] for event in events if event["kind"] == "run_cancel_requested")
        starts = [event for event in events if event["kind"] == "task_started" and event["task_id"] == "active"]
        if results[0] == "cancelled-before-start":
            self.assertEqual(starts, [])
            self.assertEqual(journal.task_states("cancel")["active"]["attempts"], 0)
        else:
            self.assertEqual(len(starts), 1)
            self.assertLess(starts[0]["seq"], requested_seq)
            self.assertEqual(journal.task_states("cancel")["active"]["attempts"], 1)

    def test_missing_identity_and_read_only_mutations_raise_public_errors(self):
        journal = self.journal()
        self.assertFalse(journal.acknowledge_cancel("cancel"))
        journal.raise_if_cancelled("cancel")
        for method in (journal.request_cancel, journal.acknowledge_cancel, journal.raise_if_cancelled):
            with self.assertRaises(JournalError):
                method("missing")
        with Journal(self.path, read_only=True) as reader:
            for method in (reader.request_cancel, reader.acknowledge_cancel):
                with self.assertRaisesRegex(JournalError, "read-only"):
                    method("cancel")

    def test_v1_v2_read_only_compatibility_and_lossless_migration(self):
        for version in (1, 2):
            with self.subTest(version=version):
                path = self.root / f"legacy-{version}.sqlite"
                self.legacy(path, version)
                before = self.legacy_data(path)
                main_bytes = path.read_bytes()
                exported = export_run(path, "legacy")
                with Journal(path, read_only=True) as reader:
                    reader.validate_schema()
                    self.assertFalse(reader.get_run("legacy")["cancel_requested"])
                    self.assertFalse(reader.list_runs()[0]["cancel_requested"])
                    reader.raise_if_cancelled("legacy")
                self.assertEqual(path.read_bytes(), main_bytes)
                with Journal(path) as migrated:
                    migrated.validate_schema()
                    self.assertEqual(migrated._db().execute("PRAGMA user_version").fetchone()[0], 3)
                    self.assertEqual(migrated._db().execute("PRAGMA foreign_keys").fetchone()[0], 1)
                    self.assertEqual(migrated._db().execute("PRAGMA foreign_key_check").fetchall(), [])
                    self.assertFalse(migrated.get_run("legacy")["cancel_requested"])
                    self.assertEqual(migrated.retry_deadline("legacy", "work"), None if version == 1 else 1234.5)
                    with self.assertRaises(sqlite3.IntegrityError):
                        migrated._db().execute("INSERT INTO notes VALUES ('missing','bad foreign key')")
                self.assertEqual(self.legacy_data(path), before)
                self.assertEqual(export_run(path, "legacy"), exported)
                with closing(sqlite3.connect(path)) as connection:
                    self.assertEqual(connection.execute("SELECT name FROM sqlite_master WHERE name IN "
                                                        "('notes_note','extra_task_attempts') ORDER BY name").fetchall(),
                                     [("extra_task_attempts",), ("notes_note",)])

    def test_rebuild_failures_after_drop_and_before_version_restore_schema_data_and_fk(self):
        original_connect = sqlite3.connect
        for point in ("after-drop", "before-version", "interrupted-after-drop"):
            with self.subTest(point=point):
                path = self.root / f"rollback-{point}.sqlite"
                self.legacy(path, 2)
                before = path.read_bytes(), self.legacy_data(path)
                closed_fk = []

                class TrackedConnection(sqlite3.Connection):
                    def execute(self, statement, parameters=()):
                        if point == "interrupted-after-drop" and statement == "ALTER TABLE _checkpointflow_runs_v3 RENAME TO runs":
                            raise KeyboardInterrupt("interrupted migration")
                        return super().execute(statement, parameters)

                    def close(self):
                        closed_fk.append(self.execute("PRAGMA foreign_keys").fetchone()[0])
                        super().close()

                def faulty_connect(*args, **kwargs):
                    if str(args[0]) != str(path):
                        return original_connect(*args, **kwargs)
                    connection = original_connect(*args, **kwargs, factory=TrackedConnection)
                    def authorize(action, first, second, database, origin):
                        if point == "after-drop" and action == sqlite3.SQLITE_ALTER_TABLE:
                            return sqlite3.SQLITE_DENY
                        if (point == "before-version" and action == sqlite3.SQLITE_PRAGMA
                                and first.lower() == "user_version" and second == "3"):
                            return sqlite3.SQLITE_DENY
                        return sqlite3.SQLITE_OK
                    connection.set_authorizer(authorize)
                    return connection

                with patch("checkpointflow.journal.sqlite3.connect", side_effect=faulty_connect):
                    with self.assertRaises(KeyboardInterrupt if point == "interrupted-after-drop" else JournalError):
                        Journal(path)
                self.assertEqual(closed_fk, [1])
                self.assertEqual((path.read_bytes(), self.legacy_data(path)), before)
                with closing(original_connect(path)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
                    self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")
                    self.assertNotIn("cancel_requested", [row[1] for row in connection.execute("PRAGMA table_info(runs)")])
                    self.assertEqual(connection.execute("SELECT name FROM sqlite_master WHERE name = '_checkpointflow_runs_v3'").fetchall(), [])

    def test_old_triggers_views_and_runs_indexes_are_rejected_without_changes(self):
        objects = (
            "CREATE VIEW legacy_view AS SELECT id FROM runs",
            "CREATE VIEW unrelated_view AS SELECT 42 AS value",
            "CREATE TRIGGER notes_trigger AFTER INSERT ON notes BEGIN SELECT 1; END",
            "CREATE INDEX runs_status ON runs(status)",
        )
        for index, statement in enumerate(objects):
            with self.subTest(statement=statement):
                path = self.root / f"custom-{index}.sqlite"
                self.legacy(path, 2)
                with closing(sqlite3.connect(path)) as connection:
                    connection.execute(statement)
                before = path.read_bytes(), self.legacy_data(path)
                with self.assertRaisesRegex(JournalError, "dependent schema object"):
                    Journal(path)
                self.assertEqual((path.read_bytes(), self.legacy_data(path)), before)

    def test_foreign_key_violation_rolls_back_the_rebuild(self):
        self.legacy(self.path, 2)
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute("INSERT INTO notes VALUES ('absent','preexisting violation')")
            connection.commit()
        before = self.path.read_bytes(), self.legacy_data(self.path)
        with self.assertRaisesRegex(JournalError, "Foreign key violations"):
            Journal(self.path)
        self.assertEqual((self.path.read_bytes(), self.legacy_data(self.path)), before)

    def test_extra_legacy_unique_constraint_is_rejected_instead_of_silently_dropped(self):
        customized = _SCHEMA[0].replace("workflow_digest TEXT NOT NULL,", "workflow_digest TEXT NOT NULL UNIQUE,")
        self.legacy(self.path, 2, runs_sql=customized)
        before = self.path.read_bytes(), self.legacy_data(self.path)
        with Journal(self.path, read_only=True) as reader:
            reader.validate_schema()
        with self.assertRaisesRegex(JournalError, "legacy runs definition"):
            Journal(self.path)
        self.assertEqual((self.path.read_bytes(), self.legacy_data(self.path)), before)
        with closing(sqlite3.connect(self.path)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
            self.assertEqual(connection.execute("SELECT sql FROM sqlite_master WHERE name = 'runs'").fetchone()[0], customized)
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "delete")

    def test_v3_definition_checks_preserve_literal_case_and_accept_identifier_quotes(self):
        variants = (
            ("quoted", _RUNS_V3.replace("CREATE TABLE runs", "cReAtE TaBlE [runs]")
                .replace("cancel_requested", '"cancel_requested"'), True),
            ("old-check", _RUNS_V3.replace(", 'cancelled'", ""), False),
            ("wrong-literal", _RUNS_V3.replace("'cancelled'", "'CANCELLED'"), False),
        )
        for name, runs_sql, valid in variants:
            with self.subTest(name=name):
                path = self.root / f"definition-{name}.sqlite"
                with closing(sqlite3.connect(path)) as connection:
                    for position, statement in enumerate(_SCHEMA):
                        connection.execute(runs_sql if position == 0 else statement)
                    connection.execute(_ADD_RETRY_DEADLINE)
                    connection.execute("PRAGMA user_version = 3")
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    if valid:
                        reader.validate_schema()
                    else:
                        with self.assertRaisesRegex(JournalError, "cancellation constraints"):
                            reader.validate_schema()
                if not valid:
                    with self.assertRaises(JournalError):
                        Journal(path)
                self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
