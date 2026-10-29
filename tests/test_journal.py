"""Persistence and transactional guarantees of the execution journal."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.journal import Journal, JournalError


class JournalTest(unittest.TestCase):
    def setUp(self):
        temp_root = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        temp_root.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=temp_root)
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "journal.sqlite3"
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.initialize_run("run-1", "sha256:test", '{"tasks":[]}', ("first", "second"))

    def test_initialization_and_duplicate_are_atomic(self):
        self.assertEqual(
            self.journal.get_run("run-1"),
            {"id": "run-1", "digest": "sha256:test", "workflow_json": '{"tasks":[]}', "status": "running", "cancel_requested": False},
        )
        self.assertEqual(list(self.journal.task_states("run-1")), ["first", "second"])
        self.assertEqual(self.journal.task_states("run-1")["first"],
                         {"status": "pending", "attempts": 0, "result": None, "error": None})
        with self.assertRaisesRegex(JournalError, "already exists"):
            self.journal.initialize_run("run-1", "changed", "{}", ("other",))
        self.assertEqual(len(self.journal.events("run-1")), 1)
        self.assertEqual(list(self.journal.task_states("run-1")), ["first", "second"])
        for task_ids in (("same", "same"), ("",)):
            with self.subTest(task_ids=task_ids), self.assertRaises(JournalError):
                self.journal.initialize_run("invalid", "digest", "{}", task_ids)
        with self.assertRaises(JournalError):
            self.journal.get_run("invalid")

    def test_legal_transitions_retry_and_json_results(self):
        with self.assertRaises(JournalError):
            self.journal.succeed_task("run-1", "first", {})
        with self.assertRaises(JournalError):
            self.journal.fail_task("run-1", "first", "not started")
        self.assertEqual(self.journal.start_task("run-1", "first"), 1)
        with self.assertRaises(JournalError):
            self.journal.start_task("run-1", "first")
        self.journal.fail_task("run-1", "first", "exit code 1")
        self.journal.finish_run("run-1", "failed")
        self.assertEqual(self.journal.task_states("run-1")["first"]["error"], "exit code 1")
        self.assertEqual(self.journal.start_task("run-1", "first"), 2)
        self.assertIsNone(self.journal.task_states("run-1")["first"]["error"])
        result = {"text": "已完成", "items": [True, None, 12.5]}
        self.journal.succeed_task("run-1", "first", result)
        self.assertEqual(self.journal.task_states("run-1")["first"]["result"], result)
        with self.assertRaises(JournalError):
            self.journal.start_task("run-1", "first")
        with self.assertRaises(JournalError):
            self.journal.fail_task("run-1", "first", "too late")
        self.assertEqual(self.journal.events("run-1")[-1]["payload"], {"result": result})

    def test_non_json_result_keeps_running_state_and_event_log(self):
        self.journal.start_task("run-1", "first")
        before = self.journal.events("run-1")
        circular = []
        circular.append(circular)
        for result in (object(), {"bad": {1, 2}}, float("nan"), circular):
            with self.subTest(result_type=type(result)), self.assertRaises(JournalError):
                self.journal.succeed_task("run-1", "first", result)
            self.assertEqual(self.journal.task_states("run-1")["first"]["status"], "running")
            self.assertEqual(self.journal.events("run-1"), before)

    def test_event_insert_failure_rolls_back_state_update(self):
        self.journal.start_task("run-1", "first")
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute("""CREATE TRIGGER reject_success BEFORE INSERT ON events
                WHEN NEW.kind = 'task_succeeded'
                BEGIN SELECT RAISE(ABORT, 'event insertion rejected'); END""")
        before = self.journal.events("run-1")
        with self.assertRaisesRegex(JournalError, "event insertion rejected"):
            self.journal.succeed_task("run-1", "first", {"ok": True})
        self.assertEqual(self.journal.task_states("run-1")["first"],
                         {"status": "running", "attempts": 1, "result": None, "error": None})
        self.assertEqual(self.journal.events("run-1"), before)

    def test_initialization_event_failure_rolls_back_run_and_tasks(self):
        with closing(sqlite3.connect(self.path)) as connection:
            connection.execute("""CREATE TRIGGER reject_creation BEFORE INSERT ON events
                WHEN NEW.kind = 'run_created'
                BEGIN SELECT RAISE(ABORT, 'creation rejected'); END""")
        with self.assertRaisesRegex(JournalError, "creation rejected"):
            self.journal.initialize_run("run-2", "digest", "{}", ("one",))
        with self.assertRaises(JournalError):
            self.journal.get_run("run-2")
        with closing(sqlite3.connect(self.path)) as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM tasks WHERE run_id = 'run-2'").fetchone()[0], 0)

    def test_reopen_recovers_only_interrupted_tasks(self):
        self.journal.start_task("run-1", "first")
        self.journal.succeed_task("run-1", "first", {"saved": 7})
        self.journal.start_task("run-1", "second")
        self.journal.close()
        with Journal(self.path) as reopened:
            self.assertEqual(reopened.recover_interrupted("run-1"), 1)
            states = reopened.task_states("run-1")
            self.assertEqual(states["first"]["result"], {"saved": 7})
            self.assertEqual(states["first"]["status"], "succeeded")
            self.assertEqual(states["second"]["status"], "pending")
            self.assertEqual(states["second"]["attempts"], 1)
            self.assertEqual(reopened.events("run-1")[-1]["kind"], "task_interrupted")
            self.assertEqual(reopened.recover_interrupted("run-1"), 0)
            self.assertEqual(reopened.start_task("run-1", "second"), 2)
            reopened.succeed_task("run-1", "second", None)
            reopened.finish_run("run-1", "succeeded")
            before = reopened.events("run-1")
            self.assertEqual(reopened.recover_interrupted("run-1"), 0)
            self.assertEqual(reopened.get_run("run-1")["status"], "succeeded")
            self.assertEqual(reopened.events("run-1"), before)

    def test_finish_enforces_integrity_and_completed_run_is_immutable(self):
        with self.assertRaises(JournalError):
            self.journal.finish_run("run-1", "succeeded")
        with self.assertRaises(JournalError):
            self.journal.finish_run("run-1", "pending")
        self.journal.start_task("run-1", "first")
        with self.assertRaises(JournalError):
            self.journal.finish_run("run-1", "failed")
        for task_id in ("first", "second"):
            if task_id == "second":
                self.journal.start_task("run-1", task_id)
            self.journal.succeed_task("run-1", task_id, None)
        self.journal.finish_run("run-1", "succeeded")
        before = self.journal.events("run-1")
        self.journal.finish_run("run-1", "succeeded")
        self.assertEqual(self.journal.events("run-1"), before)
        with self.assertRaises(JournalError):
            self.journal.finish_run("run-1", "failed")
        with self.assertRaises(JournalError):
            self.journal.start_task("run-1", "first")
        self.assertEqual(self.journal.get_run("run-1")["status"], "succeeded")

    def test_missing_runs_and_tasks_raise_public_errors(self):
        operations = (
            lambda: self.journal.get_run("missing"),
            lambda: self.journal.task_states("missing"),
            lambda: self.journal.events("missing"),
            lambda: self.journal.start_task("missing", "first"),
            lambda: self.journal.succeed_task("missing", "first", {}),
            lambda: self.journal.fail_task("missing", "first", "error"),
            lambda: self.journal.finish_run("missing", "failed"),
            lambda: self.journal.recover_interrupted("missing"),
            lambda: self.journal.start_task("run-1", "missing"),
        )
        for operation in operations:
            with self.subTest(operation=operation), self.assertRaises(JournalError):
                operation()

    def test_concurrent_connections_only_start_task_once(self):
        def start_task():
            try:
                with Journal(self.path) as journal:
                    return journal.start_task("run-1", "first")
            except JournalError:
                return "rejected"

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(lambda _: start_task(), range(2)))
        self.assertCountEqual(results, [1, "rejected"])
        self.assertEqual(self.journal.task_states("run-1")["first"]["attempts"], 1)
        self.assertEqual([event["kind"] for event in self.journal.events("run-1")],
                         ["run_created", "task_started"])

    def test_schema_version_wal_foreign_keys_and_closed_context(self):
        with closing(sqlite3.connect(self.path)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        with Journal(self.path) as another:
            self.assertEqual(another._db().execute("PRAGMA foreign_keys").fetchone()[0], 1)
        with self.assertRaisesRegex(JournalError, "closed"):
            another.get_run("run-1")
        future_path = self.path.with_name("future.sqlite3")
        with closing(sqlite3.connect(future_path)) as connection:
            connection.execute("PRAGMA user_version = 4")
        with self.assertRaisesRegex(JournalError, "newer"):
            Journal(future_path)

    def test_invalid_workflow_json_does_not_create_a_run(self):
        for workflow_json in ("{", '{"value":NaN}'):
            with self.subTest(workflow_json=workflow_json), self.assertRaises(JournalError):
                self.journal.initialize_run("invalid", "digest", workflow_json, ("one",))
        with self.assertRaises(JournalError):
            self.journal.get_run("invalid")

    def test_read_only_queries_preserve_main_database_and_business_state(self):
        self.journal.start_task("run-1", "first")
        self.journal.succeed_task("run-1", "first", {"saved": "已完成"})
        self.journal.start_task("run-1", "second")
        self.journal.fail_task("run-1", "second", "retry later")
        self.journal.finish_run("run-1", "failed")
        expected_run = self.journal.get_run("run-1")
        expected_states = self.journal.task_states("run-1")
        expected_events = self.journal.events("run-1")
        self.journal.close()
        database_bytes = self.path.read_bytes()
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.get_run("run-1"), expected_run)
            self.assertEqual(reader.task_states("run-1"), expected_states)
            self.assertEqual(reader.events("run-1"), expected_events)
            self.assertEqual(reader.read_run_snapshot("run-1"), (expected_run, expected_states))
            with self.assertRaisesRegex(JournalError, "Unknown run"):
                reader.read_run_snapshot("missing")
            # A rejected read must end its transaction so the connection remains usable.
            self.assertEqual(reader.read_run_snapshot("run-1"), (expected_run, expected_states))
        self.assertEqual(self.path.read_bytes(), database_bytes)
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.events("run-1"), expected_events)
            self.assertEqual(reader.task_states("run-1"), expected_states)

    def test_read_only_missing_database_does_not_create_parents_or_files(self):
        missing = self.path.parent / "absent" / "nested" / "journal.sqlite"
        with self.assertRaises(JournalError):
            Journal(missing, read_only=True)
        self.assertFalse(missing.parent.parent.exists())
        missing = self.path.with_name("absent.sqlite")
        before = set(self.path.parent.iterdir())
        with self.assertRaises(JournalError):
            Journal(missing, read_only=True)
        self.assertEqual(set(self.path.parent.iterdir()), before)

    def test_read_only_rejects_mutations_including_completed_run_noops(self):
        for task_id in ("first", "second"):
            self.journal.start_task("run-1", task_id)
            self.journal.succeed_task("run-1", task_id, None)
        self.journal.finish_run("run-1", "succeeded")
        expected_states = self.journal.task_states("run-1")
        expected_events = self.journal.events("run-1")
        with Journal(self.path, read_only=True) as reader:
            mutations = (
                lambda: reader.initialize_run("new", "digest", "{}", ("one",)),
                lambda: reader.start_task("run-1", "first"),
                lambda: reader.succeed_task("run-1", "first", {}),
                lambda: reader.fail_task("run-1", "first", "failure"),
                lambda: reader.finish_run("run-1", "succeeded"),
                lambda: reader.recover_interrupted("run-1"),
            )
            for mutation in mutations:
                with self.subTest(mutation=mutation), self.assertRaisesRegex(JournalError, "read-only"):
                    mutation()
            self.assertEqual(reader._db().execute("PRAGMA query_only").fetchone()[0], 1)
            reader._db().execute("PRAGMA query_only = OFF")
            # URI mode=ro still protects the connection if the connection-local flag changes.
            with self.assertRaises(sqlite3.OperationalError):
                reader._db().execute("UPDATE runs SET status = 'failed' WHERE id = 'run-1'")
        self.assertEqual(self.journal.task_states("run-1"), expected_states)
        self.assertEqual(self.journal.events("run-1"), expected_events)

    def test_read_only_escapes_uri_filename_characters(self):
        names = ["检查 # percent% journal.sqlite"]
        if os.name != "nt":
            names.append("检查?query # percent% journal.sqlite")
        for name in names:
            with self.subTest(name=name):
                path = self.path.with_name(name)
                with Journal(path) as writer:
                    writer.initialize_run("escaped", "digest", "{}", ("one",))
                with Journal(path, read_only=True) as reader:
                    self.assertEqual(reader.get_run("escaped")["id"], "escaped")
                    self.assertEqual(reader.task_states("escaped")["one"]["status"], "pending")

    def test_read_only_observes_committed_wal_while_writer_is_open(self):
        self.journal._db().execute("PRAGMA wal_autocheckpoint = 0")
        self.journal._db().execute("PRAGMA wal_checkpoint(TRUNCATE)")
        checkpointed_bytes = self.path.read_bytes()
        self.journal.start_task("run-1", "first")
        self.journal.succeed_task("run-1", "first", {"from": "wal"})
        self.assertGreater(Path(str(self.path) + "-wal").stat().st_size, 0)
        self.assertEqual(self.path.read_bytes(), checkpointed_bytes)
        with Journal(self.path, read_only=True) as reader:
            run, states = reader.read_run_snapshot("run-1")
            self.assertEqual(run["status"], "running")
            self.assertEqual(states["first"]["status"], "succeeded")
            self.assertEqual(states["first"]["result"], {"from": "wal"})
            self.assertEqual(reader.events("run-1")[-1]["kind"], "task_succeeded")
        self.assertEqual(self.path.read_bytes(), checkpointed_bytes)

    def test_read_snapshot_stays_consistent_across_a_writer_commit(self):
        self.journal.initialize_run("race", "digest", "{}", ("one",))
        self.journal.start_task("race", "one")
        interleaved = []
        with Journal(self.path, read_only=True) as reader:
            def commit_between_reads(statement):
                if "SELECT * FROM tasks" in statement and not interleaved:
                    interleaved.append(True)
                    self.journal.succeed_task("race", "one", {"finished": True})
                    self.journal.finish_run("race", "succeeded")

            reader._db().set_trace_callback(commit_between_reads)
            run, states = reader.read_run_snapshot("race")
            reader._db().set_trace_callback(None)
            self.assertEqual(interleaved, [True])
            self.assertEqual(run["status"], "running")
            self.assertEqual(states["one"]["status"], "running")
            self.assertIsNone(states["one"]["result"])
            later_run, later_states = reader.read_run_snapshot("race")
            self.assertEqual(later_run["status"], "succeeded")
            self.assertEqual(later_states["one"]["status"], "succeeded")

    def test_read_only_rejects_uninitialized_and_newer_versions_without_upgrade(self):
        for version in (0, 4):
            with self.subTest(version=version):
                path = self.path.with_name(f"version-{version}.sqlite")
                with closing(sqlite3.connect(path)) as connection:
                    connection.execute(f"PRAGMA user_version = {version}")
                before = path.read_bytes()
                with self.assertRaisesRegex(JournalError, f"schema version {version}"):
                    Journal(path, read_only=True)
                self.assertEqual(path.read_bytes(), before)
                with closing(sqlite3.connect(path)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], version)
                    self.assertEqual(connection.execute("SELECT name FROM sqlite_master").fetchall(), [])

    def test_read_only_backup_copies_entire_committed_wal_without_source_changes(self):
        self.journal._db().execute("PRAGMA wal_autocheckpoint = 0")
        self.journal._db().execute("PRAGMA wal_checkpoint(TRUNCATE)")
        checkpointed_bytes = self.path.read_bytes()
        self.journal.initialize_run("other", "other-digest", "{}", ("pending",))
        self.journal.start_task("run-1", "first")
        self.journal.succeed_task("run-1", "first", {"data": "已完成"})
        self.journal.start_task("run-1", "second")
        self.journal.fail_task("run-1", "second", "retry later")
        self.journal.finish_run("run-1", "failed")
        expected = {
            run_id: (self.journal.read_run_snapshot(run_id), self.journal.events(run_id))
            for run_id in ("run-1", "other")
        }
        schema_query = "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
        expected_schema = [tuple(row) for row in self.journal._db().execute(schema_query)]
        self.assertGreater(Path(str(self.path) + "-wal").stat().st_size, 0)
        self.assertEqual(self.path.read_bytes(), checkpointed_bytes)
        destination = self.path.with_name("staging.sqlite")
        destination.touch()
        with Journal(self.path, read_only=True) as reader:
            self.assertIsNone(reader.backup_to(destination))
        self.assertEqual(self.path.read_bytes(), checkpointed_bytes)
        self.assertEqual(self.journal._db().execute("PRAGMA journal_mode").fetchone()[0], "wal")
        self.assertFalse(Path(str(destination) + "-wal").exists())
        with Journal(destination, read_only=True) as restored:
            self.assertEqual(restored._db().execute("PRAGMA journal_mode").fetchone()[0], "delete")
            self.assertEqual([tuple(row) for row in restored._db().execute(schema_query)], expected_schema)
            self.assertEqual(restored._db().execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertEqual(restored._db().execute("PRAGMA integrity_check").fetchone()[0], "ok")
            for run_id, (snapshot, events) in expected.items():
                self.assertEqual(restored.read_run_snapshot(run_id), snapshot)
                self.assertEqual(restored.events(run_id), events)
                self.assertEqual(self.journal.read_run_snapshot(run_id), snapshot)
                self.assertEqual(self.journal.events(run_id), events)
        self.journal.start_task("run-1", "second")
        self.journal.succeed_task("run-1", "second", {"later": True})
        self.journal.finish_run("run-1", "succeeded")
        with Journal(destination, read_only=True) as restored:
            self.assertEqual(restored.read_run_snapshot("run-1"), expected["run-1"][0])
            self.assertEqual(restored.events("run-1"), expected["run-1"][1])

    def test_writable_backup_accepts_a_new_destination_and_does_not_create_parents(self):
        destination = self.path.with_name("new.sqlite")
        self.journal.backup_to(destination)
        with Journal(destination, read_only=True) as restored:
            self.assertEqual(restored.read_run_snapshot("run-1"), self.journal.read_run_snapshot("run-1"))
        missing = self.path.parent / "missing" / "nested" / "backup.sqlite"
        with self.assertRaisesRegex(JournalError, "parent directory"):
            self.journal.backup_to(missing)
        self.assertFalse(missing.parent.parent.exists())

    def test_backup_rejects_source_nonempty_files_and_directories_without_clobbering(self):
        for destination in (self.path, self.path.parent / "." / self.path.name):
            with self.subTest(destination=destination), self.assertRaisesRegex(JournalError, "source journal"):
                self.journal.backup_to(destination)
        protected = self.path.with_name("protected.sqlite")
        protected.write_bytes(b"existing private data")
        with self.assertRaisesRegex(JournalError, "must be empty"):
            self.journal.backup_to(protected)
        self.assertEqual(protected.read_bytes(), b"existing private data")
        directory = self.path.parent / "directory"
        directory.mkdir()
        with self.assertRaisesRegex(JournalError, "regular file"):
            self.journal.backup_to(directory)
        self.assertEqual(list(directory.iterdir()), [])

    def test_backup_rejects_source_hardlink(self):
        alias = self.path.with_name("hardlink.sqlite")
        self.journal.close()
        try:
            alias.hardlink_to(self.path)
        except OSError as error:
            self.skipTest(f"hard links unavailable: {error}")
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "source journal"):
                reader.backup_to(alias)
        self.assertTrue(alias.samefile(self.path))

    def test_backup_rejects_source_symlink_and_other_destination_symlinks(self):
        alias = self.path.with_name("symlink.sqlite")
        try:
            alias.symlink_to(self.path)
        except OSError as error:
            self.skipTest(f"symbolic links unavailable: {error}")
        with self.assertRaisesRegex(JournalError, "source journal"):
            self.journal.backup_to(alias)
        empty = self.path.with_name("empty.sqlite")
        empty.touch()
        other_alias = self.path.with_name("empty-symlink.sqlite")
        other_alias.symlink_to(empty)
        with self.assertRaisesRegex(JournalError, "regular file"):
            self.journal.backup_to(other_alias)
        self.assertEqual(empty.read_bytes(), b"")

    @unittest.skipUnless(hasattr(os, "mkfifo"), "FIFO files require POSIX")
    def test_backup_rejects_nonregular_destination_without_opening_it(self):
        fifo = self.path.with_name("pipe")
        os.mkfifo(fifo)
        with self.assertRaisesRegex(JournalError, "regular file"):
            self.journal.backup_to(fifo)

    def test_backup_rejects_an_active_source_transaction_before_creating_destination(self):
        for begin in ("BEGIN", "BEGIN IMMEDIATE"):
            with self.subTest(begin=begin):
                destination = self.path.with_name("transaction.sqlite")
                self.journal._db().execute(begin)
                try:
                    with self.assertRaisesRegex(JournalError, "active source transaction"):
                        self.journal.backup_to(destination)
                    self.assertFalse(destination.exists())
                finally:
                    self.journal._db().rollback()

    def test_backup_failure_wraps_errors_and_closes_the_target(self):
        source = self.journal._db()
        for error in (sqlite3.OperationalError("injected SQLite failure"), OSError("injected I/O failure")):
            with self.subTest(error=error):
                targets = []

                class FailingBackupSource:
                    in_transaction = False

                    def execute(self, statement):
                        return source.execute(statement)

                    def backup(self, target):
                        targets.append(target)
                        raise error

                destination = self.path.with_name("failure.sqlite")
                with patch.object(self.journal, "_db", return_value=FailingBackupSource()):
                    with self.assertRaisesRegex(JournalError, "Cannot back up journal"):
                        self.journal.backup_to(destination)
                self.assertEqual(len(targets), 1)
                with self.assertRaises(sqlite3.ProgrammingError):
                    targets[0].execute("SELECT 1")
                # Windows also proves that no open target handle prevents cleanup.
                destination.unlink()

    def test_list_runs_returns_stable_metadata_without_mutating_state(self):
        self.journal.initialize_run("z-run", "z-digest", "{}", ("last",))
        self.journal.initialize_run("a-run", "a-digest", "{}", ("first",))
        self.journal.start_task("run-1", "first")
        self.journal.fail_task("run-1", "first", "failed")
        self.journal.finish_run("run-1", "failed")
        expected = [self.journal.get_run(run_id) for run_id in ("a-run", "run-1", "z-run")]
        expected_events = self.journal.events("run-1")
        self.assertEqual(self.journal.list_runs(), expected)
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.list_runs(), expected)
        self.assertEqual(self.journal.events("run-1"), expected_events)
        empty = self.path.with_name("empty-journal.sqlite")
        with Journal(empty) as journal:
            self.assertEqual(journal.list_runs(), [])

    def test_schema_validation_accepts_real_v1_and_extra_objects_without_source_changes(self):
        self.journal._db().execute("CREATE TABLE unrelated (note TEXT)")
        self.journal._db().execute("CREATE INDEX extra_run_status ON runs(status)")
        expected_events = self.journal.events("run-1")
        expected_snapshot = self.journal.read_run_snapshot("run-1")
        self.assertIsNone(self.journal.validate_schema())
        self.journal.close()
        before = self.path.read_bytes()
        with Journal(self.path, read_only=True) as reader:
            self.assertIsNone(reader.validate_schema())
            self.assertEqual(reader.events("run-1"), expected_events)
            self.assertEqual(reader.read_run_snapshot("run-1"), expected_snapshot)
        self.assertEqual(self.path.read_bytes(), before)

    def test_schema_validation_rejects_partial_empty_runs_and_missing_column_rows(self):
        schemas = (
            ("empty-runs", """CREATE TABLE runs (
                id TEXT PRIMARY KEY, workflow_digest TEXT NOT NULL,
                workflow_json TEXT NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed')))
            """, None),
            ("missing-digest", """CREATE TABLE runs (
                id TEXT PRIMARY KEY, workflow_json TEXT NOT NULL, status TEXT NOT NULL)
            """, "INSERT INTO runs VALUES ('broken', '{}', 'running')"),
        )
        for name, schema, row in schemas:
            with self.subTest(schema=name):
                path = self.path.with_name(f"{name}.sqlite")
                with closing(sqlite3.connect(path)) as connection:
                    connection.execute(schema)
                    if row:
                        connection.execute(row)
                    connection.execute("PRAGMA user_version = 1")
                    connection.commit()
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    with self.assertRaisesRegex(JournalError, "schema mismatch"):
                        reader.validate_schema()
                self.assertEqual(path.read_bytes(), before)

    def test_schema_validation_requires_keys_constraints_and_event_index(self):
        tasks_sql = self.journal._db().execute(
            "SELECT sql FROM sqlite_master WHERE name = 'tasks'"
        ).fetchone()[0]
        changes = {
            "foreign-key": tasks_sql.replace(" REFERENCES runs(id)", ""),
            "primary-key": tasks_sql.replace("PRIMARY KEY (run_id, task_id)", "CHECK (attempts >= 0)"),
            "unique-position": tasks_sql.replace("UNIQUE (run_id, position)", "CHECK (position >= 0)"),
        }
        for name, changed_sql in changes.items():
            with self.subTest(constraint=name):
                self.assertNotEqual(tasks_sql, changed_sql)
                path = self.path.with_name(f"missing-{name}.sqlite")
                self.journal.backup_to(path)
                with closing(sqlite3.connect(path)) as connection:
                    connection.execute("DROP TABLE tasks")
                    connection.execute(changed_sql)
                with Journal(path, read_only=True) as reader:
                    with self.assertRaisesRegex(JournalError, "schema mismatch"):
                        reader.validate_schema()
        path = self.path.with_name("missing-index.sqlite")
        self.journal.backup_to(path)
        with closing(sqlite3.connect(path)) as connection:
            connection.execute("DROP INDEX events_run_seq")
        with Journal(path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "required index 'events_run_seq'"):
                reader.validate_schema()

    def test_backup_normalizes_path_resolution_runtime_errors(self):
        destination = self.path.with_name("loop.sqlite")
        with patch("checkpointflow.journal.Path.resolve", side_effect=RuntimeError("Symlink loop")):
            with self.assertRaisesRegex(JournalError, "Symlink loop"):
                self.journal.backup_to(destination)
        self.assertFalse(destination.exists())


if __name__ == "__main__":
    unittest.main()
