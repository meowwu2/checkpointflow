"""Persistence and transactional guarantees of the execution journal."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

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
            {"id": "run-1", "digest": "sha256:test", "workflow_json": '{"tasks":[]}', "status": "running"},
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
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 1)
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        with Journal(self.path) as another:
            self.assertEqual(another._db().execute("PRAGMA foreign_keys").fetchone()[0], 1)
        with self.assertRaisesRegex(JournalError, "closed"):
            another.get_run("run-1")
        future_path = self.path.with_name("future.sqlite3")
        with closing(sqlite3.connect(future_path)) as connection:
            connection.execute("PRAGMA user_version = 2")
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
        for version in (0, 2):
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


if __name__ == "__main__":
    unittest.main()
