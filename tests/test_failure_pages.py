"""Current failed checkpoints have bounded evidence and coherent page snapshots."""

from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.catalog import list_failures
from checkpointflow.journal import Journal, JournalError, _SCHEMA, _RUNS_V3, _ADD_RETRY_DEADLINE
from checkpointflow.model import WorkflowError


class FailurePageTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)

    def add(self, run_id="run", tasks=("task",), error="first failure"):
        self.writer.initialize_run(run_id, "digest", "{}", tasks)
        for task_id in tasks:
            self.writer.start_task(run_id, task_id)
            self.writer.fail_task(run_id, task_id, error)

    def read(self, **options):
        return list_failures(self.path, **options)

    def test_binary_pair_order_and_exclusive_nonexistent_cursor(self):
        self.add("a", ("z", "A", "a", "汉"))
        self.add("Z", ("same", "é"))
        expected = sorted((run, task) for run, tasks in (("a", ("z", "A", "a", "汉")),
                                                       ("Z", ("same", "é"))) for task in tasks)
        received, cursor = [], None
        while True:
            page = self.read(limit=2, after=cursor)
            received.extend((row["run_id"], row["task_id"]) for row in page["failures"])
            if not page["page"]["has_more"]:
                self.assertIsNone(page["page"]["next_after"])
                break
            cursor = tuple(page["page"]["next_after"][key] for key in ("run_id", "task_id"))
        self.assertEqual(received, expected)
        arbitrary = self.read(after=("a", "b-missing"))
        self.assertEqual([(r["run_id"], r["task_id"]) for r in arbitrary["failures"]],
                         [pair for pair in expected if pair > ("a", "b-missing")])
        self.assertEqual(self.read(after=("龙", "absent"))["failures"], [])

    def test_current_failures_across_run_states_keep_cancellation_separate(self):
        for run_id in ("active", "cancelled", "failed"):
            self.add(run_id)
        self.writer.finish_run("failed", "failed")
        self.writer.request_cancel("cancelled")
        self.writer._db().execute("UPDATE runs SET cancel_requested=1 WHERE id='active'")
        for status, identity in (("running", "active"), ("cancelled", "cancelled"), ("failed", "failed")):
            with self.subTest(status=status):
                row = self.read(run_status=status)["failures"][0]
                self.assertEqual((row["run_id"], row["run_status"]), (identity, status))
                self.assertEqual(row["cancel_requested"], status == "running")
                self.assertEqual(row["attempts"], 1)
        self.assertEqual(self.read(run_status="succeeded")["failures"], [])

    def test_error_prefix_is_bounded_in_sql_and_null_or_nul_are_truthful(self):
        self.add(error="😀汉é" * 10000)
        row = self.read(error_limit=2)["failures"][0]
        self.assertEqual(row["error"], "😀汉")
        self.assertTrue(row["error_truncated"])
        for error, prefix, cut in (("ab", "ab", False), ("abc", "abc", False),
                                   ("ab\x00tail", "ab", True), ("\x00tail", "", True),
                                   (None, None, False)):
            with self.subTest(error=error):
                self.writer._db().execute("UPDATE tasks SET error=?", (error,))
                row = self.read(error_limit=3)["failures"][0]
                self.assertEqual((row["error"], row["error_truncated"]), (prefix, cut))
        self.writer._db().execute("UPDATE tasks SET error=?", (b"blob must not be rendered",))
        with self.assertRaisesRegex(JournalError, "text or null"):
            self.read()

    def test_later_pages_observe_new_failed_tasks_and_recovery_not_history(self):
        self.add("r", ("b", "d"))
        first = self.read(limit=1)
        self.assertEqual(first["page"]["next_after"], {"run_id": "r", "task_id": "b"})
        self.writer.start_task("r", "d")
        self.writer.succeed_task("r", "d", {"recovered": True})
        self.add("a-late")
        self.add("z-late")
        later = self.read(after=("r", "b"))
        self.assertEqual([row["run_id"] for row in later["failures"]], ["z-late"])
        self.assertEqual(sum(e["kind"] == "task_failed" for e in self.writer.events("r")), 2)
        self.assertEqual([r["task_id"] for r in self.read(run_status="running")["failures"] if r["run_id"] == "r"], ["b"])

    def test_no_definitions_results_or_events_are_dependencies(self):
        self.add()
        self.writer._db().execute("UPDATE runs SET workflow_json='{' ")
        self.writer._db().execute("UPDATE tasks SET result_json='{' ")
        self.writer._db().execute("UPDATE events SET payload_json='{' ")
        forbidden = []
        with Journal(self.path, read_only=True) as reader:
            def authorize(action, table, column, *unused):
                if action == sqlite3.SQLITE_READ and (table == "events" or (table, column) in {
                    ("runs", "workflow_json"), ("tasks", "result_json"),
                }):
                    forbidden.append((table, column))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            reader._db().set_authorizer(authorize)
            try:
                page = reader.read_failure_page(error_limit=4)
            finally:
                reader._db().set_authorizer(None)
        self.assertEqual(forbidden, [])
        self.assertEqual(page["failures"][0]["error"], "firs")
        self.assertTrue(page["failures"][0]["error_truncated"])

    def test_wal_snapshot_keeps_error_counter_and_lookahead_coherent(self):
        self.add("run", ("task",))
        expected = self.read(limit=1)
        commits, errors = [], []
        with Journal(self.path, read_only=True) as reader:
            def advance(statement):
                if statement.startswith("SELECT t.run_id,") and not commits:
                    try:
                        self.writer.start_task("run", "task")
                        self.writer.fail_task("run", "task", "later failure")
                        self.add("z-new")
                        commits.append(True)
                    except BaseException as exc:
                        errors.append(exc)
            reader._db().set_trace_callback(advance)
            captured = reader.read_failure_page(limit=1)
            reader._db().set_trace_callback(None)
            self.assertEqual(errors, [])
            self.assertEqual(commits, [True])
            self.assertEqual(captured, expected)
            current = reader.read_failure_page(limit=1)
        self.assertTrue(current["page"]["has_more"])
        self.assertEqual((current["failures"][0]["attempts"], current["failures"][0]["error"]), (2, "later failure"))

    def test_caller_transactions_and_owned_interruption_or_data_error(self):
        self.add()
        for read_only in (False, True):
            reader = Journal(self.path, read_only=True) if read_only else self.writer
            try:
                db = reader._db()
                db.execute("BEGIN" if read_only else "BEGIN IMMEDIATE")
                db.execute("SELECT attempts FROM tasks").fetchone()
                with self.assertRaisesRegex(JournalError, "active transaction"):
                    reader.read_failure_page()
                self.assertTrue(db.in_transaction)
            finally:
                reader._db().rollback()
                if read_only:
                    reader.close()
        with Journal(self.path, read_only=True) as reader:
            with patch.object(reader, "_cancel_requested", side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    reader.read_failure_page()
            self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("UPDATE tasks SET attempts=1.5")
            with self.assertRaisesRegex(JournalError, "attempt"):
                reader.read_failure_page()
            self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("UPDATE tasks SET attempts=1")
            self.assertEqual(len(reader.read_failure_page()["failures"]), 1)

    def test_real_legacy_and_utf16_databases_preserve_bytes_and_version(self):
        for version in (1, 2, 3):
            path = self.path.with_name(f"legacy-{version}.sqlite")
            with closing(sqlite3.connect(path)) as db:
                if version == 3:
                    db.execute("PRAGMA encoding='UTF-16le'")
                for index, statement in enumerate(_SCHEMA):
                    db.execute(_RUNS_V3 if version == 3 and index == 0 else statement)
                if version >= 2:
                    db.execute(_ADD_RETRY_DEADLINE)
                db.execute("INSERT INTO runs (id,workflow_digest,workflow_json,status) VALUES ('old','digest','{','failed')")
                db.execute("INSERT INTO tasks (run_id,task_id,position,status,attempts,error) VALUES ('old','work',0,'failed',1,?)", ("汉😀tail",))
                db.execute(f"PRAGMA user_version={version}")
                db.commit()
            before = path.read_bytes()
            row = list_failures(path, error_limit=2)["failures"][0]
            self.assertEqual((row["error"], row["error_truncated"], row["cancel_requested"]), ("汉😀", True, False))
            self.assertEqual(list_failures(path, run_status="cancelled")["failures"], [])
            self.assertEqual(path.read_bytes(), before)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], version)

    def test_empty_and_only_returned_page_validation(self):
        self.assertEqual(self.read()["failures"], [])
        self.add("a")
        self.add("z")
        self.writer._db().execute("UPDATE tasks SET error=? WHERE run_id='z'", (b"bad",))
        page = self.read(limit=1)
        self.assertEqual(page["page"]["next_after"], {"run_id": "a", "task_id": "task"})
        with self.assertRaises(JournalError):
            self.read(after=("a", "task"))

    def test_strict_options_and_absent_database_do_not_create_work(self):
        absent = self.path.parent / "absent" / "missing.sqlite"
        with self.assertRaises(WorkflowError):
            list_failures(absent)
        self.assertFalse(absent.parent.exists())
        with Journal(self.path, read_only=True) as reader:
            for options in ({"limit": True}, {"limit": 0}, {"limit": 1001},
                            {"error_limit": False}, {"error_limit": 0}, {"error_limit": 4097},
                            {"after": ["r", "t"]}, {"after": ("r",)}, {"after": ("r", "")},
                            {"after": ("r", "\ud800")}, {"run_status": True}, {"run_status": "FAILED"}):
                with self.subTest(options=repr(options)), self.assertRaises(JournalError):
                    reader.read_failure_page(**options)
                self.assertFalse(reader._db().in_transaction)
