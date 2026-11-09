"""Read-only run discovery has bounded output and independently current pages."""

from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.journal import (
    Journal, JournalError, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA,
)


class RunPageJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)

    def add(self, run_id, status="running", *, digest="stored-digest"):
        self.writer.initialize_run(run_id, digest, "{}", ())
        if status == "cancelled":
            self.writer.request_cancel(run_id)
        elif status != "running":
            self.writer.finish_run(run_id, status)

    def read(self, **kwargs):
        with Journal(self.path, read_only=True) as reader:
            return reader.read_run_page(**kwargs)

    def test_binary_identity_order_and_exclusive_arbitrary_boundary(self):
        identities = ("zeta", "alpha", "Zeta", "A", "é", "中", "a-1", "a.2", "a_3")
        for identity in identities:
            self.add(identity)
        expected = sorted(identities)
        received, after = [], None
        while True:
            report = self.read(limit=2, after=after)
            received.extend(row["run_id"] for row in report["runs"])
            self.assertEqual(report["page"]["after"], after)
            if not report["page"]["has_more"]:
                self.assertIsNone(report["page"]["next_after"])
                break
            after = report["page"]["next_after"]
        self.assertEqual(received, expected)
        self.assertEqual([row["run_id"] for row in self.read(after="b-not-a-run")["runs"]],
                         [identity for identity in expected if identity > "b-not-a-run"])
        self.assertEqual(self.read(after="龙")["runs"], [])

    def test_exact_status_filter_and_cancellation_intent_are_stored_metadata(self):
        for identity, status in (("a", "running"), ("b", "failed"), ("c", "succeeded"),
                                 ("d", "cancelled"), ("e", "failed")):
            self.add(identity, status)
        self.writer._db().execute("UPDATE runs SET cancel_requested=1 WHERE id='a'")
        self.assertEqual(self.read(limit=1, status="failed"), {
            "runs": [{"run_id": "b", "digest": "stored-digest", "status": "failed",
                      "cancel_requested": False}],
            "page": {"limit": 1, "after": None, "status": "failed", "next_after": "b", "has_more": True},
        })
        self.assertEqual([row["run_id"] for row in self.read(status="failed", after="c")["runs"]], ["e"])
        for status, identity in (("running", "a"), ("succeeded", "c"), ("cancelled", "d")):
            with self.subTest(status=status):
                row = self.read(status=status)["runs"][0]
                self.assertEqual(row["run_id"], identity)
                self.assertEqual(row["cancel_requested"], status == "running")
        # No interpretation of task states or executor liveness is added.
        self.assertEqual(self.read(after="z", status="failed")["runs"], [])

    def test_empty_valid_journal_and_exact_terminal_page_have_no_cursor(self):
        self.assertEqual(self.read(), {
            "runs": [], "page": {"limit": 100, "after": None, "status": None,
                                  "next_after": None, "has_more": False},
        })
        self.add("only")
        result = self.read(limit=1)
        self.assertEqual(len(result["runs"]), 1)
        self.assertFalse(result["page"]["has_more"])
        self.assertIsNone(result["page"]["next_after"])
        self.assertEqual(len(self.read(limit=1000)["runs"]), 1)

    def test_each_page_observes_new_identifiers_and_current_filter_independently(self):
        for identity, status in (("a", "failed"), ("b", "running"), ("d", "failed")):
            self.add(identity, status)
        first = self.read(status="failed", limit=1)
        self.assertEqual(first["page"]["next_after"], "a")
        self.add("0-before", "failed")
        self.add("c-after", "failed")
        self.writer.finish_run("b", "failed")
        self.writer._db().execute("UPDATE runs SET status='running' WHERE id='d'")
        second = self.read(status="failed", after=first["page"]["next_after"], limit=10)
        self.assertEqual([row["run_id"] for row in second["runs"]], ["b", "c-after"])
        self.assertEqual([row["run_id"] for row in self.read(status="failed")["runs"]],
                         ["0-before", "a", "b", "c-after"])

    def test_sparse_status_filter_still_limits_returned_rows_and_validates_only_page(self):
        for index in range(30):
            self.add(f"run-{index:02d}", "failed" if index in (17, 29) else "running")
        self.writer._db().execute("UPDATE runs SET workflow_digest='' WHERE id='run-29'")
        page = self.read(limit=1, status="failed")
        self.assertEqual([row["run_id"] for row in page["runs"]], ["run-17"])
        self.assertEqual(page["page"]["next_after"], "run-17")
        with self.assertRaisesRegex(JournalError, "digest"):
            self.read(limit=1, status="failed", after=page["page"]["next_after"])

    def test_only_runs_metadata_is_read_even_with_large_or_invalid_other_payloads(self):
        self.writer.initialize_run("run", "digest", "{}", ("task",))
        self.writer.start_task("run", "task")
        self.writer.succeed_task("run", "task", {"large": "x" * 10000})
        self.writer._db().execute("UPDATE runs SET workflow_json='{' ")
        self.writer._db().execute("UPDATE tasks SET result_json='{' ")
        self.writer._db().execute("UPDATE events SET payload_json='{' ")
        with Journal(self.path, read_only=True) as reader:
            forbidden = []
            def authorizer(action, table, column, *unused):
                if action == sqlite3.SQLITE_READ and (
                    table in ("tasks", "events") or (table, column) == ("runs", "workflow_json")
                ):
                    forbidden.append((table, column))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            reader._db().set_authorizer(authorizer)
            try:
                result = reader.read_run_page()
            finally:
                reader._db().set_authorizer(None)
            self.assertEqual(forbidden, [])
        self.assertEqual(result["runs"], [{"run_id": "run", "digest": "digest",
                                          "status": "running", "cancel_requested": False}])

    def test_wal_writer_changes_between_schema_and_rows_do_not_split_snapshot(self):
        self.add("before", "failed")
        expected = self.read(status="failed", limit=1)
        committed, errors = [], []
        with Journal(self.path, read_only=True) as reader:
            def advance_writer(statement):
                if statement.startswith("SELECT id, workflow_digest, status,") and not committed:
                    try:
                        self.writer._db().execute("UPDATE runs SET status='running' WHERE id='before'")
                        self.add("after", "failed")
                        committed.append(True)
                    except BaseException as error:
                        errors.append(error)
            reader._db().set_trace_callback(advance_writer)
            captured = reader.read_run_page(status="failed", limit=1)
            reader._db().set_trace_callback(None)
            self.assertEqual(errors, [])
            self.assertEqual(committed, [True])
            self.assertEqual(captured, expected)
            self.assertFalse(reader._db().in_transaction)
            current = reader.read_run_page(status="failed", limit=1)
        self.assertEqual([row["run_id"] for row in current["runs"]], ["after"])

    def test_caller_owned_transactions_are_rejected_and_preserved(self):
        self.add("run", "failed")
        for read_only in (False, True):
            with self.subTest(read_only=read_only):
                reader = Journal(self.path, read_only=True) if read_only else self.writer
                try:
                    connection = reader._db()
                    connection.execute("BEGIN" if read_only else "BEGIN IMMEDIATE")
                    if read_only:
                        connection.execute("SELECT status FROM runs WHERE id='run'").fetchone()
                        self.writer._db().execute("UPDATE runs SET status='running' WHERE id='run'")
                        expected = "failed"
                    else:
                        connection.execute("UPDATE runs SET workflow_digest='uncommitted' WHERE id='run'")
                    with self.assertRaisesRegex(JournalError, "active transaction"):
                        reader.read_run_page()
                    self.assertTrue(connection.in_transaction)
                    if read_only:
                        self.assertEqual(connection.execute("SELECT status FROM runs WHERE id='run'").fetchone()[0], expected)
                    else:
                        self.assertEqual(connection.execute("SELECT workflow_digest FROM runs WHERE id='run'").fetchone()[0],
                                         "uncommitted")
                        with Journal(self.path, read_only=True) as observer:
                            self.assertEqual(observer.get_run("run")["digest"], "stored-digest")
                finally:
                    reader._db().rollback()
                    if read_only:
                        reader.close()

    def test_owned_snapshot_rolls_back_control_interruption_and_sql_failure(self):
        self.add("run")
        with Journal(self.path, read_only=True) as reader:
            with patch.object(reader, "_cancel_requested", side_effect=KeyboardInterrupt("stop page")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop page"):
                    reader.read_run_page()
            self.assertFalse(reader._db().in_transaction)
            reader._db().set_authorizer(
                lambda action, table, column, *unused: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and (table, column) == ("runs", "workflow_digest")
                else sqlite3.SQLITE_OK
            )
            try:
                with self.assertRaises(JournalError):
                    reader.read_run_page()
            finally:
                reader._db().set_authorizer(None)
            self.assertFalse(reader._db().in_transaction)
            self.assertEqual(len(reader.read_run_page()["runs"]), 1)

    def test_actual_schema_versions_preserve_bytes_and_cancelled_filter_is_empty_on_legacy(self):
        for version in (1, 2, 3):
            with self.subTest(version=version):
                path = self.path.with_name(f"legacy-{version}.sqlite")
                with closing(sqlite3.connect(path)) as connection:
                    for position, statement in enumerate(_SCHEMA):
                        connection.execute(_RUNS_V3 if version == 3 and position == 0 else statement)
                    if version >= 2:
                        connection.execute(_ADD_RETRY_DEADLINE)
                    connection.execute("INSERT INTO runs (id,workflow_digest,workflow_json,status) "
                                       "VALUES ('old','digest','{','failed')")
                    connection.execute(f"PRAGMA user_version={version}")
                    connection.commit()
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    result = reader.read_run_page()
                    self.assertFalse(result["runs"][0]["cancel_requested"])
                    self.assertEqual(reader.read_run_page(status="cancelled")["runs"], [])
                    self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], version)
                self.assertEqual(path.read_bytes(), before)

    def test_invalid_cursor_filter_and_limit_do_not_start_transaction(self):
        with Journal(self.path, read_only=True) as reader:
            for limit in (None, False, True, 0, -1, 1001, 1.0, "1"):
                with self.subTest(limit=limit), self.assertRaisesRegex(JournalError, "limit"):
                    reader.read_run_page(limit=limit)
                self.assertFalse(reader._db().in_transaction)
            for after in ("", False, 1, b"run", "\ud800"):
                with self.subTest(after=repr(after)), self.assertRaisesRegex(JournalError, "after"):
                    reader.read_run_page(after=after)
                self.assertFalse(reader._db().in_transaction)
            for status in ("", "FAILED", "waiting", False, 1, ["failed"]):
                with self.subTest(status=status), self.assertRaisesRegex(JournalError, "status"):
                    reader.read_run_page(status=status)
                self.assertFalse(reader._db().in_transaction)


if __name__ == "__main__":
    unittest.main()
