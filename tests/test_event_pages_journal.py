"""Bounded history reads with stable sequence windows and concurrent writers."""

from contextlib import closing
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.journal import (
    Journal, JournalError, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA,
)


class EventPageJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)
        self.writer.initialize_run("selected", "digest", "{}", ("work", "later"))

    def history_with_gaps(self):
        self.writer.initialize_run("other", "other-digest", "{}", ("outside",))
        self.writer.start_task("selected", "work")
        self.writer.start_task("other", "outside")
        self.writer.fail_task("selected", "work", "第一次失败")
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"value": "保留"})
        return self.writer.events("selected")

    def test_roundtrip_pages_preserve_global_gaps_payloads_and_selected_run(self):
        expected = self.history_with_gaps()
        received = []
        after, through = 0, None
        with Journal(self.path, read_only=True) as reader:
            while True:
                result = reader.event_page("selected", limit=2, after=after, through=through)
                self.assertEqual(set(result), {"run_id", "events", "page"})
                self.assertEqual(result["run_id"], "selected")
                page = result["page"]
                self.assertEqual(set(page), {"limit", "after", "through", "next_after", "has_more"})
                self.assertEqual(page["after"], after)
                self.assertEqual(page["through"], expected[-1]["seq"])
                self.assertLessEqual(len(result["events"]), 2)
                received.extend(result["events"])
                if not page["has_more"]:
                    self.assertIsNone(page["next_after"])
                    break
                self.assertEqual(page["next_after"], result["events"][-1]["seq"])
                after, through = page["next_after"], page["through"]
        self.assertEqual(received, expected)
        self.assertEqual([event["seq"] for event in received], [1, 3, 5, 6, 7])

    def test_carried_upper_boundary_excludes_later_commits_across_requests(self):
        original = self.history_with_gaps()
        with Journal(self.path, read_only=True) as reader:
            first = reader.event_page("selected", limit=2)
            self.writer.start_task("selected", "later")
            self.writer.succeed_task("selected", "later", {"new": True})
            self.writer.finish_run("selected", "succeeded")
            second = reader.event_page(
                "selected", limit=1000, after=first["page"]["next_after"],
                through=first["page"]["through"],
            )
            self.assertEqual(first["events"] + second["events"], original)
            self.assertFalse(second["page"]["has_more"])
            self.assertEqual(reader.event_page("selected", limit=1000)["events"],
                             self.writer.events("selected"))

    def test_newer_source_boundary_is_rejected_by_an_older_backup_without_changes(self):
        backup_path = self.path.with_name("older-copy.sqlite")
        self.writer.backup_to(backup_path)
        before = backup_path.read_bytes()
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "added after backup")
        through = self.writer.event_page("selected", limit=1)["page"]["through"]
        with Journal(backup_path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "latest committed sequence"):
                reader.event_page("selected", limit=1, after=1, through=through)
            self.assertFalse(reader._db().in_transaction)
            self.assertEqual(reader.event_page("selected", limit=1)["page"]["through"], 1)
        self.assertEqual(backup_path.read_bytes(), before)

    def test_snapshot_remains_consistent_when_wal_commits_between_queries(self):
        original = self.writer.events("selected")
        changes, errors = [], []
        with Journal(self.path, read_only=True) as reader:
            def append_during_read(statement):
                try:
                    if "SELECT COALESCE(MAX(seq)" in statement and not changes:
                        self.writer.start_task("selected", "work")
                        changes.append("before-boundary")
                    elif "SELECT seq, kind" in statement and len(changes) == 1:
                        self.writer.fail_task("selected", "work", "committed after snapshot")
                        changes.append("before-page")
                except BaseException as exc:
                    errors.append(exc)

            reader._db().set_trace_callback(append_during_read)
            result = reader.event_page("selected", limit=10)
            reader._db().set_trace_callback(None)
            self.assertEqual(errors, [])
            self.assertEqual(changes, ["before-boundary", "before-page"])
            self.assertEqual(result["events"], original)
            self.assertEqual(result["page"]["through"], original[-1]["seq"])
            self.assertFalse(reader._db().in_transaction)
            self.assertEqual(reader.event_page("selected", limit=10)["events"],
                             self.writer.events("selected"))

    def test_only_returned_payloads_are_decoded_not_lookahead_or_later_events(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "failure")
        self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE seq > 1")
        with Journal(self.path, read_only=True) as reader:
            first = reader.event_page("selected", limit=1)
            self.assertEqual([event["seq"] for event in first["events"]], [1])
            self.assertTrue(first["page"]["has_more"])
            with self.assertRaisesRegex(JournalError, "Invalid JSON"):
                reader.event_page("selected", limit=1, after=1, through=3)
            self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("UPDATE events SET payload_json = '{}' WHERE seq > 1")
            self.assertEqual(len(reader.event_page("selected", limit=10)["events"]), 3)

    def test_unrelated_checkpoint_and_definition_corruption_do_not_block_history(self):
        expected = self.writer.events("selected")
        self.writer._db().execute("UPDATE runs SET workflow_json = '{' WHERE id = 'selected'")
        self.writer._db().execute(
            "UPDATE tasks SET result_json = '{' WHERE run_id = 'selected' AND task_id = 'work'"
        )
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.event_page("selected", limit=10)["events"], expected)

    def test_exact_boundary_gap_cursor_and_empty_endpoints(self):
        self.history_with_gaps()
        with Journal(self.path, read_only=True) as reader:
            middle = reader.event_page("selected", limit=10, after=2, through=5)
            self.assertEqual([event["seq"] for event in middle["events"]], [3, 5])
            self.assertFalse(middle["page"]["has_more"])
            for cursor in (0, 2, 7):
                result = reader.event_page("selected", limit=1, after=cursor, through=cursor)
                self.assertEqual(result["events"], [])
                self.assertEqual(result["page"]["through"], cursor)
                self.assertFalse(result["page"]["has_more"])
                self.assertIsNone(result["page"]["next_after"])
            exact = reader.event_page("selected", limit=5)
            self.assertEqual(len(exact["events"]), 5)
            self.assertFalse(exact["page"]["has_more"])

    def test_existing_run_with_no_events_returns_empty_zero_window(self):
        self.writer._db().execute("DELETE FROM events WHERE run_id = 'selected'")
        with Journal(self.path, read_only=True) as reader:
            self.assertEqual(reader.event_page("selected", limit=1), {
                "run_id": "selected", "events": [],
                "page": {"limit": 1, "after": 0, "through": 0,
                         "next_after": None, "has_more": False},
            })

    def test_invalid_limits_and_cursors_are_rejected_without_owning_transaction(self):
        invalid = (
            [{"limit": value} for value in (None, True, False, 0, -1, 1001, 1.0, "1")]
            + [{"limit": 1, "after": value} for value in (None, True, -1, 2**63, 1.0, "1")]
            + [{"limit": 1, "through": value} for value in (True, -1, 2**63, 1.0, "1")]
            + [{"limit": 1, "through": 2}, {"limit": 1, "after": 2},
               {"limit": 1, "after": 1, "through": 0}]
        )
        with Journal(self.path, read_only=True) as reader:
            for arguments in invalid:
                with self.subTest(arguments=arguments):
                    with self.assertRaises(JournalError):
                        reader.event_page("selected", **arguments)
                    self.assertFalse(reader._db().in_transaction)
            self.assertEqual(len(reader.event_page("selected", limit=1)["events"]), 1)

    def test_maximum_sqlite_cursor_is_valid_and_unknown_runs_fail_reusably(self):
        self.writer._db().execute("UPDATE events SET seq = ? WHERE seq = 1", (2**63 - 1,))
        with Journal(self.path, read_only=True) as reader:
            result = reader.event_page("selected", limit=1, after=2**63 - 1, through=2**63 - 1)
            self.assertEqual(result["events"], [])
            with self.assertRaisesRegex(JournalError, "Unknown run"):
                reader.event_page("missing", limit=1)
            self.assertFalse(reader._db().in_transaction)
            self.assertEqual(reader.event_page("selected", limit=1)["events"][0]["seq"], 2**63 - 1)

    def test_caller_owned_write_transaction_is_not_committed_or_rolled_back(self):
        connection = self.writer._db()
        connection.execute("BEGIN IMMEDIATE")
        try:
            connection.execute("UPDATE runs SET workflow_digest = 'pending' WHERE id = 'selected'")
            with self.assertRaisesRegex(JournalError, "active transaction"):
                self.writer.event_page("selected", limit=1)
            self.assertTrue(connection.in_transaction)
            self.assertEqual(self.writer.get_run("selected")["digest"], "pending")
            with Journal(self.path, read_only=True) as reader:
                self.assertEqual(reader.get_run("selected")["digest"], "digest")
        finally:
            connection.rollback()

    def test_caller_owned_read_snapshot_is_left_intact(self):
        with Journal(self.path, read_only=True) as reader:
            connection = reader._db()
            connection.execute("BEGIN")
            try:
                self.assertEqual(len(reader.events("selected")), 1)
                self.writer.start_task("selected", "work")
                with self.assertRaisesRegex(JournalError, "active transaction"):
                    reader.event_page("selected", limit=1)
                self.assertTrue(connection.in_transaction)
                self.assertEqual(len(reader.events("selected")), 1)
            finally:
                connection.rollback()
            self.assertEqual(len(reader.event_page("selected", limit=10)["events"]), 2)

    def test_interrupt_and_sql_read_error_release_owned_snapshot(self):
        with Journal(self.path, read_only=True) as reader:
            with patch("checkpointflow.journal._decode_json", side_effect=KeyboardInterrupt("stop page")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop page"):
                    reader.event_page("selected", limit=1)
            self.assertFalse(reader._db().in_transaction)
            connection = reader._db()
            connection.set_authorizer(
                lambda action, table, *args: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and table == "events" else sqlite3.SQLITE_OK
            )
            try:
                with self.assertRaises(JournalError):
                    reader.event_page("selected", limit=1)
                self.assertFalse(connection.in_transaction)
            finally:
                connection.set_authorizer(None)
            self.assertEqual(len(reader.event_page("selected", limit=1)["events"]), 1)

    def test_large_history_uses_indexed_limit_and_does_not_materialize_all_events(self):
        connection = self.writer._db()
        with connection:
            connection.executemany(
                "INSERT INTO events (run_id, kind, payload_json, created_at) VALUES ('selected', 'fixture', ?, 'fixed')",
                [("{}",)] * 1005,
            )
        with Journal(self.path, read_only=True) as reader:
            statements = []
            reader._db().set_trace_callback(statements.append)
            result = reader.event_page("selected", limit=1000)
            reader._db().set_trace_callback(None)
            self.assertEqual(len(result["events"]), 1000)
            self.assertTrue(result["page"]["has_more"])
            selects = [statement for statement in statements if "SELECT seq, kind" in statement]
            self.assertEqual(len(selects), 1)
            self.assertIn("LIMIT 1001", selects[0])
            self.assertNotIn("OFFSET", selects[0])
            query_plan = reader._db().execute(
                "EXPLAIN QUERY PLAN SELECT seq, kind, task_id, payload_json, created_at FROM events "
                "WHERE run_id = ? AND seq > ? AND seq <= ? ORDER BY seq LIMIT ?",
                ("selected", 0, 1006, 1001),
            ).fetchall()
            self.assertTrue(any("events_run_seq" in row[3] for row in query_plan), query_plan)
            self.assertFalse(any("TEMP B-TREE" in row[3] for row in query_plan), query_plan)

    def test_supported_legacy_versions_are_read_only_and_missing_index_is_rejected(self):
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
                        "VALUES ('legacy', 'digest', '{', 'running')"
                    )
                    connection.execute(
                        "INSERT INTO tasks (run_id, task_id, position, status, attempts) "
                        "VALUES ('legacy', 'work', 0, 'running', 1)"
                    )
                    connection.execute(
                        "INSERT INTO events (run_id, kind, task_id, payload_json, created_at) "
                        "VALUES ('legacy', 'task_started', 'work', '{\"attempt\":1}', 'unchanged')"
                    )
                    connection.commit()
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    result = reader.event_page("legacy", limit=1)
                    self.assertEqual(result["events"][0]["kind"], "task_started")
                    self.assertEqual(reader.task_states("legacy")["work"]["status"], "running")
                    self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], version)
                self.assertEqual(path.read_bytes(), before)
                with closing(sqlite3.connect(path)) as connection:
                    connection.execute("DROP INDEX events_run_seq")
                with Journal(path, read_only=True) as reader:
                    with self.assertRaisesRegex(JournalError, "required index"):
                        reader.event_page("legacy", limit=1)
                    self.assertFalse(reader._db().in_transaction)


if __name__ == "__main__":
    unittest.main()
