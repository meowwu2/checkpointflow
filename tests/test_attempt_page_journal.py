"""Historical attempt pairs at stable, read-only event-prefix boundaries."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.journal import (
    Journal, JournalError, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA,
)


class AttemptPageJournalTests(unittest.TestCase):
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
        self.writer.recover_interrupted("selected")
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"not": "included"})

    def test_pairs_roundtrip_without_renumbering_or_mixing_other_runs_and_tasks(self):
        self.history_with_gaps()
        self.writer.start_task("selected", "later")
        received = []
        after, through = 0, None
        with Journal(self.path, read_only=True) as reader:
            while True:
                page = reader.read_attempt_page("selected", "work", limit=1, after=after, through=through)
                self.assertEqual(page["run_id"], "selected")
                self.assertEqual(page["task_id"], "work")
                received.extend(page["attempts"])
                through = page["page"]["through"]
                if not page["page"]["has_more"]:
                    self.assertIsNone(page["page"]["next_after"])
                    break
                after = page["page"]["next_after"]
                self.assertEqual(after, page["attempts"][-1]["start"]["seq"])
            self.assertEqual(received, reader.read_attempt_page("selected", "work", limit=3)["attempts"])
        self.assertEqual([item["start"]["seq"] for item in received], [3, 6, 8])
        self.assertEqual([item["end"]["seq"] for item in received], [5, 7, 9])
        self.assertEqual([item["end"]["kind"] for item in received],
                         ["task_failed", "task_interrupted", "task_succeeded"])
        self.assertEqual([item["start"]["payload"]["attempt"] for item in received], [1, 2, 3])
        self.assertEqual(received[0]["end"]["payload"], {"error": "第一次失败"})
        self.assertIsNone(received[-1]["end"]["payload"])
        self.assertTrue(all(item["start"]["task_id"] == "work" for item in received))

    def test_carried_prefix_keeps_an_unfinished_attempt_unfinished_after_later_commits(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "first failure")
        self.writer.start_task("selected", "work")
        with Journal(self.path, read_only=True) as reader:
            first = reader.read_attempt_page("selected", "work", limit=1)
            self.writer.fail_task("selected", "work", "later completion")
            self.writer.start_task("selected", "work")
            self.writer.succeed_task("selected", "work", {})
            rest = reader.read_attempt_page(
                "selected", "work", limit=10, after=first["page"]["next_after"],
                through=first["page"]["through"],
            )
            self.assertEqual(first["page"]["through"], 4)
            self.assertEqual(rest["attempts"][0]["start"]["payload"], {"attempt": 2})
            self.assertIsNone(rest["attempts"][0]["end"])
            self.assertFalse(rest["page"]["has_more"])
            self.assertEqual(len(reader.read_attempt_page("selected", "work", limit=10)["attempts"]), 3)

    def test_wal_commits_between_boundary_start_and_terminal_queries_do_not_leak(self):
        self.writer.start_task("selected", "work")
        with Journal(self.path, read_only=True) as reader:
            changes, errors = [], []

            def advance_writer(statement):
                try:
                    if "SELECT COALESCE(MAX(seq)" in statement and not changes:
                        self.writer.fail_task("selected", "work", "after captured snapshot")
                        self.writer.start_task("selected", "work")
                        changes.append("before-boundary")
                    elif "CASE WHEN kind IN" in statement and len(changes) == 1:
                        self.writer.succeed_task("selected", "work", {"later": True})
                        changes.append("before-terminal")
                except BaseException as error:
                    errors.append(error)

            reader._db().set_trace_callback(advance_writer)
            page = reader.read_attempt_page("selected", "work", limit=10)
            reader._db().set_trace_callback(None)
            self.assertEqual(errors, [])
            self.assertEqual(changes, ["before-boundary", "before-terminal"])
            self.assertEqual(page["page"]["through"], 2)
            self.assertEqual(len(page["attempts"]), 1)
            self.assertIsNone(page["attempts"][0]["end"])
            fresh = reader.read_attempt_page("selected", "work", limit=10)
            self.assertEqual([item["end"]["kind"] for item in fresh["attempts"]],
                             ["task_failed", "task_succeeded"])

    def test_success_payloads_workflow_and_checkpoint_results_are_not_loaded(self):
        self.writer.start_task("selected", "work")
        self.writer.succeed_task("selected", "work", {"large": "x" * 100000})
        self.writer._db().execute("UPDATE runs SET workflow_json = '{'")
        self.writer._db().execute("UPDATE tasks SET result_json = '{'")
        self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE kind != 'task_started'")
        with Journal(self.path, read_only=True) as reader:
            forbidden = []

            def authorize(action, table, column, *unused):
                if action == sqlite3.SQLITE_READ and (
                    (table == "tasks" and column == "result_json")
                    or (table == "runs" and column == "workflow_json")
                ):
                    forbidden.append((table, column))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            reader._db().set_authorizer(authorize)
            try:
                page = reader.read_attempt_page("selected", "work", limit=1)
            finally:
                reader._db().set_authorizer(None)
            self.assertEqual(forbidden, [])
            self.assertEqual(page["attempts"][0]["end"]["kind"], "task_succeeded")
            self.assertIsNone(page["attempts"][0]["end"]["payload"])

    def test_malformed_lookahead_start_is_not_decoded_until_its_page(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "completed first")
        self.writer.start_task("selected", "work")
        self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE seq = 4")
        with Journal(self.path, read_only=True) as reader:
            first = reader.read_attempt_page("selected", "work", limit=1)
            self.assertTrue(first["page"]["has_more"])
            self.assertEqual(first["attempts"][0]["end"]["payload"], {"error": "completed first"})
            with self.assertRaisesRegex(JournalError, "Invalid JSON"):
                reader.read_attempt_page("selected", "work", limit=1, after=2, through=4)
            self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("UPDATE events SET payload_json = '{\"attempt\":2}' WHERE seq = 4")
            self.assertEqual(reader.read_attempt_page("selected", "work", limit=1, after=2)["attempts"][0]
                             ["start"]["payload"], {"attempt": 2})

    def test_missing_completion_before_a_later_start_is_rejected(self):
        self.writer.start_task("selected", "work")
        self.writer.recover_interrupted("selected")
        self.writer.start_task("selected", "work")
        self.writer._db().execute("DELETE FROM events WHERE kind = 'task_interrupted'")
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "Missing completion"):
                reader.read_attempt_page("selected", "work", limit=1)
            self.assertFalse(reader._db().in_transaction)

    def test_duplicate_completions_and_malformed_failure_payload_are_rejected(self):
        self.writer.start_task("selected", "work")
        self.writer.fail_task("selected", "work", "first failure")
        self.writer._db().execute(
            "INSERT INTO events (run_id,task_id,kind,payload_json,created_at) "
            "VALUES ('selected','work','task_failed','{}','fixed')"
        )
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "Multiple completion"):
                reader.read_attempt_page("selected", "work", limit=1)
            self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("DELETE FROM events WHERE seq = 4")
            self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE seq = 3")
            with self.assertRaisesRegex(JournalError, "Invalid JSON"):
                reader.read_attempt_page("selected", "work", limit=1)
            self.assertFalse(reader._db().in_transaction)

    def test_empty_exact_endpoint_unknown_id_and_sqlite_cursor_boundaries(self):
        with Journal(self.path, read_only=True) as reader:
            empty = reader.read_attempt_page("selected", "work", limit=1)
            self.assertEqual(empty["attempts"], [])
            self.assertEqual(empty["page"], {"limit": 1, "after": 0, "through": 1,
                                              "next_after": None, "has_more": False})
            for run_id, task_id, message in (("missing", "work", "Unknown run"),
                                             ("selected", "missing", "Unknown task")):
                with self.assertRaisesRegex(JournalError, message):
                    reader.read_attempt_page(run_id, task_id, limit=1)
                self.assertFalse(reader._db().in_transaction)
            self.writer._db().execute("UPDATE events SET seq = ? WHERE seq = 1", (2**63 - 1,))
            endpoint = reader.read_attempt_page("selected", "work", limit=1, after=2**63 - 1,
                                                 through=2**63 - 1)
            self.assertEqual(endpoint["attempts"], [])

    def test_invalid_limits_and_cursors_are_rejected_without_leaking_a_snapshot(self):
        invalid = ([{"limit": value} for value in (None, True, False, 0, -1, 1001, 1.0, "1")]
                   + [{"limit": 1, "after": value} for value in (None, True, -1, 2**63, 0.0, "0")]
                   + [{"limit": 1, "through": value} for value in (True, -1, 2**63, 1.0, "1")]
                   + [{"limit": 1, "through": 2}, {"limit": 1, "after": 2},
                      {"limit": 1, "after": 1, "through": 0}])
        with Journal(self.path, read_only=True) as reader:
            for arguments in invalid:
                with self.subTest(arguments=arguments):
                    with self.assertRaises(JournalError):
                        reader.read_attempt_page("selected", "work", **arguments)
                    self.assertFalse(reader._db().in_transaction)

    def test_caller_owned_transactions_remain_intact(self):
        for begin in ("BEGIN", "BEGIN IMMEDIATE"):
            with self.subTest(begin=begin), Journal(self.path) as reader:
                connection = reader._db()
                connection.execute(begin)
                try:
                    if begin == "BEGIN IMMEDIATE":
                        connection.execute("UPDATE runs SET workflow_digest = 'pending' WHERE id = 'selected'")
                    with self.assertRaisesRegex(JournalError, "active transaction"):
                        reader.read_attempt_page("selected", "work", limit=1)
                    self.assertTrue(connection.in_transaction)
                    if begin == "BEGIN IMMEDIATE":
                        self.assertEqual(reader.get_run("selected")["digest"], "pending")
                        self.assertEqual(self.writer.get_run("selected")["digest"], "digest")
                finally:
                    connection.rollback()

    def test_interruption_and_sql_error_release_only_the_owned_snapshot(self):
        self.writer.start_task("selected", "work")
        with Journal(self.path, read_only=True) as reader:
            with patch("checkpointflow.journal._decode_json", side_effect=KeyboardInterrupt("stop report")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop report"):
                    reader.read_attempt_page("selected", "work", limit=1)
            self.assertFalse(reader._db().in_transaction)
            connection = reader._db()
            connection.set_authorizer(
                lambda action, table, *unused: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and table == "events" else sqlite3.SQLITE_OK
            )
            try:
                with self.assertRaises(JournalError):
                    reader.read_attempt_page("selected", "work", limit=1)
                self.assertFalse(connection.in_transaction)
            finally:
                connection.set_authorizer(None)
            self.assertEqual(len(reader.read_attempt_page("selected", "work", limit=1)["attempts"]), 1)

    def test_large_history_has_bounded_start_and_terminal_queries_using_existing_index(self):
        connection = self.writer._db()
        connection.execute("BEGIN IMMEDIATE")
        try:
            for attempt in range(1, 1003):
                connection.execute(
                    "INSERT INTO events (run_id,task_id,kind,payload_json,created_at) "
                    "VALUES ('selected','work','task_started',?,'fixed')", (json.dumps({"attempt": attempt}),),
                )
                connection.execute(
                    "INSERT INTO events (run_id,task_id,kind,payload_json,created_at) "
                    "VALUES ('selected','work','task_failed','{\"error\":\"fixture\"}','fixed')"
                )
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        with Journal(self.path, read_only=True) as reader:
            statements = []
            reader._db().set_trace_callback(statements.append)
            page = reader.read_attempt_page("selected", "work", limit=1000)
            reader._db().set_trace_callback(None)
            self.assertEqual(len(page["attempts"]), 1000)
            self.assertTrue(page["page"]["has_more"])
            starts = [statement for statement in statements if "kind = 'task_started'" in statement]
            ends = [statement for statement in statements if "CASE WHEN kind IN" in statement]
            self.assertEqual(len(starts), 1)
            self.assertIn("LIMIT 1001", starts[0])
            self.assertNotIn("OFFSET", starts[0])
            self.assertEqual(len(ends), 1000)
            self.assertTrue(all("LIMIT 2" in statement for statement in ends))
            details = reader._db().execute(
                "EXPLAIN QUERY PLAN SELECT seq FROM events WHERE run_id = ? AND task_id = ? "
                "AND kind = 'task_started' AND seq > ? AND seq <= ? ORDER BY seq LIMIT ?",
                ("selected", "work", 0, 3000, 1001),
            ).fetchall()
            self.assertTrue(any("events_run_seq" in row[3] for row in details), details)

    def test_real_legacy_versions_are_read_without_upgrading_or_loading_results(self):
        for version in (1, 2, 3):
            with self.subTest(version=version):
                path = self.path.with_name(f"version-{version}.sqlite")
                with closing(sqlite3.connect(path)) as connection:
                    for position, statement in enumerate(_SCHEMA):
                        connection.execute(_RUNS_V3 if version == 3 and position == 0 else statement)
                    if version >= 2:
                        connection.execute(_ADD_RETRY_DEADLINE)
                    connection.execute(f"PRAGMA user_version = {version}")
                    connection.execute("INSERT INTO runs (id,workflow_digest,workflow_json,status) "
                                       "VALUES ('legacy','digest','{','succeeded')")
                    connection.execute("INSERT INTO tasks (run_id,task_id,position,status,attempts,result_json) "
                                       "VALUES ('legacy','work',0,'succeeded',1,'{')")
                    connection.executemany(
                        "INSERT INTO events (run_id,task_id,kind,payload_json,created_at) VALUES ('legacy','work',?,?,?)",
                        [("task_started", '{"attempt":1}', "2026-10-31T13:00:00+00:00"),
                         ("task_succeeded", "{", "2026-10-31T13:00:01+00:00")],
                    )
                    connection.commit()
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    page = reader.read_attempt_page("legacy", "work", limit=1)
                    self.assertEqual(page["attempts"][0]["end"]["kind"], "task_succeeded")
                    self.assertIsNone(page["attempts"][0]["end"]["payload"])
                    self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], version)
                self.assertEqual(path.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
