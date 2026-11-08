"""Consistent, bounded ancestry without loading workflow or result payloads."""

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


class LineageJournalTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "journal.sqlite"
        self.writer = Journal(self.path)
        self.addCleanup(self.writer.close)
        self.writer.initialize_run("source", "digest", "{}", ("done", "gate", "never"))
        self.writer.start_task("source", "done")
        self.writer.succeed_task("source", "done", {"large": "fixture"})
        self.writer.start_task("source", "gate")
        self.writer.fail_task("source", "gate", "first failure")
        self.writer.request_cancel("source")
        self.writer.fork_cancelled_run("source", "child")
        self.writer.start_task("child", "gate")
        self.writer.fail_task("child", "gate", "second failure")
        self.writer.request_cancel("child")
        self.writer.fork_cancelled_run("child", "grandchild")

    def read(self, run_id="grandchild", **kwargs):
        with Journal(self.path, read_only=True) as reader:
            return reader.read_lineage_snapshot(run_id, **kwargs)

    def insert_fork(self, child, source, *, task_id=None, payload=None):
        payload = payload if payload is not None else {
            "format_version": 1, "source_run_id": source, "attempt_policy": "inherit",
            "reused_tasks": [], "inherited_attempts": {},
        }
        return self.writer._db().execute(
            "INSERT INTO events (run_id,kind,task_id,payload_json,created_at) "
            "VALUES (?, 'run_forked', ?, ?, 'fixture')",
            (child, task_id, json.dumps(payload)),
        ).lastrowid

    def test_chain_distinguishes_local_starts_from_inherited_counters(self):
        before = {run: self.writer.read_run_record(run) for run in ("source", "child", "grandchild")}
        snapshot = self.read()
        self.assertEqual({key: snapshot[key] for key in ("run_id", "limit", "complete", "next_source_run_id")},
                         {"run_id": "grandchild", "limit": 20, "complete": True, "next_source_run_id": None})
        grandchild, child, source = snapshot["nodes"]
        self.assertEqual([node["run"]["id"] for node in snapshot["nodes"]],
                         ["grandchild", "child", "source"])
        self.assertEqual(grandchild["run"], {"id": "grandchild", "digest": "digest",
                                           "status": "running", "cancel_requested": False})
        self.assertEqual(grandchild["tasks"], {
            "done": {"status": "succeeded", "attempts": 1},
            "gate": {"status": "pending", "attempts": 2},
            "never": {"status": "pending", "attempts": 0},
        })
        self.assertEqual([node["starts"] for node in snapshot["nodes"]],
                         [{}, {"gate": 1}, {"done": 1, "gate": 1}])
        self.assertEqual([node["child_run_id"] for node in snapshot["nodes"]],
                         [None, "grandchild", "child"])
        self.assertIsNone(source["fork"])
        self.assertEqual(grandchild["fork"]["payload"]["source_run_id"], "child")
        self.assertEqual(child["fork"]["payload"]["inherited_attempts"],
                         {"done": 1, "gate": 1, "never": 0})
        self.assertGreater(grandchild["fork"]["seq"], child["fork"]["seq"])
        self.assertEqual({run: self.writer.read_run_record(run) for run in before}, before)

    def test_limit_and_resume_cursor_leave_actual_root_complete(self):
        page = self.read(limit=1)
        self.assertEqual(len(page["nodes"]), 1)
        self.assertFalse(page["complete"])
        self.assertEqual(page["next_source_run_id"], "child")
        next_page = self.read(page["next_source_run_id"], limit=2)
        self.assertEqual([node["run"]["id"] for node in next_page["nodes"]], ["child", "source"])
        self.assertTrue(next_page["complete"])
        self.assertIsNone(next_page["next_source_run_id"])
        self.assertEqual(self.read("source", limit=100)["nodes"][0]["child_run_id"], "child")
        with Journal(self.path, read_only=True) as reader:
            for value in (None, True, False, 0, -1, 101, 1.0, "1"):
                with self.subTest(value=value), self.assertRaisesRegex(JournalError, "Lineage limit"):
                    reader.read_lineage_snapshot("source", limit=value)
                self.assertFalse(reader._db().in_transaction)
            for value in (None, "", 1):
                with self.subTest(run_id=value), self.assertRaisesRegex(JournalError, "nonempty string"):
                    reader.read_lineage_snapshot(value)
            with self.assertRaisesRegex(JournalError, "Unknown run"):
                reader.read_lineage_snapshot("missing")
            self.assertFalse(reader._db().in_transaction)

    def test_wal_snapshot_stays_coherent_across_checkpoint_and_child_commits(self):
        before = self.read()
        commits, callback_errors = [], []
        with Journal(self.path, read_only=True) as reader:
            def advance_writer(statement):
                try:
                    if statement.startswith("SELECT task_id, status, attempts FROM tasks") and not commits:
                        self.writer.start_task("grandchild", "gate")
                        self.writer.fail_task("grandchild", "gate", "third failure")
                        commits.append("counter-and-start")
                    elif statement.startswith("SELECT seq, run_id, task_id, payload_json") and len(commits) == 1:
                        self.writer.request_cancel("grandchild")
                        self.writer.fork_cancelled_run("grandchild", "greatgrandchild")
                        commits.append("child-and-terminal-state")
                except BaseException as error:
                    callback_errors.append(error)
            reader._db().set_trace_callback(advance_writer)
            captured = reader.read_lineage_snapshot("grandchild")
            reader._db().set_trace_callback(None)
            self.assertEqual(callback_errors, [])
            self.assertEqual(commits, ["counter-and-start", "child-and-terminal-state"])
            self.assertEqual(captured, before)
            self.assertFalse(reader._db().in_transaction)
            after = reader.read_lineage_snapshot("grandchild")
        self.assertEqual(after["nodes"][0]["tasks"]["gate"]["attempts"], 3)
        self.assertEqual(after["nodes"][0]["starts"], {"gate": 1})
        self.assertEqual(after["nodes"][0]["run"]["status"], "cancelled")
        self.assertEqual(after["nodes"][0]["child_run_id"], "greatgrandchild")

    def test_no_workflow_results_or_ordinary_event_payloads_are_loaded(self):
        self.writer._db().execute("UPDATE runs SET workflow_json = '{'")
        self.writer._db().execute("UPDATE tasks SET result_json = '{'")
        self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE kind != 'run_forked'")
        with Journal(self.path, read_only=True) as reader:
            denied = []
            statements = []
            def authorizer(action, table, column, *unused):
                if action == sqlite3.SQLITE_READ and (table, column) in {
                    ("runs", "workflow_json"), ("tasks", "result_json"),
                }:
                    denied.append((table, column))
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK
            reader._db().set_authorizer(authorizer)
            reader._db().set_trace_callback(statements.append)
            try:
                snapshot = reader.read_lineage_snapshot("grandchild")
            finally:
                reader._db().set_authorizer(None)
                reader._db().set_trace_callback(None)
            self.assertEqual(denied, [])
            self.assertEqual(len(snapshot["nodes"]), 3)
            payload_queries = [query for query in statements
                               if query.startswith("SELECT") and "payload_json" in query]
            self.assertTrue(payload_queries)
            self.assertTrue(all("kind = 'run_forked'" in query for query in payload_queries))
            scoped_parents = [query for query in payload_queries if "WHERE run_id =" in query]
            self.assertEqual(len(scoped_parents), 3)
            self.assertTrue(all("LIMIT 2" in query for query in scoped_parents))
            plan = reader._db().execute(
                "EXPLAIN QUERY PLAN SELECT seq, task_id, payload_json FROM events "
                "WHERE run_id = ? AND kind = 'run_forked' ORDER BY seq LIMIT 2", ("grandchild",),
            ).fetchall()
            self.assertTrue(any("events_run_seq" in row[3] for row in plan))

    def test_caller_owned_read_and_write_transactions_remain_intact(self):
        for read_only in (False, True):
            with self.subTest(read_only=read_only):
                reader = Journal(self.path, read_only=True) if read_only else self.writer
                try:
                    connection = reader._db()
                    connection.execute("BEGIN" if read_only else "BEGIN IMMEDIATE")
                    if read_only:
                        self.assertEqual(reader.get_run("grandchild")["status"], "running")
                        self.writer.request_cancel("grandchild")
                    else:
                        connection.execute("UPDATE runs SET workflow_digest = 'uncommitted' WHERE id = 'source'")
                    with self.assertRaisesRegex(JournalError, "active transaction"):
                        reader.read_lineage_snapshot("source")
                    self.assertTrue(connection.in_transaction)
                    if read_only:
                        self.assertEqual(reader.get_run("grandchild")["status"], "running")
                    else:
                        self.assertEqual(reader.get_run("source")["digest"], "uncommitted")
                        with Journal(self.path, read_only=True) as observer:
                            self.assertEqual(observer.get_run("source")["digest"], "digest")
                finally:
                    reader._db().rollback()
                    if read_only:
                        reader.close()

    def test_owned_snapshot_rolls_back_on_interruption_or_sql_error(self):
        with Journal(self.path, read_only=True) as reader:
            with patch("checkpointflow.journal._decode_fork_provenance",
                       side_effect=KeyboardInterrupt("stop lineage")):
                with self.assertRaisesRegex(KeyboardInterrupt, "stop lineage"):
                    reader.read_lineage_snapshot("grandchild")
            self.assertFalse(reader._db().in_transaction)
            reader._db().set_authorizer(
                lambda action, table, column, *unused: sqlite3.SQLITE_DENY
                if action == sqlite3.SQLITE_READ and table == "tasks" and column == "attempts"
                else sqlite3.SQLITE_OK
            )
            try:
                with self.assertRaises(JournalError):
                    reader.read_lineage_snapshot("grandchild")
                self.assertFalse(reader._db().in_transaction)
            finally:
                reader._db().set_authorizer(None)
            self.assertEqual(len(reader.read_lineage_snapshot("grandchild")["nodes"]), 3)

    def test_real_legacy_versions_do_not_migrate_or_load_invalid_payloads(self):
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
                                       "VALUES ('legacy','digest','{','running')")
                    connection.execute("INSERT INTO tasks (run_id,task_id,position,status,attempts,result_json) "
                                       "VALUES ('legacy','work',0,'running',2,'{')")
                    connection.execute("INSERT INTO events (run_id,kind,task_id,payload_json,created_at) "
                                       "VALUES ('legacy','task_started','work','{','unchanged')")
                    connection.commit()
                before = path.read_bytes()
                with Journal(path, read_only=True) as reader:
                    node = reader.read_lineage_snapshot("legacy")["nodes"][0]
                    self.assertFalse(node["run"]["cancel_requested"])
                    self.assertEqual(node["tasks"], {"work": {"status": "running", "attempts": 2}})
                    self.assertEqual(node["starts"], {"work": 1})
                    self.assertIsNone(node["fork"])
                    self.assertIsNone(node["child_run_id"])
                    self.assertEqual(reader._db().execute("PRAGMA user_version").fetchone()[0], version)
                self.assertEqual(path.read_bytes(), before)

    def test_cycles_are_rejected_even_when_the_cycle_closes_at_limit(self):
        for node_id, parent_id, limit in (("grandchild", "grandchild", 1),
                                          ("child", "grandchild", 2)):
            with self.subTest(node_id=node_id, limit=limit):
                row = self.writer._db().execute(
                    "SELECT seq,payload_json FROM events WHERE run_id=? AND kind='run_forked'",
                    (node_id,),
                ).fetchone()
                payload = json.loads(row["payload_json"])
                payload["source_run_id"] = parent_id
                self.writer._db().execute("UPDATE events SET payload_json=? WHERE seq=?",
                                          (json.dumps(payload), row["seq"]))
                try:
                    with self.assertRaisesRegex(JournalError, "Cycle"):
                        self.read(limit=limit)
                finally:
                    self.writer._db().execute("UPDATE events SET payload_json=? WHERE seq=?",
                                              (row["payload_json"], row["seq"]))
        seq = self.insert_fork("source", "grandchild")
        try:
            with self.assertRaisesRegex(JournalError, "Cycle"):
                self.read(limit=3)
        finally:
            self.writer._db().execute("DELETE FROM events WHERE seq = ?", (seq,))

    def test_duplicate_parents_children_and_missing_ancestor_or_child_are_rejected(self):
        seq = self.insert_fork("grandchild", "source")
        with self.assertRaisesRegex(JournalError, "Multiple fork parents"):
            self.read()
        self.writer._db().execute("DELETE FROM events WHERE seq = ?", (seq,))
        # Even an unreturned child cannot silently have two incoming parents.
        seq = self.insert_fork("grandchild", "unrelated")
        with self.assertRaisesRegex(JournalError, "Multiple fork parents"):
            self.read("child", limit=1)
        self.writer._db().execute("DELETE FROM events WHERE seq = ?", (seq,))
        self.writer.initialize_run("sibling", "digest", "{}", ())
        seq = self.insert_fork("sibling", "source")
        with self.assertRaisesRegex(JournalError, "Multiple fork children"):
            self.read("source")
        self.writer._db().execute("DELETE FROM events WHERE seq = ?", (seq,))
        self.writer._db().execute("PRAGMA foreign_keys = OFF")
        try:
            seq = self.insert_fork("ghost", "grandchild")
        finally:
            self.writer._db().execute("PRAGMA foreign_keys = ON")
        with self.assertRaisesRegex(JournalError, "Unknown fork child"):
            self.read()
        self.writer._db().execute("DELETE FROM events WHERE seq = ?", (seq,))
        row = self.writer._db().execute(
            "SELECT seq,payload_json FROM events WHERE run_id='child' AND kind='run_forked'"
        ).fetchone()
        payload = json.loads(row["payload_json"])
        payload["source_run_id"] = "missing"
        self.writer._db().execute("UPDATE events SET payload_json=? WHERE seq=?",
                                  (json.dumps(payload), row["seq"]))
        with self.assertRaisesRegex(JournalError, "Unknown run"):
            self.read()
        # The unread cursor is not represented as a validated ancestor.
        self.assertEqual(self.read("child", limit=1)["next_source_run_id"], "missing")

    def test_task_scoped_fork_is_not_a_valid_parent_or_selected_child(self):
        seq = self.writer._db().execute(
            "SELECT seq FROM events WHERE run_id='grandchild' AND kind='run_forked'"
        ).fetchone()[0]
        self.writer._db().execute("UPDATE events SET task_id='gate' WHERE seq=?", (seq,))
        for run_id in ("grandchild", "child"):
            with self.subTest(run_id=run_id), self.assertRaisesRegex(JournalError, "run event"):
                self.read(run_id, limit=1)

    def test_shared_decoder_preserves_creator_rejection_of_corrupt_unrelated_fork(self):
        self.writer.initialize_run("outsider", "other", "{}", ())
        valid = {"format_version": 1, "source_run_id": "elsewhere", "attempt_policy": "inherit",
                 "reused_tasks": [], "inherited_attempts": {}}
        bad_values = [None, {}, {**valid, "extra": True}, {**valid, "format_version": True},
                      {**valid, "source_run_id": ""}, {**valid, "attempt_policy": "reset"},
                      {**valid, "reused_tasks": ["done", "done"]},
                      {**valid, "reused_tasks": ["absent"]},
                      {**valid, "inherited_attempts": {"gate": True}},
                      {**valid, "inherited_attempts": {"gate": -1}}]
        self.writer.request_cancel("grandchild")
        for payload in bad_values:
            with self.subTest(payload=payload):
                seq = self.insert_fork("outsider", "elsewhere", payload=payload)
                if payload is None:
                    self.writer._db().execute("UPDATE events SET payload_json='null' WHERE seq=?", (seq,))
                try:
                    with self.assertRaisesRegex(JournalError, "Invalid fork provenance"):
                        self.read("source", limit=1)
                    with self.assertRaisesRegex(JournalError, "Invalid fork provenance"):
                        self.writer.fork_cancelled_run("grandchild", "target")
                    self.assertFalse(self.writer._db().in_transaction)
                    self.assertIsNone(self.writer._db().execute("SELECT 1 FROM runs WHERE id='target'").fetchone())
                finally:
                    self.writer._db().execute("DELETE FROM events WHERE seq=?", (seq,))
        self.writer.fork_cancelled_run("grandchild", "target")
        self.assertEqual(self.read("grandchild", limit=1)["nodes"][0]["child_run_id"], "target")


if __name__ == "__main__":
    unittest.main()
