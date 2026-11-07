"""Atomic creation and linear provenance for cancelled checkpoint forks."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch

from checkpointflow.journal import Journal, JournalError


class ForkJournalTests(unittest.TestCase):
    def setUp(self):
        directory = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        directory.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=directory)
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "journal.sqlite"
        self.journal = Journal(self.path)
        self.addCleanup(self.journal.close)
        self.journal.initialize_run("source", "sha256:fixture", '{"tasks":[]}',
                                    ("done", "failed", "never"))
        self.journal.start_task("source", "done")
        self.journal.succeed_task("source", "done", {"value": 42})
        for attempt in (1, 2):
            self.assertEqual(self.journal.start_task("source", "failed"), attempt)
            self.journal.fail_task("source", "failed", "transient fixture")
        self.journal.schedule_retry("source", "failed", max_attempts=5,
                                    delay_seconds=0, error_type="Transient", not_before=0)
        self.journal.request_cancel("source")
        self.assertEqual(self.journal.get_run("source")["status"], "cancelled")

    def source_record(self):
        return self.journal.read_run_record("source")

    def assert_absent(self, run_id):
        with self.assertRaisesRegex(JournalError, "Unknown run"):
            self.journal.get_run(run_id)
        with closing(sqlite3.connect(self.path)) as connection:
            for table in ("runs", "tasks", "events"):
                column = "id" if table == "runs" else "run_id"
                self.assertEqual(connection.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE {column} = ?", (run_id,),
                ).fetchone()[0], 0)

    def test_fork_carries_success_and_attempts_with_explicit_origin(self):
        before = self.source_record()
        self.journal.fork_cancelled_run("source", "child")
        source, old_states, _ = before
        child = self.journal.get_run("child")
        self.assertEqual(child, {**source, "id": "child", "status": "running"})
        states = self.journal.task_states("child")
        self.assertEqual(states["done"], old_states["done"])
        self.assertEqual(states["failed"], {
            "status": "pending", "attempts": 2, "result": None, "error": None,
        })
        self.assertEqual(states["never"], {
            "status": "pending", "attempts": 0, "result": None, "error": None,
        })
        self.assertIsNone(self.journal.retry_deadline("child", "failed"))
        events = self.journal.events("child")
        self.assertEqual([event["kind"] for event in events], ["run_created", "run_forked"])
        self.assertTrue(all(event["task_id"] is None for event in events))
        self.assertEqual(events[1]["payload"], {
            "format_version": 1, "source_run_id": "source", "attempt_policy": "inherit",
            "reused_tasks": ["done"], "inherited_attempts": {"done": 1, "failed": 2, "never": 0},
        })
        self.assertEqual(self.source_record(), before)

    def test_event_failure_rolls_back_entire_child_and_lineage_slot(self):
        before = self.source_record()
        original = Journal._event

        def fail_origin(connection, run_id, kind, task_id=None, payload=None):
            if kind == "run_forked":
                raise JournalError("injected fork event failure")
            return original(connection, run_id, kind, task_id, payload)

        with patch.object(Journal, "_event", side_effect=fail_origin):
            with self.assertRaisesRegex(JournalError, "injected fork"):
                self.journal.fork_cancelled_run("source", "child")
        self.assert_absent("child")
        self.assertEqual(self.source_record(), before)
        self.journal.fork_cancelled_run("source", "child")
        self.assertEqual(len(self.journal.events("child")), 2)

    def test_single_child_rule_allows_only_a_cancelled_child_to_continue_lineage(self):
        before = self.source_record()
        self.journal.fork_cancelled_run("source", "child")
        with self.assertRaisesRegex(JournalError, "already has a fork child"):
            self.journal.fork_cancelled_run("source", "sibling")
        self.assert_absent("sibling")
        with self.assertRaisesRegex(JournalError, "confirmed cancelled"):
            self.journal.fork_cancelled_run("child", "grandchild")
        self.assert_absent("grandchild")
        self.journal.request_cancel("child")
        self.journal.fork_cancelled_run("child", "grandchild")
        self.assertEqual(self.journal.task_states("grandchild"), self.journal.task_states("child"))
        self.assertEqual(self.journal.events("grandchild")[-1]["payload"]["source_run_id"], "child")
        self.assertEqual(self.source_record(), before)

    def test_existing_target_and_invalid_ids_leave_records_unchanged(self):
        self.journal.initialize_run("occupied", "other", "{}", ())
        before = self.source_record(), self.journal.read_run_record("occupied")
        for source, target in (("source", "occupied"), ("source", "source"),
                               ("", "child"), ("source", ""), (None, "child")):
            with self.subTest(source=source, target=target), self.assertRaises(JournalError):
                self.journal.fork_cancelled_run(source, target)
        self.assertEqual((self.source_record(), self.journal.read_run_record("occupied")), before)
        self.assert_absent("child")

    def test_inconsistent_cancelled_checkpoints_are_rejected_before_copy(self):
        changes = (
            ("UPDATE runs SET cancel_requested = 1 WHERE id = 'source'", ()),
            ("UPDATE tasks SET status = 'running' WHERE task_id = 'never'", ()),
            ("UPDATE tasks SET retry_not_before = 10 WHERE task_id = 'failed'", ()),
            ("UPDATE tasks SET attempts = 0 WHERE task_id = 'done'", ()),
            ("UPDATE tasks SET error = 'bad success' WHERE task_id = 'done'", ()),
            ("UPDATE tasks SET result_json = 'invalid-json' WHERE task_id = 'done'", ()),
        )
        with closing(sqlite3.connect(self.path, isolation_level=None)) as connection:
            original_rows = connection.execute("SELECT * FROM tasks ORDER BY position").fetchall()
            for statement, parameters in changes:
                with self.subTest(statement=statement):
                    connection.execute(statement, parameters)
                    with self.assertRaises(JournalError):
                        self.journal.fork_cancelled_run("source", "child")
                    self.assert_absent("child")
                    connection.execute("UPDATE runs SET cancel_requested = 0 WHERE id = 'source'")
                    for row in original_rows:
                        connection.execute(
                            "UPDATE tasks SET status=?,attempts=?,result_json=?,error=?,retry_not_before=? "
                            "WHERE run_id=? AND task_id=?",
                            (row[3], row[4], row[5], row[6], row[7], row[0], row[1]),
                        )

    def test_malformed_fork_provenance_is_rejected(self):
        self.journal.initialize_run("other", "other", "{}", ())
        cases = (None, {}, {"format_version": True, "source_run_id": "elsewhere",
                           "attempt_policy": "inherit", "reused_tasks": [], "inherited_attempts": {}},
                 {"format_version": 1, "source_run_id": "elsewhere", "attempt_policy": "inherit",
                  "reused_tasks": ["bad"], "inherited_attempts": {"bad": True}})
        for payload in cases:
            with self.subTest(payload=payload):
                with closing(sqlite3.connect(self.path)) as connection:
                    connection.execute("DELETE FROM events WHERE run_id = 'other'")
                    connection.execute(
                        "INSERT INTO events (run_id,kind,payload_json,created_at) VALUES ('other','run_forked',?,'fixture')",
                        (json.dumps(payload),),
                    )
                    connection.commit()
                with self.assertRaisesRegex(JournalError, "Invalid fork provenance"):
                    self.journal.fork_cancelled_run("source", "child")
                self.assert_absent("child")

    def test_concurrent_atomic_forks_create_only_one_child(self):
        before = self.source_record()
        barrier = threading.Barrier(2)

        def fork(number):
            with Journal(self.path) as journal:
                barrier.wait(timeout=5)
                try:
                    journal.fork_cancelled_run("source", f"child-{number}")
                except JournalError as error:
                    return "rejected", str(error)
                return "created", number

        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(fork, (1, 2)))
        self.assertEqual(sorted(outcome[0] for outcome in outcomes), ["created", "rejected"])
        self.assertEqual(len(self.journal.list_runs()), 2)
        self.assertEqual(self.source_record(), before)

    def test_read_only_connection_cannot_create_a_fork(self):
        with Journal(self.path, read_only=True) as reader:
            with self.assertRaisesRegex(JournalError, "read-only"):
                reader.fork_cancelled_run("source", "child")
        self.assert_absent("child")
