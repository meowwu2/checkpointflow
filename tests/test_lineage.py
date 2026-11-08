"""Budget audits explain inherited work without inventing local execution."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.journal import Journal, JournalError, _SCHEMA
from checkpointflow.lineage import lineage_run
from checkpointflow.locking import run_lock
from checkpointflow.model import WorkflowError


class LineageReportTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.database = self.root / "journal.sqlite"
        self.writer = Journal(self.database)
        self.addCleanup(self.writer.close)
        self.writer.initialize_run("source", "sha256:stored", "{}", ("prepare", "gate", "never"))
        self.writer.start_task("source", "prepare")
        self.writer.succeed_task("source", "prepare", {"secret": "not a report field"})
        self.writer.start_task("source", "gate")
        self.writer.fail_task("source", "gate", "first failure")
        self.writer.request_cancel("source")

    def chain(self):
        self.writer.fork_cancelled_run("source", "child")
        self.writer.request_cancel("child")
        self.writer.fork_cancelled_run("child", "grandchild")
        self.writer.start_task("grandchild", "gate")
        self.writer.succeed_task("grandchild", "gate", {"ok": True})
        self.writer.start_task("grandchild", "never")
        self.writer.succeed_task("grandchild", "never", None)
        self.writer.finish_run("grandchild", "succeeded")

    def provenance(self, run_id):
        return json.loads(self.writer._db().execute(
            "SELECT payload_json FROM events WHERE run_id = ? AND kind = 'run_forked'",
            (run_id,),
        ).fetchone()[0])

    def save_provenance(self, run_id, payload):
        self.writer._db().execute(
            "UPDATE events SET payload_json = ? WHERE run_id = ? AND kind = 'run_forked'",
            (json.dumps(payload), run_id),
        )

    def test_chain_explains_lifetime_inherited_and_local_counts(self):
        self.chain()
        report = lineage_run(self.database, "grandchild", task_id="gate")
        self.assertTrue(report["ok"])
        self.assertEqual(report["ancestry"],
                         {"limit": 20, "complete": True, "next_source_run_id": None})
        self.assertEqual([node["run_id"] for node in report["runs"]],
                         ["grandchild", "child", "source"])
        self.assertEqual([node["budget"] for node in report["runs"]], [
            {"attempts": 4, "inherited_attempts": 2, "local_starts": 2, "inconsistent_tasks": 0},
            {"attempts": 2, "inherited_attempts": 2, "local_starts": 0, "inconsistent_tasks": 0},
            {"attempts": 2, "inherited_attempts": 0, "local_starts": 2, "inconsistent_tasks": 0},
        ])
        self.assertEqual(report["runs"][0]["task"], {
            "task_id": "gate", "status": "succeeded", "attempts": 2,
            "inherited_attempts": 1, "local_starts": 1, "reused": False, "consistent": True,
        })
        self.assertEqual([node["child_run_id"] for node in report["runs"]],
                         [None, "grandchild", "child"])
        self.assertIsNone(report["runs"][-1]["fork_seq"])
        self.assertTrue(all(type(node["fork_seq"]) is int for node in report["runs"][:-1]))
        self.assertEqual([node["task"]["attempts"] for node in report["runs"]], [2, 1, 1])

    def test_reused_success_and_unstarted_task_do_not_gain_local_events(self):
        self.chain()
        report = lineage_run(self.database, "grandchild", task_id="prepare")
        task = report["runs"][0]["task"]
        self.assertEqual((task["attempts"], task["inherited_attempts"], task["local_starts"]), (1, 1, 0))
        self.assertTrue(task["reused"])
        never = lineage_run(self.database, "child", task_id="never")["runs"][0]["task"]
        self.assertEqual((never["status"], never["attempts"], never["local_starts"]), ("pending", 0, 0))
        self.assertTrue(never["consistent"])

    def test_mid_chain_child_lookup_and_truncated_ancestry(self):
        self.chain()
        first = lineage_run(self.database, "child", limit=1)
        self.assertEqual(len(first["runs"]), 1)
        self.assertEqual(first["runs"][0]["child_run_id"], "grandchild")
        self.assertEqual(first["runs"][0]["source_run_id"], "source")
        self.assertEqual(first["ancestry"],
                         {"limit": 1, "complete": False, "next_source_run_id": "source"})
        root = lineage_run(self.database, first["ancestry"]["next_source_run_id"], limit=1)
        self.assertTrue(root["ancestry"]["complete"])
        self.assertEqual(root["runs"][0]["child_run_id"], "child")
        self.assertIsNone(root["runs"][0]["task"])

    def test_root_counter_disagreement_is_evidence_not_fabricated_history(self):
        self.writer._db().execute(
            "UPDATE tasks SET attempts = 2 WHERE run_id = 'source' AND task_id = 'gate'",
        )
        before = self.writer.read_run_record("source")
        report = lineage_run(self.database, "source", task_id="gate")
        self.assertFalse(report["ok"])
        self.assertEqual(report["runs"][0]["budget"]["inconsistent_tasks"], 1)
        task = report["runs"][0]["task"]
        self.assertEqual((task["attempts"], task["inherited_attempts"], task["local_starts"]), (2, 0, 1))
        self.assertFalse(task["consistent"])
        self.assertEqual(self.writer.read_run_record("source"), before)

    def test_opposite_per_task_errors_do_not_cancel_in_the_aggregate(self):
        self.writer._db().execute(
            "UPDATE tasks SET attempts = CASE task_id WHEN 'prepare' THEN 2 ELSE 0 END "
            "WHERE run_id = 'source' AND task_id IN ('prepare', 'gate')",
        )
        report = lineage_run(self.database, "source")
        budget = report["runs"][0]["budget"]
        self.assertEqual(budget["attempts"], budget["local_starts"])
        self.assertEqual(budget["inconsistent_tasks"], 2)
        self.assertFalse(report["ok"])

    def test_reused_checkpoint_regression_is_inconsistent_without_running_it(self):
        self.writer.fork_cancelled_run("source", "child")
        self.writer._db().execute(
            "UPDATE tasks SET status = 'pending' WHERE run_id = 'child' AND task_id = 'prepare'",
        )
        report = lineage_run(self.database, "child", task_id="prepare")
        self.assertFalse(report["ok"])
        task = report["runs"][0]["task"]
        self.assertEqual(task["attempts"], task["inherited_attempts"] + task["local_starts"])
        self.assertTrue(task["reused"])
        self.assertFalse(task["consistent"])

    def test_inherited_identity_and_source_budget_corruption_are_structural_errors(self):
        self.writer.fork_cancelled_run("source", "child")
        original = self.provenance("child")
        payload = json.loads(json.dumps(original))
        del payload["inherited_attempts"]["never"]
        self.save_provenance("child", payload)
        with self.assertRaisesRegex(JournalError, "identities"):
            lineage_run(self.database, "child")
        payload = json.loads(json.dumps(original))
        payload["inherited_attempts"]["gate"] = 0
        self.save_provenance("child", payload)
        with self.assertRaisesRegex(JournalError, "budget differs"):
            lineage_run(self.database, "child")
        # The bounded window does not claim to validate an omitted endpoint.
        truncated = lineage_run(self.database, "child", limit=1)
        self.assertFalse(truncated["ok"])
        self.assertFalse(truncated["ancestry"]["complete"])

    def test_source_status_digest_and_success_set_are_validated_within_window(self):
        self.writer.fork_cancelled_run("source", "child")
        connection = self.writer._db()
        connection.execute("UPDATE runs SET status = 'failed' WHERE id = 'source'")
        with self.assertRaisesRegex(JournalError, "confirmed cancelled"):
            lineage_run(self.database, "child")
        connection.execute("UPDATE runs SET status = 'cancelled' WHERE id = 'source'")
        connection.execute("UPDATE runs SET workflow_digest = 'different' WHERE id = 'child'")
        with self.assertRaisesRegex(JournalError, "digest"):
            lineage_run(self.database, "child")
        connection.execute("UPDATE runs SET workflow_digest = 'sha256:stored' WHERE id = 'child'")
        payload = self.provenance("child")
        payload["reused_tasks"] = []
        self.save_provenance("child", payload)
        with self.assertRaisesRegex(JournalError, "source successes"):
            lineage_run(self.database, "child")

    def test_malformed_results_definitions_and_ordinary_payloads_are_not_loaded(self):
        self.chain()
        self.writer._db().execute("UPDATE runs SET workflow_json = '{'")
        self.writer._db().execute("UPDATE tasks SET result_json = '{'")
        self.writer._db().execute("UPDATE events SET payload_json = '{' WHERE kind != 'run_forked'")
        with run_lock(self.database, "grandchild"), \
                mock.patch("checkpointflow.snapshot.load_run_definition", side_effect=AssertionError("definition read")):
            report = lineage_run(self.database, "grandchild", task_id="gate")
        self.assertTrue(report["ok"])
        self.assertNotIn("result", str(report))
        self.assertFalse((self.root / "work").exists())

    def test_legacy_roots_use_local_start_counts_without_upgrading(self):
        for version in (1, 2):
            with self.subTest(version=version):
                legacy = self.root / f"legacy-{version}.sqlite"
                with closing(sqlite3.connect(legacy)) as connection:
                    for statement in _SCHEMA:
                        connection.execute(statement)
                    if version == 2:
                        connection.execute("ALTER TABLE tasks ADD COLUMN retry_not_before REAL")
                    connection.execute("INSERT INTO runs VALUES ('old', 'digest', '{', 'failed')")
                    if version == 1:
                        connection.execute("INSERT INTO tasks VALUES ('old', 'task', 0, 'failed', 1, '{', NULL)")
                    else:
                        connection.execute("INSERT INTO tasks VALUES ('old', 'task', 0, 'failed', 1, '{', NULL, NULL)")
                    connection.execute("INSERT INTO events VALUES (1, 'old', 'task_started', 'task', '{', 'invalid time')")
                    connection.execute(f"PRAGMA user_version = {version}")
                    connection.commit()
                before = legacy.read_bytes()
                report = lineage_run(legacy, "old", task_id="task")
                self.assertTrue(report["ok"])
                self.assertEqual(report["runs"][0]["task"]["local_starts"], 1)
                self.assertEqual(legacy.read_bytes(), before)
                with closing(sqlite3.connect(legacy)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], version)

    def test_missing_databases_runs_tasks_and_invalid_options_do_not_create_work(self):
        missing = self.root / "absent" / "journal.sqlite"
        with self.assertRaises(WorkflowError):
            lineage_run(missing, "source")
        self.assertFalse(missing.parent.exists())
        for task_id in ("", False, 1):
            with self.subTest(task_id=task_id):
                with self.assertRaises(WorkflowError):
                    lineage_run(self.database, "source", task_id=task_id)
        with self.assertRaisesRegex(JournalError, "Unknown task"):
            lineage_run(self.database, "source", task_id="absent")
        with self.assertRaisesRegex(JournalError, "Unknown run"):
            lineage_run(self.database, "absent")
        for limit in (False, 0, 101, 1.0):
            with self.subTest(limit=limit):
                with self.assertRaisesRegex(JournalError, "limit"):
                    lineage_run(self.database, "source", limit=limit)

    def test_default_output_does_not_expand_all_task_counters(self):
        tasks = tuple(f"task-{number}" for number in range(1000))
        self.writer.initialize_run("wide", "digest", "{}", tasks)
        report = lineage_run(self.database, "wide")
        self.assertTrue(report["ok"])
        self.assertEqual(report["runs"][0]["task_count"], 1000)
        self.assertLess(len(json.dumps(report)), 1000)
        self.assertIsNone(report["runs"][0]["task"])


if __name__ == "__main__":
    unittest.main()
