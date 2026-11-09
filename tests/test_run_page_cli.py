"""Discover identities through real CLI processes without executing stored runs."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.catalog import list_runs
from checkpointflow.exporting import export_run
from checkpointflow.journal import Journal, JournalError
from checkpointflow.locking import run_lock
from checkpointflow.model import WorkflowError


REPOSITORY = Path(__file__).resolve().parents[1]


class RunPageCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.database = self.directory / "journal.sqlite"
        self.work = self.directory / "work"
        self.definition = self.directory / "workflow.json"
        self.definition.write_text(json.dumps({"name": "catalog-cli", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
        ]}), encoding="utf-8")
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"

    def cli(self, expected, *arguments):
        process = subprocess.run(
            [sys.executable, "-m", "checkpointflow", *map(str, arguments), "--db", str(self.database)],
            cwd=self.directory, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, expected, process.stderr or process.stdout)
        if process.stderr:
            self.assertEqual(process.stdout, "")
            self.assertNotIn("Traceback", process.stderr)
            return json.loads(process.stderr)
        return json.loads(process.stdout)

    def create_metadata(self, rows):
        with Journal(self.database) as journal:
            for run_id, status in rows:
                journal.initialize_run(run_id, "stored-digest", "{}", ())
                if status != "running":
                    if status == "cancelled":
                        journal.request_cancel(run_id)
                    else:
                        journal.finish_run(run_id, status)

    def failed_source(self):
        failed = self.cli(1, "run", self.definition, "--workdir", self.work, "--run-id", "source")
        self.assertEqual(failed["status"], "failed")
        return failed

    def test_discovered_child_can_be_diagnosed_and_followed_to_cancelled_source(self):
        self.failed_source()
        self.cli(0, "cancel", "source")
        self.cli(0, "fork", "source", "--run-id", "child")
        self.create_metadata((("done", "succeeded"), ("failure", "failed")))
        before = {run_id: export_run(self.database, run_id) for run_id in ("source", "child")}
        page = self.cli(0, "runs")
        self.assertEqual([row["run_id"] for row in page["runs"]], ["child", "done", "failure", "source"])
        self.assertEqual({row["status"] for row in page["runs"]},
                         {"running", "succeeded", "failed", "cancelled"})
        active = self.cli(0, "runs", "--status", "running")["runs"]
        self.assertEqual([row["run_id"] for row in active], ["child"])
        identity = active[0]["run_id"]
        self.assertEqual(self.cli(0, "diagnose", identity)["run_id"], identity)
        self.assertEqual([row["run_id"] for row in self.cli(0, "lineage", identity)["runs"]],
                         ["child", "source"])
        self.assertEqual({run_id: export_run(self.database, run_id) for run_id in before}, before)

    def test_stable_pages_use_binary_identity_order_and_exact_status_filter(self):
        rows = (("run-2", "failed"), ("Run-1", "running"), ("run-10", "failed"),
                ("Z", "succeeded"), ("a", "cancelled"))
        self.create_metadata(rows)
        current, all_rows = None, []
        while True:
            arguments = ("runs", "--limit", 2) if current is None else ("runs", "--limit", 2, "--after", current)
            page = self.cli(0, *arguments)
            self.assertEqual(page["page"]["after"], current)
            self.assertIsNone(page["page"]["status"])
            all_rows.extend(page["runs"])
            current = page["page"]["next_after"]
            if not page["page"]["has_more"]:
                self.assertIsNone(current)
                break
        self.assertEqual([row["run_id"] for row in all_rows], sorted(run_id for run_id, _ in rows))
        self.assertTrue(all(set(row) == {"run_id", "digest", "status", "cancel_requested"} for row in all_rows))
        failed = self.cli(0, "runs", "--status", "failed", "--limit", 1)
        self.assertEqual([row["run_id"] for row in failed["runs"]], ["run-10"])
        self.assertEqual(failed["page"], {"limit": 1, "after": None, "status": "failed",
                                          "next_after": "run-10", "has_more": True})
        tail = self.cli(0, "runs", "--status", "failed", "--after", failed["page"]["next_after"])
        self.assertEqual([row["run_id"] for row in tail["runs"]], ["run-2"])
        nonexisting = self.cli(0, "runs", "--after", "run-15")
        self.assertEqual([row["run_id"] for row in nonexisting["runs"]], ["run-2"])

    def test_later_pages_observe_new_ids_and_status_changes_without_fixed_inventory(self):
        self.create_metadata((("b", "failed"), ("d", "failed")))
        first = self.cli(0, "runs", "--status", "failed", "--limit", 1)
        self.assertEqual(first["page"]["next_after"], "b")
        self.create_metadata((("a", "failed"), ("c", "failed")))
        with Journal(self.database) as journal:
            journal.finish_run("d", "succeeded")
        later = self.cli(0, "runs", "--status", "failed", "--after", first["page"]["next_after"])
        self.assertEqual([row["run_id"] for row in later["runs"]], ["c"])
        self.assertFalse(later["page"]["has_more"])
        self.assertEqual([row["run_id"] for row in self.cli(0, "runs", "--status", "failed")["runs"]],
                         ["a", "b", "c"])

    def test_query_preserves_database_and_artifacts_while_execution_lock_is_held(self):
        self.failed_source()
        self.definition.unlink()
        before = export_run(self.database, "source")
        database_bytes = self.database.read_bytes()
        offline = self.directory / "offline-work"
        self.work.rename(offline)
        artifact = offline / "input.json"
        file_before = artifact.read_bytes(), artifact.stat().st_mtime_ns
        with run_lock(self.database, "source"):
            page = self.cli(0, "runs", "--status", "failed")
        self.assertEqual([row["run_id"] for row in page["runs"]], ["source"])
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertEqual(self.database.read_bytes(), database_bytes)
        self.assertEqual((artifact.read_bytes(), artifact.stat().st_mtime_ns), file_before)
        self.assertFalse(self.work.exists())

    def test_empty_catalog_and_strict_options_and_missing_database(self):
        with self.assertRaises(WorkflowError):
            list_runs(self.database)
        self.assertFalse(self.database.exists())
        error = self.cli(2, "runs")
        self.assertEqual(error["type"], "WorkflowError")
        self.assertFalse(self.database.exists())
        self.create_metadata(())
        empty = self.cli(0, "runs")
        self.assertEqual(empty, {"runs": [], "page": {"limit": 100, "after": None, "status": None,
                                                       "next_after": None, "has_more": False}})
        for arguments in (("--limit", 0), ("--limit", 1001), ("--after", ""), ("--status", "unknown")):
            with self.subTest(arguments=arguments):
                self.assertEqual(self.cli(2, "runs", *arguments)["type"], "JournalError")
        for options in ({"limit": True}, {"after": False}, {"status": True}):
            with self.subTest(options=options), self.assertRaises(JournalError):
                list_runs(self.database, **options)

    def test_ordinary_payloads_and_workflow_json_are_not_catalog_dependencies(self):
        self.failed_source()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE runs SET workflow_json = '{'")
            connection.execute("UPDATE tasks SET result_json = '{'")
            connection.execute("UPDATE events SET payload_json = '{'")
            connection.commit()
        rows = self.cli(0, "runs")["runs"]
        self.assertEqual([(row["run_id"], row["status"]) for row in rows], [("source", "failed")])
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("PRAGMA user_version = 99")
        self.assertEqual(self.cli(2, "runs")["type"], "JournalError")

    def test_help_discloses_order_snapshots_and_cost_bounds(self):
        process = subprocess.run(
            [sys.executable, "-m", "checkpointflow", "runs", "--help"],
            cwd=self.directory, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertEqual(process.stderr, "")
        text = " ".join(process.stdout.split())
        self.assertIn("BINARY identity order, not chronology", text)
        self.assertIn("independent snapshots", text)
        self.assertIn("new identities and status changes", text)
        self.assertIn("not bytes or all SQL scans", text)
        self.assertNotIn("run_id", text)


if __name__ == "__main__":
    unittest.main()
