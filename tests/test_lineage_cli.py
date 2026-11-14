"""Independent CLI processes expose inherited budgets without executing a run."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run
from checkpointflow.locking import run_lock


REPOSITORY = Path(__file__).resolve().parents[1]


class LineageCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.database = self.directory / "journal.sqlite"
        self.work = self.directory / "work"
        self.definition = self.directory / "workflow.json"
        self.definition.write_text(json.dumps({"name": "lineage-cli", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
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

    def failed_source(self):
        result = self.cli(1, "run", self.definition, "--workdir", self.work, "--run-id", "source")
        self.assertEqual(result["status"], "failed")
        self.definition.unlink()
        return result

    def chain(self):
        self.failed_source()
        self.cli(0, "cancel", "source")
        self.cli(0, "fork", "source", "--run-id", "child")
        self.cli(0, "cancel", "child")
        self.cli(0, "fork", "child", "--run-id", "grandchild")
        self.cli(0, "resume", "grandchild", "--jobs", 2)

    def test_real_chain_distinguishes_inherited_and_local_starts_and_locates_child(self):
        self.chain()
        before = {run_id: export_run(self.database, run_id)
                  for run_id in ("source", "child", "grandchild")}
        metadata = {path.name: (path.read_bytes(), path.stat().st_mtime_ns)
                    for path in self.work.iterdir()}

        report = self.cli(0, "lineage", "grandchild", "--task", "gate")

        self.assertTrue(report["ok"])
        self.assertEqual(report["ancestry"], {"limit": 20, "complete": True, "next_source_run_id": None})
        self.assertEqual([node["run_id"] for node in report["runs"]], ["grandchild", "child", "source"])
        current, child, source = report["runs"]
        self.assertEqual(current["budget"], {"attempts": 4, "inherited_attempts": 2,
                                             "local_starts": 2, "inconsistent_tasks": 0})
        self.assertEqual(current["task"], {"task_id": "gate", "status": "succeeded", "attempts": 2,
                                           "inherited_attempts": 1, "local_starts": 1,
                                           "reused": False, "consistent": True})
        self.assertEqual(child["task"]["local_starts"], 0)
        self.assertEqual(source["task"]["inherited_attempts"], 0)
        self.assertEqual([node["child_run_id"] for node in report["runs"]], [None, "grandchild", "child"])
        root = self.cli(0, "lineage", "source")
        self.assertEqual(len(root["runs"]), 1)
        self.assertEqual(root["runs"][0]["child_run_id"], "child")
        self.assertIsNone(root["runs"][0]["task"])
        reused = self.cli(0, "lineage", "grandchild", "--task", "prepare")["runs"][0]["task"]
        self.assertTrue(reused["reused"])
        self.assertEqual((reused["attempts"], reused["inherited_attempts"], reused["local_starts"]), (1, 1, 0))
        self.assertEqual({run_id: export_run(self.database, run_id) for run_id in before}, before)
        self.assertEqual({path.name: (path.read_bytes(), path.stat().st_mtime_ns)
                          for path in self.work.iterdir()}, metadata)

    def test_node_limit_exposes_unvisited_parent_without_claiming_complete_ancestry(self):
        self.chain()
        page = self.cli(0, "lineage", "grandchild", "--limit", 1)
        self.assertEqual([node["run_id"] for node in page["runs"]], ["grandchild"])
        self.assertEqual(page["ancestry"], {"limit": 1, "complete": False, "next_source_run_id": "child"})
        remaining = self.cli(0, "lineage", page["ancestry"]["next_source_run_id"], "--limit", 100)
        self.assertEqual([node["run_id"] for node in remaining["runs"]], ["child", "source"])
        self.assertTrue(remaining["ancestry"]["complete"])

    def test_counter_disagreement_is_reported_on_stdout_with_exit_one(self):
        self.failed_source()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE tasks SET attempts=attempts+1 WHERE run_id='source' AND task_id='gate'")
            connection.commit()
        before = export_run(self.database, "source")
        report = self.cli(1, "lineage", "source", "--task", "gate")
        self.assertFalse(report["ok"])
        self.assertEqual(report["runs"][0]["budget"]["inconsistent_tasks"], 1)
        self.assertEqual(report["runs"][0]["task"]["attempts"], 2)
        self.assertEqual(report["runs"][0]["task"]["local_starts"], 1)
        self.assertFalse(report["runs"][0]["task"]["consistent"])
        self.assertEqual(export_run(self.database, "source"), before)

    def test_unknown_identity_task_and_invalid_limits_are_structured_errors(self):
        self.failed_source()
        before = export_run(self.database, "source")
        for arguments in (("missing",), ("source", "--task", "missing"),
                          ("source", "--limit", 0), ("source", "--limit", 101)):
            with self.subTest(arguments=arguments):
                self.assertTrue(self.cli(2, "lineage", *arguments)["error"])
        self.assertEqual(export_run(self.database, "source"), before)

    def test_structural_corruption_fails_instead_of_returning_partial_success(self):
        self.chain()
        with closing(sqlite3.connect(self.database)) as connection:
            row = connection.execute("SELECT seq,payload_json FROM events "
                                     "WHERE run_id='grandchild' AND kind='run_forked'").fetchone()
            payload = json.loads(row[1])
            payload["source_run_id"] = "missing-source"
            connection.execute("UPDATE events SET payload_json=? WHERE seq=?", (json.dumps(payload), row[0]))
            connection.commit()
        error = self.cli(2, "lineage", "grandchild")
        self.assertEqual(error["type"], "JournalError")

    def test_read_only_query_ignores_execution_lock_and_unavailable_work_directory(self):
        self.failed_source()
        before = export_run(self.database, "source")
        database_bytes = self.database.read_bytes()
        offline = self.directory / "offline-work"
        self.work.rename(offline)
        with run_lock(self.database, "source"):
            result = self.cli(0, "lineage", "source", "--task", "gate")
        self.assertTrue(result["ok"])
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertEqual(self.database.read_bytes(), database_bytes)
        self.assertFalse(self.work.exists())
        self.assertTrue((offline / "input.json").is_file())

    def test_help_discloses_node_limit_and_read_only_scope(self):
        process = subprocess.run(
            [sys.executable, "-m", "checkpointflow", "lineage", "--help"],
            cwd=self.directory, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertEqual(process.stderr, "")
        text = " ".join(process.stdout.split())
        self.assertIn("not whole-history SQL scans or payload bytes", text)
        self.assertIn("without run locks, task results, file access or migration", text)
        self.assertIn("--task", text)

    def test_verify_starts_reports_inherited_numbering_without_changing_history_or_files(self):
        self.chain()
        before = {run: export_run(self.database, run) for run in ("source", "child", "grandchild")}
        metadata = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.work.iterdir()}
        report = self.cli(0, "lineage", "grandchild", "--task", "gate", "--verify-starts")
        self.assertTrue(report["ok"])
        self.assertTrue(report["verify_starts"])
        self.assertEqual([run["task"]["start_audit"]["checked"] for run in report["runs"]], [1, 0, 1])
        self.assertTrue(all(run["start_audit"]["first_issue"] is None for run in report["runs"]))
        self.assertEqual({run: export_run(self.database, run) for run in before}, before)
        self.assertEqual({p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.work.iterdir()}, metadata)

    def test_verify_starts_detects_label_error_that_count_only_query_accepts(self):
        self.failed_source()
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE events SET payload_json=? WHERE kind='task_started' AND task_id='gate'", ('{"attempt":2}',))
            db.commit()
        before = export_run(self.database, "source")
        self.assertTrue(self.cli(0, "lineage", "source")["ok"])
        report = self.cli(1, "lineage", "source", "--task", "prepare", "--verify-starts")
        self.assertFalse(report["ok"])
        self.assertTrue(report["runs"][0]["task"]["consistent"])
        self.assertEqual(report["runs"][0]["budget"]["inconsistent_tasks"], 0)
        self.assertEqual(report["runs"][0]["start_audit"]["first_issue"]["expected_attempt"], 1)
        self.assertEqual(export_run(self.database, "source"), before)

    def test_verify_starts_returns_malformed_start_evidence_on_stdout(self):
        self.failed_source()
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE events SET payload_json='{' WHERE kind='task_started' AND task_id='gate'")
            db.commit()
        report = self.cli(1, "lineage", "source", "--verify-starts")
        self.assertFalse(report["ok"])
        issue = report["runs"][0]["start_audit"]["first_issue"]
        self.assertEqual((issue["task_id"], issue["reason"], issue["observed_attempt"]), ("gate", "invalid_payload", None))
        self.assertTrue(self.cli(0, "lineage", "source")["ok"])

    def test_help_explains_opt_in_start_payload_verification(self):
        process = subprocess.run([sys.executable, "-m", "checkpointflow", "lineage", "--help"],
                                 cwd=self.directory, env=self.environment, capture_output=True,
                                 text=True, encoding="utf-8", timeout=20)
        self.assertEqual(process.returncode, 0)
        self.assertIn("--verify-starts", process.stdout)
        self.assertIn("payload", process.stdout)
