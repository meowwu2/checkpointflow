"""Real CLI queries locate current failures without executing or replaying work."""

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
from checkpointflow.journal import Journal
from checkpointflow.locking import run_lock


REPOSITORY = Path(__file__).resolve().parents[1]


class FailureCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.database = self.directory / "journal.sqlite"
        self.definition = self.directory / "workflow.json"
        self.workflow = {"name": "failure-locator", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
        ]}
        self.definition.write_text(json.dumps(self.workflow), encoding="utf-8")
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"

    def cli(self, expected, *args):
        result = subprocess.run([sys.executable, "-m", "checkpointflow", *map(str, args),
                                 "--db", str(self.database)], cwd=self.directory,
                                env=self.environment, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, expected, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def fail(self, identity="source"):
        return self.cli(1, "run", self.definition, "--run-id", identity,
                        "--workdir", self.directory / identity)

    def test_real_failures_page_and_run_status_filter_feed_diagnostics(self):
        self.fail("Z-source")
        self.fail("a-source")
        self.cli(0, "cancel", "a-source")
        before = {run: export_run(self.database, run) for run in ("Z-source", "a-source")}
        first = self.cli(0, "failures", "--limit", 1)
        self.assertEqual(first["page"]["next_after"], {"run_id": "Z-source", "task_id": "gate"})
        cursor = first["page"]["next_after"]
        second = self.cli(0, "failures", "--after-run", cursor["run_id"], "--after-task", cursor["task_id"])
        self.assertEqual(first["failures"] + second["failures"], self.cli(0, "failures")["failures"])
        cancelled = self.cli(0, "failures", "--run-status", "cancelled")["failures"]
        self.assertEqual([r["run_id"] for r in cancelled], ["a-source"])
        row = cancelled[0]
        self.assertEqual((row["task_id"], row["attempts"], row["run_status"]), ("gate", 1, "cancelled"))
        self.assertEqual(self.cli(0, "diagnose", row["run_id"])["run_id"], row["run_id"])
        self.assertEqual({run: export_run(self.database, run) for run in before}, before)

    def test_recovery_removes_current_failure_but_preserves_attempt_history(self):
        self.fail()
        self.assertEqual(len(self.cli(0, "failures")["failures"]), 1)
        self.cli(0, "resume", "source")
        self.assertEqual(self.cli(0, "failures")["failures"], [])
        history = self.cli(0, "attempts", "source", "--task", "gate")["attempts"]
        self.assertEqual([r["status"] for r in history], ["failed", "succeeded"])

    def test_inherited_exhausted_budget_is_not_local_execution(self):
        self.workflow["tasks"][1]["retry"] = {"max_attempts": 1}
        self.definition.write_text(json.dumps(self.workflow), encoding="utf-8")
        self.fail()
        self.cli(0, "cancel", "source")
        self.cli(0, "fork", "source", "--run-id", "child")
        self.cli(1, "resume", "child")
        row = self.cli(0, "failures", "--run-status", "failed")["failures"][0]
        self.assertEqual((row["run_id"], row["attempts"]), ("child", 1))
        self.assertIn("retry limit exhausted", row["error"])
        self.assertEqual(self.cli(0, "attempts", "child", "--task", "gate")["attempts"], [])
        task = self.cli(0, "lineage", "child", "--task", "gate")["runs"][0]["task"]
        self.assertEqual((task["attempts"], task["inherited_attempts"], task["local_starts"]), (1, 1, 0))

    def test_bounded_error_and_read_only_lock_offline_artifacts(self):
        self.fail()
        error = "汉😀" * 10000
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE tasks SET error=? WHERE task_id='gate'", (error,))
            db.commit()
        self.definition.unlink()
        before = export_run(self.database, "source")
        bytes_before = self.database.read_bytes()
        work = self.directory / "source"
        offline = self.directory / "offline"
        work.rename(offline)
        artifact = offline / "input.json"
        metadata = artifact.read_bytes(), artifact.stat().st_mtime_ns
        with run_lock(self.database, "source"):
            row = self.cli(0, "failures", "--error-limit", 3)["failures"][0]
        self.assertEqual((row["error"], row["error_truncated"]), ("汉😀汉", True))
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertEqual(self.database.read_bytes(), bytes_before)
        self.assertEqual((artifact.read_bytes(), artifact.stat().st_mtime_ns), metadata)
        self.assertFalse(work.exists())

    def test_empty_missing_and_invalid_paired_options_are_structured(self):
        self.assertEqual(self.cli(2, "failures")["type"], "WorkflowError")
        self.assertFalse(self.database.exists())
        with Journal(self.database):
            pass
        self.assertEqual(self.cli(0, "failures")["failures"], [])
        for args in (("--after-run", "r"), ("--after-task", "t"), ("--limit", 0),
                     ("--error-limit", 4097), ("--run-status", "FAILED"),
                     ("--after-run", "", "--after-task", "t")):
            with self.subTest(args=args):
                self.assertIn(self.cli(2, "failures", *args)["type"], ("JournalError", "WorkflowError"))
        process = subprocess.run([sys.executable, "-m", "checkpointflow", "failures", "--help"],
                                 cwd=self.directory, env=self.environment, capture_output=True, text=True, timeout=20)
        self.assertEqual(process.returncode, 0)
        help_text = " ".join(process.stdout.split())
        self.assertIn("not historical failures", help_text)
        self.assertIn("independent snapshots", help_text)
        self.assertIn("inherited attempts", help_text)

    def test_invalid_unneeded_payloads_do_not_block_locator_but_bad_error_does(self):
        self.fail()
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE runs SET workflow_json='{' ")
            db.execute("UPDATE tasks SET result_json='{' ")
            db.execute("UPDATE events SET payload_json='{' ")
            db.commit()
        self.assertEqual(self.cli(0, "failures")["failures"][0]["task_id"], "gate")
        with closing(sqlite3.connect(self.database)) as db:
            db.execute("UPDATE tasks SET error=? WHERE task_id='gate'", (b"bad",))
            db.commit()
        self.assertEqual(self.cli(2, "failures")["type"], "JournalError")
