"""Cancelled checkpoint reuse through the normal CLI with visible provenance."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run


REPOSITORY = Path(__file__).resolve().parents[1]


class ForkCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.database = self.directory / "journal.sqlite"
        self.work = self.directory / "work"
        self.definition = self.directory / "workflow.json"
        self.definition.write_text(json.dumps({"name": "fork-cli", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
        ]}), encoding="utf-8")
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, expected, *arguments):
        result = subprocess.run(
            [sys.executable, "-m", "checkpointflow", *map(str, arguments), "--db", str(self.database)],
            cwd=self.directory, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )
        self.assertEqual(result.returncode, expected, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def start_cancelled(self):
        failed = self.cli(1, "run", self.definition, "--workdir", self.work, "--run-id", "source")
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(self.cli(0, "cancel", "source")["status"], "cancelled")
        self.definition.unlink()
        return export_run(self.database, "source")

    def test_fork_then_resume_inherits_budget_and_records_reuse_without_fake_attempts(self):
        source = self.start_cancelled()
        published = self.work / "input.json"
        metadata = published.read_bytes(), published.stat().st_mtime_ns
        target = self.cli(0, "fork", "source", "--run-id", "child")
        self.assertEqual(target["fork"], {"source_run_id": "source", "attempt_policy": "inherit"})
        self.assertEqual(target["tasks"]["prepare"], source["tasks"]["prepare"])
        self.assertEqual(target["tasks"]["gate"]["status"], "pending")
        self.assertEqual(target["tasks"]["gate"]["attempts"], 1)
        self.assertFalse((self.work / "report.json").exists())
        created = export_run(self.database, "child")
        self.assertEqual([event["kind"] for event in created["events"]], ["run_created", "run_forked"])
        self.assertEqual(self.cli(0, "attempts", "child", "--task", "prepare")["attempts"], [])
        self.assertEqual(export_run(self.database, "source"), source)
        resumed = self.cli(0, "resume", "child", "--preflight", "--jobs", 2)
        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(resumed["tasks"]["prepare"], source["tasks"]["prepare"])
        self.assertEqual((published.read_bytes(), published.stat().st_mtime_ns), metadata)
        self.assertEqual(export_run(self.database, "source"), source)
        attempts = self.cli(0, "attempts", "child", "--task", "gate")["attempts"]
        self.assertEqual([attempt["attempt"] for attempt in attempts], [2])
        error = self.cli(2, "fork", "source", "--run-id", "sibling")
        self.assertEqual(error["type"], "JournalError")

    def test_changed_artifact_refuses_creation_with_report_and_source_intact(self):
        source = self.start_cancelled()
        target = self.work / "input.json"
        target.write_bytes(b"changed")
        error = self.cli(1, "fork", "source", "--run-id", "child")
        self.assertEqual(error["type"], "ForkPreflightError")
        self.assertFalse(error["preflight"]["ok"])
        self.assertEqual(error["preflight"]["summary"]["modified"], 1)
        self.assertEqual(export_run(self.database, "source"), source)
        self.assertEqual(self.cli(2, "inspect", "child")["type"], "JournalError")
        self.assertEqual(target.read_bytes(), b"changed")
