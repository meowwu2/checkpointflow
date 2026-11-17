"""Mapped fork creation and separate continuation through real CLI processes."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run


REPOSITORY = Path(__file__).resolve().parents[1]


class MappedForkCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local/test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.db = self.root / "journal.sqlite"
        self.work = self.root / "original"
        self.target = self.root / "candidate"
        self.workflow = self.root / "workflow.json"
        self.workflow.write_text(json.dumps({"name": "mapped-cli", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "value.json", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"], "params": {"path": "report.json"}},
        ]}), encoding="utf-8")
        self.environment = {**os.environ, "PYTHONPATH": str(REPOSITORY)}

    def cli(self, code, *args):
        result = subprocess.run([sys.executable, "-m", "checkpointflow", *map(str, args), "--db", str(self.db)],
                                cwd=self.root, env=self.environment, capture_output=True, text=True,
                                encoding="utf-8", timeout=25)
        self.assertEqual(result.returncode, code, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def start(self):
        self.cli(1, "run", self.workflow, "--workdir", self.work, "--run-id", "source")
        self.cli(0, "cancel", "source")
        shutil.copytree(self.work, self.target)
        self.workflow.unlink()
        return export_run(self.db, "source")

    def test_new_identity_selects_target_and_resumes_without_replaying_success(self):
        source = self.start()
        offline = self.root / "offline-original"
        self.assertTrue(self.work.resolve().is_relative_to(self.root))
        self.assertTrue(offline.absolute().is_relative_to(self.root))
        self.work.rename(offline)
        file = self.target / "value.json"
        before = file.read_bytes(), file.stat().st_mtime_ns
        created = self.cli(0, "fork", "source", "--run-id", "child", "--workdir", self.target)
        self.assertEqual(created["fork"]["mapping"]["target_workdir"], str(self.target))
        self.assertEqual(created["tasks"]["gate"]["attempts"], 1)
        self.assertFalse((self.target / "report.json").exists())
        report = self.cli(0, "lineage", "child", "--task", "gate", "--verify-starts")
        self.assertEqual(report["runs"][0]["task"]["local_starts"], 0)
        self.assertTrue(report["ok"])
        self.assertEqual(self.cli(0, "resume", "child", "--preflight", "--jobs", 2)["status"], "succeeded")
        self.assertEqual(self.cli(0, "attempts", "child", "--task", "gate")["attempts"][0]["attempt"], 2)
        self.assertEqual((file.read_bytes(), file.stat().st_mtime_ns), before)
        self.assertEqual(export_run(self.db, "source"), source)
        self.assertEqual(self.cli(0, "export", "child")["run"]["workdir"], str(self.target))
        self.assertFalse(self.work.exists())

    def test_drift_uses_preflight_error_exit_one_and_creates_no_identity(self):
        before = self.start()
        (self.target / "value.json").write_bytes(b"changed")
        raw = self.db.read_bytes()
        error = self.cli(1, "fork", "source", "--run-id", "child", "--workdir", self.target)
        self.assertEqual(error["type"], "ForkPreflightError")
        self.assertFalse(error["preflight"]["ok"])
        self.assertEqual(error["preflight"]["mapping"]["mode"], "preview")
        self.assertEqual(self.db.read_bytes(), raw)
        self.assertEqual(export_run(self.db, "source"), before)
        self.assertEqual(self.cli(2, "inspect", "child")["type"], "JournalError")

    def test_nonexistent_target_is_structured_configuration_error_without_creation(self):
        self.start()
        missing = self.root / "missing"
        error = self.cli(2, "fork", "source", "--run-id", "child", "--workdir", missing)
        self.assertEqual(error["type"], "WorkflowError")
        self.assertFalse(missing.exists())

    def test_omitted_workdir_keeps_v1_provenance_and_original_root(self):
        source = self.start()
        created = self.cli(0, "fork", "source", "--run-id", "child")
        self.assertNotIn("mapping", created["fork"])
        exported = self.cli(0, "export", "child")
        self.assertEqual(exported["run"]["workdir"], source["run"]["workdir"])
        self.assertEqual(exported["events"][-1]["payload"]["format_version"], 1)
        self.assertNotIn("mapping", self.cli(0, "lineage", "child")["runs"][0])
