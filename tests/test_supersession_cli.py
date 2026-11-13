"""Actual CLI preflight and resume preserve old reads across explicit overwrites."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.exporting import export_run


REPOSITORY = Path(__file__).resolve().parents[1]


class SupersessionCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.work = self.directory / "work"
        self.work.mkdir()
        self.source = self.work / "input.bin"
        self.source.write_bytes(b"before")
        self.database = self.directory / "journal.sqlite"
        self.definition = self.directory / "workflow.json"
        self.data = {"name": "supersession-cli", "tasks": [
            {"id": "reader", "op": "hash_file", "params": {"path": "input.bin", "superseded_by": "writer",
             "expected": {"bytes": 6, "sha256": sha256(b"before").hexdigest()}}},
            {"id": "writer", "op": "write_json", "needs": ["reader"], "params": {"path": "input.bin", "data": 42}},
            {"id": "gate", "op": "fail_once", "needs": ["writer"]},
            {"id": "report", "op": "collect", "needs": ["gate", "reader", "writer"], "params": {"path": "report.json"}},
        ]}
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"

    def save(self):
        self.definition.write_text(json.dumps(self.data), encoding="utf-8")

    def cli(self, expected, *args):
        arguments = list(map(str, args))
        if arguments[0] not in ("plan", "baseline"):
            arguments += ["--db", str(self.database)]
        result = subprocess.run([sys.executable, "-m", "checkpointflow", *arguments], cwd=self.directory,
                                env=self.environment, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, expected, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def start(self):
        self.save()
        return self.cli(1, "run", self.definition, "--workdir", self.work, "--run-id", "source", "--jobs", 2)

    def test_verified_overwrite_allows_guarded_resume_with_original_records(self):
        failed = self.start()
        self.definition.unlink()
        before = export_run(self.database, "source")
        metadata = self.source.read_bytes(), self.source.stat().st_mtime_ns
        report = self.cli(0, "preflight", "source")
        self.assertEqual(report["inputs"][0]["status"], "superseded")
        self.assertEqual(report["summary"]["superseded"], 1)
        self.assertEqual(report["inputs"][0]["supersession"]["task_id"], "writer")
        self.assertEqual(export_run(self.database, "source"), before)
        self.assertTrue(self.cli(0, "check", "source")["ok"])
        succeeded = self.cli(0, "resume", "source", "--preflight", "--jobs", 2)
        self.assertEqual(succeeded["tasks"]["reader"], failed["tasks"]["reader"])
        self.assertEqual(succeeded["tasks"]["writer"], failed["tasks"]["writer"])
        self.assertEqual(succeeded["tasks"]["gate"]["attempts"], 2)
        self.assertEqual((self.source.read_bytes(), self.source.stat().st_mtime_ns), metadata)
        exported = self.cli(0, "export", "source")
        self.assertEqual(exported["format_version"], 1)
        self.assertEqual(set(exported["tasks"]["reader"]), {"status", "attempts", "result", "error"})

    def test_unannotated_workflow_keeps_conservative_report_and_default_resume(self):
        del self.data["tasks"][0]["params"]["superseded_by"]
        failed = self.start()
        report = self.cli(1, "preflight", "source")
        self.assertEqual(report["inputs"][0]["status"], "modified")
        self.assertNotIn("superseded", report["summary"])
        self.assertNotIn("supersession", report["inputs"][0])
        before = export_run(self.database, "source")
        self.assertEqual(self.cli(1, "resume", "source", "--preflight")["type"], "ResumePreflightError")
        self.assertEqual(export_run(self.database, "source"), before)
        ordinary = self.cli(0, "resume", "source")
        self.assertEqual(ordinary["tasks"]["reader"], failed["tasks"]["reader"])

    def test_current_output_drift_refuses_without_budget_then_restoration_passes(self):
        failed = self.start()
        produced = self.source.read_bytes()
        self.source.write_bytes(b"drift")
        before = export_run(self.database, "source")
        error = self.cli(1, "resume", "source", "--preflight")
        self.assertEqual(error["type"], "ResumePreflightError")
        self.assertNotEqual(error["preflight"]["inputs"][0]["status"], "superseded")
        self.assertEqual(export_run(self.database, "source"), before)
        self.source.write_bytes(produced)
        succeeded = self.cli(0, "resume", "source", "--preflight")
        self.assertEqual(succeeded["tasks"]["reader"], failed["tasks"]["reader"])
        self.assertEqual(succeeded["tasks"]["writer"], failed["tasks"]["writer"])

    def test_invalid_relations_fail_plan_and_run_before_runtime_state(self):
        original = json.loads(json.dumps(self.data))
        for problem in ("missing", "wrong_operation", "unordered", "wrong_path"):
            self.data = json.loads(json.dumps(original))
            if problem == "missing":
                self.data["tasks"][0]["params"]["superseded_by"] = "absent"
            elif problem == "wrong_operation":
                self.data["tasks"][0]["params"]["superseded_by"] = "gate"
            elif problem == "unordered":
                self.data["tasks"][1]["needs"] = []
            else:
                self.data["tasks"][1]["params"]["path"] = "other.bin"
            self.save()
            with self.subTest(problem=problem):
                self.assertEqual(self.cli(2, "plan", self.definition, "--workdir", self.work)["type"], "WorkflowError")
                self.assertEqual(self.cli(2, "run", self.definition, "--workdir", self.work, "--run-id", "invalid")["type"], "WorkflowError")
                self.assertFalse(self.database.exists())
