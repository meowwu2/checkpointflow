"""Explicit baselines work through the actual command-line entry point."""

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


class DeclaredInputCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.database = self.directory / "journal.sqlite"
        self.work = self.directory / "work"
        self.work.mkdir()
        self.source = self.work / "input.bin"
        self.source.write_bytes(b"before")
        self.definition = self.directory / "workflow.json"
        self.expected = {"bytes": 6, "sha256": sha256(b"before").hexdigest()}
        self.workflow = {"name": "declared-cli", "tasks": [
            {"id": "gate", "op": "fail_once"},
            {"id": "reader", "op": "hash_file", "needs": ["gate"],
             "params": {"path": "input.bin", "expected": self.expected}},
        ]}
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"

    def save(self):
        self.definition.write_text(json.dumps(self.workflow), encoding="utf-8")

    def cli(self, expected, *args):
        arguments = list(map(str, args))
        if arguments[0] != "plan":
            arguments.extend(("--db", str(self.database)))
        result = subprocess.run([sys.executable, "-m", "checkpointflow", *arguments], cwd=self.directory,
                                env=self.environment, capture_output=True, encoding="utf-8", timeout=20)
        self.assertEqual(result.returncode, expected, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def test_pending_baseline_probe_refusal_and_restoration_without_definition(self):
        self.save()
        self.cli(1, "run", self.definition, "--run-id", "source", "--workdir", self.work)
        self.definition.unlink()
        matching = self.cli(0, "preflight", "source")
        self.assertEqual(matching["declared_inputs"][0]["source"], "definition")
        self.assertEqual(matching["summary"]["unobserved_inputs"], 1)
        before = export_run(self.database, "source")
        self.source.write_bytes(b"after!")
        changed = self.cli(1, "preflight", "source")
        self.assertEqual(changed["declared_inputs"][0]["status"], "modified")
        refused = self.cli(1, "resume", "source", "--preflight")
        self.assertEqual(refused["type"], "ResumePreflightError")
        self.assertFalse(refused["preflight"]["ok"])
        self.assertEqual(export_run(self.database, "source"), before)
        self.source.write_bytes(b"before")
        success = self.cli(0, "resume", "source", "--preflight", "--jobs", 2)
        self.assertEqual((success["tasks"]["gate"]["attempts"], success["tasks"]["reader"]["attempts"]), (2, 1))
        historical = self.cli(0, "preflight", "source")
        self.assertEqual(historical["declared_inputs"], [])
        self.assertEqual(historical["inputs"][0]["declared_expected"], self.expected)

    def test_ordinary_execution_enforces_pinned_expected_and_saves_only_real_success(self):
        self.workflow["tasks"] = [self.workflow["tasks"][1]]
        self.workflow["tasks"][0]["needs"] = []
        self.workflow["tasks"][0]["retry"] = {"max_attempts": 3}
        self.save()
        self.source.write_bytes(b"after!")
        failed = self.cli(1, "run", self.definition, "--run-id", "source", "--workdir", self.work, "--jobs", 2)
        self.assertEqual(failed["tasks"]["reader"]["attempts"], 1)
        self.assertIsNone(failed["tasks"]["reader"]["result"])
        exported = export_run(self.database, "source")
        self.assertEqual(exported["run"]["workflow"]["tasks"][0]["params"]["expected"], self.expected)
        self.definition.unlink()
        self.source.write_bytes(b"before")
        succeeded = self.cli(0, "resume", "source")
        self.assertEqual(succeeded["tasks"]["reader"]["attempts"], 2)
        self.assertEqual(succeeded["tasks"]["reader"]["result"], {"path": "input.bin", **self.expected})
        events = self.cli(0, "events", "source")["events"]
        self.assertEqual(sum(event["kind"] == "task_succeeded" for event in events), 1)

    def test_invalid_declaration_is_rejected_by_plan_and_run_before_new_state(self):
        self.workflow["tasks"][1]["params"]["expected"] = {**self.expected, "bytes": True}
        self.save()
        missing_work = self.directory / "not-created"
        error = self.cli(2, "plan", self.definition, "--workdir", missing_work)
        self.assertEqual(error["type"], "WorkflowError")
        error = self.cli(2, "run", self.definition, "--run-id", "invalid", "--workdir", missing_work)
        self.assertEqual(error["type"], "WorkflowError")
        self.assertFalse(self.database.exists())
        self.assertFalse(missing_work.exists())
