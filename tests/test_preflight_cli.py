"""Exercise read-only fingerprint reports through the normal CLI entry point."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.journal import Journal
from checkpointflow.locking import run_lock


REPOSITORY = Path(__file__).resolve().parents[1]


class PreflightCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, *arguments):
        return subprocess.run(
            [sys.executable, "-m", "checkpointflow", *(str(value) for value in arguments),
             "--db", str(self.database)],
            cwd=self.root, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )

    def result(self, returncode, *arguments):
        process = self.cli(*arguments)
        self.assertEqual(process.returncode, returncode, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def persisted_state(self):
        with Journal(self.database, read_only=True) as journal:
            return journal.read_run_snapshot("demo"), journal.events("demo")

    def test_same_length_input_drift_is_reported_without_changing_the_failed_run(self):
        definition = self.root / "workflow.json"
        definition.write_text(json.dumps({"name": "input-drift", "tasks": [
            {"id": "digest", "op": "hash_file", "params": {"path": "input.txt"}},
            {"id": "gate", "op": "fail_once", "needs": ["digest"]},
            {"id": "report", "op": "collect", "needs": ["digest", "gate"],
             "params": {"path": "report.json"}},
        ]}), encoding="utf-8")
        self.workdir.mkdir()
        source = self.workdir / "input.txt"
        original, changed = b"original", b"modified"
        source.write_bytes(original)
        failed = self.result(1, "run", definition, "--run-id", "demo", "--workdir", self.workdir)
        self.assertEqual(failed["status"], "failed")
        definition.unlink()

        before = self.persisted_state()
        with run_lock(self.database, "demo"):
            matching = self.result(0, "preflight", "demo")
        self.assertTrue(matching["ok"])
        self.assertEqual(matching["summary"]["checked"], 1)
        self.assertEqual(matching["inputs"][0]["status"], "ok")

        source.write_bytes(changed)
        modified_at = source.stat().st_mtime_ns
        report = self.result(1, "preflight", "demo")
        self.assertFalse(report["ok"])
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["digest"], failed["digest"])
        self.assertEqual(report["summary"]["modified"], 1)
        self.assertEqual(report["artifacts"], [])
        observation, = report["inputs"]
        self.assertEqual(observation["task_id"], "digest")
        self.assertEqual(observation["declared_path"], "input.txt")
        self.assertEqual(observation["resolved_path"], "input.txt")
        self.assertEqual(observation["status"], "modified")
        self.assertEqual(observation["expected"], {"bytes": 8, "sha256": sha256(original).hexdigest()})
        self.assertEqual(observation["observed"], {"bytes": 8, "sha256": sha256(changed).hexdigest()})
        self.assertEqual(observation["dependents"], [
            {"task_id": "gate", "status": "failed"}, {"task_id": "report", "status": "pending"},
        ])

        check = self.result(0, "check", "demo")
        self.assertEqual(set(check), {"run_id", "status", "digest", "ok", "artifacts", "skipped", "summary"})
        self.assertEqual(check["summary"]["checked"], 0)
        self.assertEqual(self.persisted_state(), before)
        self.assertEqual(list(self.workdir.iterdir()), [source])
        self.assertEqual(source.read_bytes(), changed)
        self.assertEqual(source.stat().st_mtime_ns, modified_at)

    def test_no_successful_fingerprint_is_explicit_in_zero_exit_report(self):
        definition = self.root / "workflow.json"
        definition.write_text(json.dumps({"name": "unobserved", "tasks": [
            {"id": "digest", "op": "hash_file", "params": {"path": "missing.txt"}},
        ]}), encoding="utf-8")
        failed = self.result(1, "run", definition, "--run-id", "demo", "--workdir", self.workdir)
        self.assertEqual(failed["tasks"]["digest"]["status"], "failed")

        report = self.result(0, "preflight", "demo")

        self.assertTrue(report["ok"])
        self.assertEqual(report["summary"]["checked"], 0)
        self.assertEqual(report["summary"]["unobserved_inputs"], 1)
        self.assertEqual(report["inputs"], [])
        self.assertEqual(report["unobserved_inputs"], [{
            "task_id": "digest", "declared_path": "missing.txt", "status": "failed", "dependents": [],
        }])
        self.assertFalse((self.workdir / "missing.txt").exists())

    def test_missing_journal_reports_json_error_without_creating_state(self):
        process = self.cli("preflight", "demo")

        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        error = json.loads(process.stderr)
        self.assertEqual(error["type"], "WorkflowError")
        self.assertIn("journal", error["error"])
        self.assertEqual(list(self.root.iterdir()), [])
