"""Verify bounded retry behavior and exit codes in the CLI and offline archive."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


REPOSITORY = Path(__file__).resolve().parents[1]


class RetryCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, *arguments, command=None):
        command = [sys.executable, "-m", "checkpointflow"] if command is None else command
        return subprocess.run(
            [*command, *(str(value) for value in arguments)], cwd=self.root,
            env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )

    def assert_result(self, process, returncode=0):
        self.assertEqual(process.returncode, returncode, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def write_workflow(self, policy, name="workflow.json"):
        definition = self.root / name
        definition.write_text(json.dumps({"name": "retry-cli", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "input.json", "data": [1, 2]}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"], "retry": policy},
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
        ]}), encoding="utf-8")
        return definition

    def test_run_automatically_retries_and_returns_success_with_observable_history(self):
        definition = self.write_workflow({"max_attempts": 2})
        completed = self.assert_result(self.cli(
            "run", definition, "--db", self.database, "--workdir", self.workdir, "--run-id", "auto",
        ))
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["report"]["attempts"], 1)
        report = json.loads((self.workdir / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["gate"], {"attempt": 2, "recovered": True})
        events = self.assert_result(self.cli("events", "auto", "--db", self.database))["events"]
        scheduled = [event for event in events if event["kind"] == "task_retry_scheduled"]
        self.assertEqual(len(scheduled), 1)
        self.assertEqual(scheduled[0]["task_id"], "gate")
        self.assertEqual(scheduled[0]["payload"]["max_attempts"], 2)
        self.assertEqual(scheduled[0]["payload"]["next_attempt"], 2)
        self.assertEqual(scheduled[0]["payload"]["delay_seconds"], 0)
        self.assertTrue(self.assert_result(self.cli("check", "auto", "--db", self.database))["ok"])

    def test_exhausted_snapshot_stays_failed_on_resume_without_extra_attempts_or_events(self):
        definition = self.write_workflow({"max_attempts": 1})
        failed = self.assert_result(self.cli(
            "run", definition, "--db", self.database, "--workdir", self.workdir, "--run-id", "cap",
        ), 1)
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(failed["tasks"]["report"]["status"], "pending")
        definition.unlink()
        before = self.assert_result(self.cli("events", "cap", "--db", self.database))
        self.assertEqual([event["kind"] for event in before["events"]].count("task_retry_exhausted"), 1)
        for _ in range(2):
            self.assertEqual(self.assert_result(self.cli("resume", "cap", "--db", self.database), 1), failed)
        self.assertEqual(self.assert_result(self.cli("events", "cap", "--db", self.database)), before)
        self.assertFalse((self.workdir / "report.json").exists())

    def test_invalid_retry_policies_are_structured_errors_without_runtime_state(self):
        for policy in ({}, {"max_attempts": True}, {"max_attempts": 0},
                       {"max_attempts": 2, "delay_seconds": True},
                       {"max_attempts": 2, "delay_seconds": 61},
                       {"max_attempts": 2, "unknown": 1}):
            with self.subTest(policy=policy):
                definition = self.write_workflow(policy)
                process = self.cli("run", definition, "--db", self.database,
                                   "--workdir", self.workdir, "--run-id", "invalid")
                self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
                self.assertEqual(process.stdout, "")
                self.assertNotIn("Traceback", process.stderr)
                error = json.loads(process.stderr)
                self.assertEqual(error["type"], "WorkflowError")
                self.assertIn("retry", error["error"].lower())
                self.assertFalse(self.database.parent.exists())
                self.assertFalse(self.workdir.exists())
                self.assertEqual(list(self.root.iterdir()), [definition])

    def test_isolated_zipapp_preserves_retry_success_cap_and_snapshot_resume(self):
        source = self.root / "isolated-source"
        tools = source / "tools"
        tools.mkdir(parents=True)
        shutil.copytree(REPOSITORY / "checkpointflow", source / "checkpointflow",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        shutil.copyfile(REPOSITORY / "tools" / "build_zipapp.py", tools / "build_zipapp.py")
        built = subprocess.run(
            [sys.executable, "-I", "-S", str(tools / "build_zipapp.py")],
            cwd=source, capture_output=True, timeout=20,
        )
        self.assertEqual(built.returncode, 0, built.stderr or built.stdout)
        command = [sys.executable, "-I", "-S", str(source / "dist" / "checkpointflow.pyz")]
        for limit, run_id, expected_exit in ((2, "archive-auto", 0), (1, "archive-cap", 1)):
            with self.subTest(limit=limit):
                definition = self.write_workflow({"max_attempts": limit}, f"workflow-{limit}.json")
                result = self.assert_result(self.cli(
                    "run", definition, "--db", self.database, "--workdir", self.root / run_id,
                    "--run-id", run_id, command=command,
                ), expected_exit)
                self.assertEqual(result["tasks"]["gate"]["attempts"], limit)
                definition.unlink()
                self.assertEqual(self.assert_result(self.cli(
                    "resume", run_id, "--db", self.database, command=command,
                ), expected_exit), result)
                events = self.assert_result(self.cli(
                    "events", run_id, "--db", self.database, command=command,
                ))["events"]
                expected_kind = "task_retry_scheduled" if limit == 2 else "task_retry_exhausted"
                self.assertIn(expected_kind, [event["kind"] for event in events])


if __name__ == "__main__":
    unittest.main()
