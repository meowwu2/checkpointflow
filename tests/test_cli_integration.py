"""Exercise the real process entry point and offline distribution archive."""

from contextlib import closing
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest


REPOSITORY = Path(__file__).resolve().parents[1]
RECOVERY_WORKFLOW = REPOSITORY / "examples" / "recovery.json"


class CliIntegrationTest(unittest.TestCase):
    def setUp(self):
        temp_root = REPOSITORY / ".local" / "test-temp"
        temp_root.mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=temp_root)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, *arguments):
        return subprocess.run(
            [sys.executable, "-m", "checkpointflow", *(str(value) for value in arguments)],
            cwd=self.root, env=self.environment, capture_output=True, text=True,
            encoding="utf-8", timeout=20,
        )

    def assert_result(self, process, returncode):
        self.assertEqual(process.returncode, returncode, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def assert_error(self, process, error_type=None):
        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        error = json.loads(process.stderr)
        self.assertTrue(error["error"])
        self.assertTrue(error["type"])
        if error_type is not None:
            self.assertEqual(error["type"], error_type)
        return error

    def start_recovery(self, run_id="cli", definition=RECOVERY_WORKFLOW):
        return self.assert_result(
            self.cli("run", definition, "--run-id", run_id,
                     "--db", self.database, "--workdir", self.workdir), 1,
        )

    def test_plan_is_stable_and_does_not_create_runtime_state(self):
        definition = {
            "name": "independent-branches",
            "tasks": [
                {"id": "zeta", "op": "write_json", "params": {"path": "z.json", "data": 2}},
                {"id": "join", "op": "collect", "needs": ["zeta", "alpha"],
                 "params": {"path": "report.json"}},
                {"id": "alpha", "op": "write_json", "params": {"path": "a.json", "data": 1}},
            ],
        }
        path = self.root / "workflow.json"
        path.write_text(json.dumps(definition), encoding="utf-8")
        first = self.assert_result(self.cli("plan", path), 0)
        definition["tasks"].reverse()
        definition["tasks"][1]["needs"].reverse()
        path.write_text(json.dumps(definition), encoding="utf-8")
        second = self.assert_result(self.cli("plan", path), 0)
        self.assertEqual(first, second)
        self.assertEqual(first["order"], ["alpha", "zeta", "join"])
        self.assertEqual(len(first["digest"]), 64)
        self.assertEqual({entry.name for entry in self.root.iterdir()}, {"workflow.json"})

    def test_run_inspect_resume_and_events_across_processes(self):
        failed = self.start_recovery()
        self.assertEqual(failed["run_id"], "cli")
        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed["tasks"]["prepare"]["status"], "succeeded")
        self.assertEqual(failed["tasks"]["gate"]["status"], "failed")
        self.assertEqual(failed["tasks"]["digest"]["status"], "pending")
        inspected = self.assert_result(self.cli("inspect", "cli", "--db", self.database), 0)
        self.assertEqual(inspected, failed)
        source = self.workdir / "data" / "source.json"
        modified_at = source.stat().st_mtime_ns
        completed = self.assert_result(self.cli("resume", "cli", "--db", self.database), 0)
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["digest"], failed["digest"])
        self.assertEqual(completed["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(source.stat().st_mtime_ns, modified_at)
        report = json.loads((self.workdir / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["prepare"]["sha256"], report["digest"]["sha256"])
        event_result = self.assert_result(self.cli("events", "cli", "--db", self.database), 0)
        self.assertEqual(event_result["run_id"], "cli")
        events = event_result["events"]
        self.assertEqual(
            [(event["kind"], event["task_id"]) for event in events],
            [("run_created", None), ("task_started", "prepare"), ("task_succeeded", "prepare"),
             ("task_started", "gate"), ("task_failed", "gate"), ("run_failed", None),
             ("task_started", "gate"), ("task_succeeded", "gate"),
             ("task_started", "digest"), ("task_succeeded", "digest"),
             ("task_started", "report"), ("task_succeeded", "report"), ("run_succeeded", None)],
        )
        sequences = [event["seq"] for event in events]
        self.assertEqual(sequences, sorted(set(sequences)))
        for event in events:
            self.assertIsNotNone(datetime.fromisoformat(event["created_at"]).tzinfo)
        self.assert_result(self.cli("resume", "cli", "--db", self.database), 0)
        self.assertEqual(
            self.assert_result(self.cli("events", "cli", "--db", self.database), 0), event_result,
        )

    def test_plan_rejects_unsupported_or_misconfigured_operations(self):
        path = self.root / "workflow.json"
        for task in (
            {"id": "unsafe", "op": "shell"},
            {"id": "missing", "op": "write_json", "params": {"data": 1}},
            {"id": "escape", "op": "collect", "params": {"path": "../escape.json"}},
        ):
            with self.subTest(task=task):
                path.write_text(json.dumps({"name": "invalid", "tasks": [task]}), encoding="utf-8")
                self.assert_error(self.cli("plan", path), "WorkflowError")
                self.assertEqual({entry.name for entry in self.root.iterdir()}, {"workflow.json"})

    def test_resume_uses_snapshot_after_original_definition_is_deleted(self):
        definition = self.root / "copied-workflow.json"
        shutil.copyfile(RECOVERY_WORKFLOW, definition)
        self.start_recovery(definition=definition)
        definition.unlink()
        result = self.assert_result(self.cli("resume", "cli", "--db", self.database), 0)
        self.assertEqual(result["status"], "succeeded")

    def test_bad_json_is_a_structured_error_without_runtime_side_effects(self):
        definition = self.root / "bad.json"
        definition.write_text('{"name":', encoding="utf-8")
        error = self.assert_error(self.cli("plan", definition), "WorkflowError")
        self.assertIn("invalid JSON", error["error"])
        self.assertIn("bad.json:1:", error["error"])
        self.assertEqual({entry.name for entry in self.root.iterdir()}, {"bad.json"})

    def test_unknown_run_and_missing_database_are_structured_errors(self):
        for command in ("resume", "inspect", "events"):
            with self.subTest(command=command, database="missing"):
                self.assert_error(self.cli(command, "unknown", "--db", self.database), "WorkflowError")
                self.assertFalse(self.database.exists())
        self.start_recovery()
        for command in ("resume", "inspect", "events"):
            with self.subTest(command=command, database="existing"):
                error = self.assert_error(self.cli(command, "unknown", "--db", self.database), "JournalError")
                self.assertIn("Unknown run", error["error"])

    def test_tampered_workflow_fingerprint_rejects_resume_without_task_execution(self):
        failed = self.start_recovery()
        before = self.assert_result(self.cli("events", "cli", "--db", self.database), 0)
        with closing(sqlite3.connect(self.database)) as connection:
            stored = connection.execute("SELECT workflow_json FROM runs WHERE id = 'cli'").fetchone()[0]
            snapshot = json.loads(stored)
            snapshot["workflow"]["name"] = "tampered-definition"
            connection.execute("UPDATE runs SET workflow_json = ? WHERE id = 'cli'", (json.dumps(snapshot),))
            connection.commit()
        error = self.assert_error(self.cli("resume", "cli", "--db", self.database), "WorkflowError")
        self.assertIn("fingerprint", error["error"])
        self.assertEqual(self.assert_result(self.cli("events", "cli", "--db", self.database), 0), before)
        self.assertEqual(self.assert_result(self.cli("inspect", "cli", "--db", self.database), 0), failed)
        self.assertFalse((self.workdir / "report.json").exists())

    def test_malformed_snapshots_are_structured_errors_without_execution(self):
        self.start_recovery()
        before = self.assert_result(self.cli("events", "cli", "--db", self.database), 0)
        workflow = json.loads(RECOVERY_WORKFLOW.read_text(encoding="utf-8"))
        for stored in (
            "{", "[]", "{}",
            json.dumps({"workflow": workflow, "workdir": None}),
            json.dumps({"workflow": workflow, "workdir": "relative/path"}),
        ):
            with self.subTest(snapshot=stored):
                with closing(sqlite3.connect(self.database)) as connection:
                    connection.execute("UPDATE runs SET workflow_json = ? WHERE id = 'cli'", (stored,))
                    connection.commit()
                self.assert_error(self.cli("resume", "cli", "--db", self.database), "WorkflowError")
                self.assertEqual(
                    self.assert_result(self.cli("events", "cli", "--db", self.database), 0), before,
                )
        self.assertFalse((self.workdir / "report.json").exists())

    def test_offline_builder_produces_an_independent_runnable_zipapp(self):
        # Build a private copy so this test never races with a developer's dist/ archive.
        source = self.root / "isolated-source"
        tools = source / "tools"
        tools.mkdir(parents=True)
        shutil.copytree(
            REPOSITORY / "checkpointflow", source / "checkpointflow",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
        shutil.copyfile(REPOSITORY / "tools" / "build_zipapp.py", tools / "build_zipapp.py")
        built = subprocess.run(
            [sys.executable, "-I", "-S", str(tools / "build_zipapp.py")], cwd=source,
            capture_output=True, timeout=20,
        )
        self.assertEqual(built.returncode, 0, built.stderr)
        archive = source / "dist" / "checkpointflow.pyz"
        self.assertTrue(archive.is_file())
        # Isolated Python ignores PYTHONPATH and site packages; package code comes from the archive.
        command = [sys.executable, "-I", "-S", str(archive)]
        planned = subprocess.run(
            [*command, "plan", str(RECOVERY_WORKFLOW)], cwd=self.root,
            capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertEqual(self.assert_result(planned, 0)["order"], ["prepare", "gate", "digest", "report"])
        for verb, arguments, exit_code in (
            ("run", [str(RECOVERY_WORKFLOW), "--run-id", "archive", "--db", str(self.database),
                     "--workdir", str(self.workdir)], 1),
            ("resume", ["archive", "--db", str(self.database)], 0),
        ):
            result = subprocess.run(
                [*command, verb, *arguments], cwd=self.root,
                capture_output=True, text=True, encoding="utf-8", timeout=20,
            )
            self.assert_result(result, exit_code)
        self.assertTrue((self.workdir / "report.json").is_file())
        checked = subprocess.run(
            [*command, "check", "archive", "--db", str(self.database)], cwd=self.root,
            capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        report = self.assert_result(checked, 0)
        self.assertTrue(report["ok"])
        self.assertEqual(report["summary"]["checked"], 2)
        destination = self.root / "archive-backup.sqlite"
        backed_up = subprocess.run(
            [*command, "backup", "--db", str(self.database), "--output", str(destination)],
            cwd=self.root, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertTrue(self.assert_result(backed_up, 0)["bytes"])
        checked_copy = subprocess.run(
            [*command, "check", "archive", "--db", str(destination)], cwd=self.root,
            capture_output=True, text=True, encoding="utf-8", timeout=20,
        )
        self.assertTrue(self.assert_result(checked_copy, 0)["ok"])


if __name__ == "__main__":
    unittest.main()
