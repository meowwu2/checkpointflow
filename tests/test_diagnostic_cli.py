"""Exercise read-only blocker diagnosis through independent CLI processes."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

from checkpointflow.journal import Journal, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA
from checkpointflow.locking import run_lock
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]


class DiagnosticCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "diagnostic-run"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["CHECKPOINTFLOW_DIAGNOSTIC_SECRET"] = "private-environment-value"

    def cli(self, *arguments, command=None):
        command = [sys.executable, "-m", "checkpointflow"] if command is None else command
        return subprocess.run(
            [*command, *(str(value) for value in arguments)], cwd=self.root,
            env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )

    def diagnose(self, *, command=None, database=None, run_id=None):
        return self.cli("diagnose", self.run_id if run_id is None else run_id,
                        "--db", self.database if database is None else database, command=command)

    def assert_result(self, process, returncode=0):
        self.assertEqual(process.returncode, returncode, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def assert_error(self, process):
        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        document = json.loads(process.stderr)
        self.assertTrue(document["error"])
        return document

    def definition(self, *, retry=None):
        gate = {"id": "gate", "op": "fail_once", "needs": ["prepare"]}
        if retry is not None:
            gate["retry"] = retry
        return {"name": "blocker-diagnostics", "tasks": [
            {"id": "prepare", "op": "write_json",
             "params": {"path": "input.json", "data": {"private": "result-value"}}},
            gate,
            {"id": "report", "op": "collect", "needs": ["gate", "prepare"],
             "params": {"path": "report.json"}},
        ]}

    def initialize(self, *, retry=None):
        workflow = parse_workflow(self.definition(retry=retry))
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), snapshot,
                                   tuple(task.id for task in workflow.tasks))
        return workflow

    def record(self):
        with Journal(self.database, read_only=True) as journal:
            return journal.read_run_record(self.run_id)

    def start_failed_example(self):
        path = self.root / "workflow.json"
        path.write_text(json.dumps(self.definition()), encoding="utf-8")
        self.assert_result(self.cli("run", path, "--db", self.database,
                                    "--workdir", self.workdir, "--run-id", self.run_id), 1)
        return path

    def test_failed_example_explains_dependencies_then_resume_reports_completed(self):
        definition = self.start_failed_example()
        before = self.record()
        artifact = self.workdir / "input.json"
        artifact_before = artifact.read_bytes(), artifact.stat().st_mtime_ns
        definition.unlink()

        process = self.diagnose()
        document = self.assert_result(process)

        self.assertEqual(document["status"], "failed")
        self.assertEqual(document["counts"]["total"], 3)
        self.assertEqual(document["counts"]["started_attempts"], 2)
        self.assertEqual(document["tasks"]["prepare"]["reason"], "completed")
        self.assertEqual(document["tasks"]["gate"]["reason"], "failed_attempt")
        self.assertEqual(document["tasks"]["report"]["reason"], "dependencies")
        self.assertEqual(document["tasks"]["report"]["blocked_by"], ["gate"])
        self.assertIsNone(document["tasks"]["gate"]["max_attempts"])
        self.assertIsNone(document["tasks"]["gate"]["remaining_attempts"])
        self.assertGreaterEqual(document["evaluated_at"], 0)
        self.assertNotIn("result-value", process.stdout)
        self.assertNotIn("private-environment-value", process.stdout)
        self.assertNotIn(str(self.workdir), process.stdout)
        self.assertEqual(self.record(), before)
        self.assertEqual((artifact.read_bytes(), artifact.stat().st_mtime_ns), artifact_before)

        self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        completed = self.assert_result(self.diagnose())
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["counts"]["by_reason"]["completed"], 3)
        self.assertTrue(all(task["reason"] == "completed" for task in completed["tasks"].values()))
        self.assertEqual(completed["tasks"]["prepare"]["attempts"], 1)

    def test_pending_cancellation_keeps_claimed_task_visible_without_owning_run_lock(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "prepare")
            journal.request_cancel(self.run_id)
        before = self.record()
        with run_lock(self.database, self.run_id):
            pending = self.assert_result(self.diagnose())
        self.assertTrue(pending["cancel_requested"])
        self.assertEqual(pending["tasks"]["prepare"]["reason"], "recorded_running")
        self.assertEqual(pending["tasks"]["gate"]["reason"], "cancel_requested")
        self.assertEqual(pending["tasks"]["gate"]["blocked_by"], ["prepare"])
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.record(), before)

        with Journal(self.database) as journal:
            journal.fail_task(self.run_id, "prepare", "settled after request")
            journal.acknowledge_cancel(self.run_id)
        cancelled_record = self.record()
        cancelled = self.assert_result(self.diagnose())
        self.assertEqual(cancelled["status"], "cancelled")
        self.assertTrue(all(task["reason"] == "run_cancelled" for task in cancelled["tasks"].values()))
        self.assertEqual(cancelled["tasks"]["prepare"]["error"], "settled after request")
        self.assertEqual(self.record(), cancelled_record)

    def test_persisted_deadline_changes_explanation_without_retries_or_sleeping(self):
        self.initialize(retry={"max_attempts": 3, "delay_seconds": 60})
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "prepare")
            journal.succeed_task(self.run_id, "prepare", {"kept": True})
            journal.start_task(self.run_id, "gate")
            journal.fail_task(self.run_id, "gate", "temporarily busy")
            journal.schedule_retry(self.run_id, "gate", max_attempts=3,
                                   delay_seconds=60, error_type="BusyError", not_before=time.time() + 50)
        before = self.record()

        waiting = self.assert_result(self.diagnose())

        self.assertEqual(waiting["tasks"]["gate"]["reason"], "retry_wait")
        self.assertGreater(waiting["tasks"]["gate"]["wait_seconds"], 0)
        self.assertEqual(waiting["tasks"]["gate"]["remaining_attempts"], 2)
        self.assertEqual(self.record(), before)
        with Journal(self.database) as journal:
            journal._db().execute("UPDATE tasks SET retry_not_before = ? WHERE run_id = ? AND task_id = 'gate'",
                                  (time.time() - 10, self.run_id))
        expired = self.assert_result(self.diagnose())
        self.assertEqual(expired["tasks"]["gate"]["reason"], "ready")
        self.assertEqual(expired["tasks"]["gate"]["wait_seconds"], 0)
        self.assertEqual(expired["tasks"]["gate"]["attempts"], 1)
        self.assertFalse(self.workdir.exists())

    def test_interrupted_final_attempt_reports_exhaustion_without_recovering_it(self):
        self.initialize(retry={"max_attempts": 1})
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "prepare")
            journal.succeed_task(self.run_id, "prepare", {})
            journal.start_task(self.run_id, "gate")
            journal.recover_interrupted(self.run_id)
        before = self.record()

        document = self.assert_result(self.diagnose())

        self.assertEqual(document["tasks"]["gate"]["status"], "pending")
        self.assertEqual(document["tasks"]["gate"]["reason"], "retry_exhausted")
        self.assertEqual(document["tasks"]["gate"]["remaining_attempts"], 0)
        self.assertEqual(document["tasks"]["report"]["blocked_by"], ["gate"])
        self.assertEqual(self.record(), before)

    def test_unrelated_bad_results_and_event_payloads_are_not_loaded_or_repaired(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "prepare")
            journal.succeed_task(self.run_id, "prepare", {"secret": "must-not-be-output"})
            journal._db().execute("UPDATE tasks SET result_json = '{' WHERE run_id = ?", (self.run_id,))
            journal._db().execute("UPDATE events SET payload_json = '{' WHERE run_id = ?", (self.run_id,))
        before_bytes = self.database.read_bytes()

        process = self.diagnose()
        document = self.assert_result(process)

        self.assertEqual(document["tasks"]["prepare"]["reason"], "completed")
        self.assertEqual(document["tasks"]["gate"]["reason"], "ready")
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.database.read_bytes(), before_bytes)
        self.assertTrue(all("result" not in task for task in document["tasks"].values()))

    def test_missing_database_and_unknown_run_fail_without_creating_state(self):
        self.assert_error(self.diagnose())
        self.assertEqual(list(self.root.iterdir()), [])
        self.initialize()
        before = self.record()
        self.assert_error(self.diagnose(run_id="missing"))
        self.assertEqual(self.record(), before)

    def test_invalid_snapshot_and_checkpoint_identity_return_structured_errors(self):
        self.initialize()
        with Journal(self.database) as journal:
            saved = journal.get_run(self.run_id)["workflow_json"]
            journal._db().execute("UPDATE runs SET workflow_json = '{' WHERE id = ?", (self.run_id,))
        self.assert_error(self.diagnose())
        with Journal(self.database) as journal:
            journal._db().execute("UPDATE runs SET workflow_json = ? WHERE id = ?", (saved, self.run_id))
            journal._db().execute("DELETE FROM tasks WHERE run_id = ? AND task_id = 'report'", (self.run_id,))
        error = self.assert_error(self.diagnose())
        self.assertIn("checkpoints", error["error"])

    def test_real_legacy_schemas_are_diagnosed_without_upgrading_or_touching_results(self):
        workflow = parse_workflow(self.definition(retry={"max_attempts": 2, "delay_seconds": 60}))
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        for version in (1, 2, 3):
            with self.subTest(version=version):
                path = self.root / f"v{version}.sqlite"
                with closing(sqlite3.connect(path)) as connection:
                    for index, statement in enumerate(_SCHEMA):
                        connection.execute(_RUNS_V3 if version == 3 and index == 0 else statement)
                    if version >= 2:
                        connection.execute(_ADD_RETRY_DEADLINE)
                    connection.execute(f"PRAGMA user_version = {version}")
                    connection.execute("INSERT INTO runs (id, workflow_digest, workflow_json, status) "
                                       "VALUES (?, ?, ?, 'failed')",
                                       (self.run_id, workflow_digest(workflow), snapshot))
                    for position, task_id in enumerate(("prepare", "gate", "report")):
                        status = "succeeded" if task_id == "prepare" else "failed" if task_id == "gate" else "pending"
                        connection.execute("INSERT INTO tasks (run_id, task_id, position, status, attempts, result_json, error) "
                                           "VALUES (?, ?, ?, ?, ?, '{', ?)",
                                           (self.run_id, task_id, position, status, 0 if task_id == "report" else 1,
                                            "previous failure" if task_id == "gate" else None))
                    connection.execute("INSERT INTO events (run_id, kind, payload_json, created_at) "
                                       "VALUES (?, 'fixture', '{', 'fixed')", (self.run_id,))
                    connection.commit()
                before = path.read_bytes()
                document = self.assert_result(self.diagnose(database=path))
                self.assertEqual(document["tasks"]["prepare"]["reason"], "completed")
                self.assertEqual(document["tasks"]["gate"]["reason"], "failed_attempt")
                self.assertIsNone(document["tasks"]["gate"]["retry_not_before"])
                self.assertEqual(path.read_bytes(), before)
                with closing(sqlite3.connect(path)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], version)

    def test_isolated_archive_diagnoses_outside_repository_without_artifacts(self):
        self.initialize()
        source = self.root / "offline-source"
        tools = source / "tools"
        tools.mkdir(parents=True)
        shutil.copytree(REPOSITORY / "checkpointflow", source / "checkpointflow",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        shutil.copyfile(REPOSITORY / "tools" / "build_zipapp.py", tools / "build_zipapp.py")
        built = subprocess.run([sys.executable, "-I", "-S", str(tools / "build_zipapp.py")],
                               cwd=source, capture_output=True, timeout=20)
        self.assertEqual(built.returncode, 0, built.stderr or built.stdout)
        command = [sys.executable, "-I", "-S", str(source / "dist" / "checkpointflow.pyz")]

        document = self.assert_result(self.diagnose(command=command))

        self.assertEqual(document["status"], "running")
        self.assertEqual(document["tasks"]["prepare"]["reason"], "ready")
        self.assertEqual(document["tasks"]["report"]["blocked_by"], ["gate", "prepare"])
        self.assertFalse(self.workdir.exists())


if __name__ == "__main__":
    unittest.main()
