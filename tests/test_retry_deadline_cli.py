"""Real legacy journals and durable retry deadlines through isolated processes."""

from contextlib import closing
from hashlib import sha256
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

from checkpointflow.journal import Journal, _SCHEMA
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]
CHECKPOINT_FIELDS = {"status", "attempts", "result", "error"}


class RetryDeadlineCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "deadline-cli"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, *arguments, command=None):
        command = [sys.executable, "-m", "checkpointflow"] if command is None else command
        return subprocess.run(
            [*command, *(str(value) for value in arguments)], cwd=self.root,
            env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=10,
        )

    def assert_result(self, process, returncode=0):
        self.assertEqual(process.returncode, returncode, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def assert_error(self, process):
        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        result = json.loads(process.stderr)
        self.assertTrue(result["error"])
        return result

    def workflow(self, policy=None):
        gate = {"id": "gate", "op": "fail_once", "needs": ["prepare"]}
        if policy is not None:
            gate["retry"] = policy
        return parse_workflow({"name": "durable-retry-deadline", "tasks": [
            {"id": "prepare", "op": "write_json",
             "params": {"path": "input.json", "data": {"value": "preserved"}}},
            gate,
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
        ]})

    def legacy_journal(self, policy=None, *, database=None, workdir=None, run_id=None):
        """Seed actual v1 tables, rather than relabeling a current-schema journal."""
        database = self.database if database is None else database
        workdir = self.workdir if workdir is None else workdir
        run_id = self.run_id if run_id is None else run_id
        workflow = self.workflow(policy)
        database.parent.mkdir(parents=True, exist_ok=True)
        workdir.mkdir(parents=True, exist_ok=True)
        content = (json.dumps({"value": "preserved"}, sort_keys=True, indent=2) + "\n").encode()
        (workdir / "input.json").write_bytes(content)
        prepared = {"path": "input.json", "bytes": len(content), "sha256": sha256(content).hexdigest()}
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)), "workdir": str(workdir)})
        with closing(sqlite3.connect(database)) as connection:
            for statement in _SCHEMA:
                connection.execute(statement)
            columns = [row[1] for row in connection.execute("PRAGMA table_info(tasks)")]
            self.assertNotIn("retry_not_before", columns)
            connection.execute("PRAGMA user_version = 1")
            connection.execute("INSERT INTO runs VALUES (?, ?, ?, 'failed')",
                               (run_id, workflow_digest(workflow), snapshot))
            connection.executemany(
                "INSERT INTO tasks (run_id, task_id, position, status, attempts, result_json, error) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                [(run_id, "prepare", 0, "succeeded", 1, json.dumps(prepared), None),
                 (run_id, "gate", 1, "failed", 1, None, "RetryableOperationError: interrupted old execution"),
                 (run_id, "report", 2, "pending", 0, None, None)],
            )
            events = [
                ("run_created", None, {"digest": workflow_digest(workflow)}),
                ("task_started", "prepare", {"attempt": 1}),
                ("task_succeeded", "prepare", {"result": prepared}),
                ("task_started", "gate", {"attempt": 1}),
                ("task_failed", "gate", {"error": "RetryableOperationError: interrupted old execution"}),
                ("run_failed", None, None),
            ]
            connection.executemany(
                "INSERT INTO events (run_id, kind, task_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                [(run_id, kind, task_id, json.dumps(payload), "2026-10-28T13:00:00+00:00")
                 for kind, task_id, payload in events],
            )
            connection.commit()
        return workflow, prepared

    def raw_snapshot(self, database=None):
        database = self.database if database is None else database
        with closing(sqlite3.connect(database)) as connection:
            return {
                "version": connection.execute("PRAGMA user_version").fetchone()[0],
                "schema": connection.execute(
                    "SELECT type, name, sql FROM sqlite_master ORDER BY type, name"
                ).fetchall(),
                "columns": [row[1] for row in connection.execute("PRAGMA table_info(tasks)")],
                "runs": connection.execute("SELECT * FROM runs ORDER BY id").fetchall(),
                "tasks": connection.execute("SELECT * FROM tasks ORDER BY run_id, position").fetchall(),
                "events": connection.execute("SELECT * FROM events ORDER BY seq").fetchall(),
            }

    def set_deadline(self, deadline, *, database=None, run_id=None):
        database = self.database if database is None else database
        run_id = self.run_id if run_id is None else run_id
        with closing(sqlite3.connect(database)) as connection:
            connection.execute("UPDATE tasks SET retry_not_before = ? WHERE run_id = ? AND task_id = 'gate'",
                               (deadline, run_id))
            connection.commit()

    def deadlines(self, database=None):
        database = self.database if database is None else database
        with closing(sqlite3.connect(database)) as connection:
            return dict(connection.execute("SELECT task_id, retry_not_before FROM tasks"))

    def interrupted_wait(self):
        definition = self.root / "workflow.json"
        definition.write_text(canonical_json(self.workflow({"max_attempts": 3, "delay_seconds": 60})),
                              encoding="utf-8")
        script = """
import os, sys
import checkpointflow.runner as runner
from checkpointflow.model import load_workflow
def stop_after_committed_schedule(seconds):
    os._exit(96)
runner.time.sleep = stop_after_committed_schedule
runner.run_workflow(load_workflow(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4])
"""
        started_at = time.time()
        process = subprocess.run(
            [sys.executable, "-c", script, str(definition), str(self.database),
             str(self.workdir), self.run_id], cwd=self.root, env=self.environment,
            capture_output=True, text=True, encoding="utf-8", timeout=10,
        )
        finished_at = time.time()
        self.assertEqual(process.returncode, 96, process.stderr or process.stdout)
        document = self.assert_result(self.cli("export", self.run_id, "--db", self.database))
        event = document["events"][-1]
        self.assertEqual(event["kind"], "task_retry_scheduled")
        deadline = self.deadlines()["gate"]
        self.assertEqual(deadline, event["payload"]["not_before"])
        self.assertGreaterEqual(deadline, started_at + 60)
        self.assertLessEqual(deadline, finished_at + 60)
        self.assertEqual(document["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(document["tasks"]["gate"]["status"], "failed")
        for checkpoint in document["tasks"].values():
            self.assertEqual(set(checkpoint), CHECKPOINT_FIELDS)
        return document

    def test_read_only_export_check_and_backup_preserve_true_v1_schema_and_records(self):
        _, prepared = self.legacy_journal()
        before = self.raw_snapshot()
        content = self.database.read_bytes()
        for command in ("inspect", "events"):
            self.assert_result(self.cli(command, self.run_id, "--db", self.database))
        exported = self.assert_result(self.cli("export", self.run_id, "--db", self.database))
        checked = self.assert_result(self.cli("check", self.run_id, "--db", self.database))
        self.assertTrue(checked["ok"])
        self.assertEqual(exported["tasks"]["prepare"]["result"], prepared)
        backup = self.root / "legacy-backup.sqlite"
        self.assert_result(self.cli("backup", "--db", self.database, "--output", backup))
        copied = self.raw_snapshot(backup)
        self.assertEqual(copied, before)
        self.assertEqual(self.raw_snapshot(), before)
        self.assertEqual(self.database.read_bytes(), content)
        self.assertEqual(self.assert_result(self.cli("export", self.run_id, "--db", backup)), exported)
        self.assertEqual(self.raw_snapshot(backup)["version"], 1)
        self.assertFalse((self.workdir / "report.json").exists())

    def test_resume_migrates_true_v1_and_preserves_successful_checkpoints_and_history(self):
        workflow, prepared = self.legacy_journal()
        before = self.raw_snapshot()
        source = self.workdir / "input.json"
        original_file = source.read_bytes(), source.stat().st_mtime_ns
        completed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["digest"], workflow_digest(workflow))
        self.assertEqual(completed["tasks"]["prepare"], {
            "status": "succeeded", "attempts": 1, "result": prepared, "error": None,
        })
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["report"]["attempts"], 1)
        self.assertEqual((source.read_bytes(), source.stat().st_mtime_ns), original_file)
        self.assertTrue((self.workdir / "report.json").is_file())
        after = self.raw_snapshot()
        self.assertEqual(after["version"], 2)
        self.assertIn("retry_not_before", after["columns"])
        self.assertEqual(after["events"][:len(before["events"])], before["events"])
        self.assertTrue(all(value is None for value in self.deadlines().values()))
        for checkpoint in completed["tasks"].values():
            self.assertEqual(set(checkpoint), CHECKPOINT_FIELDS)

    def test_invalid_v1_schema_is_rejected_without_partial_upgrade_or_checkpoint_changes(self):
        self.legacy_journal()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("DROP INDEX events_run_seq")
            connection.commit()
        before = self.raw_snapshot()
        content = self.database.read_bytes()
        error = self.assert_error(self.cli("resume", self.run_id, "--db", self.database))
        self.assertEqual(error["type"], "JournalError")
        self.assertIn("schema", error["error"].lower())
        self.assertEqual(self.raw_snapshot(), before)
        self.assertEqual(self.database.read_bytes(), content)
        self.assertNotIn("retry_not_before", before["columns"])
        self.assertFalse((self.workdir / "report.json").exists())

    def test_version_three_is_future_schema_and_never_downgraded_or_migrated(self):
        self.legacy_journal()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("PRAGMA user_version = 3")
        before = self.raw_snapshot()
        content = self.database.read_bytes()
        for command in ("export", "resume"):
            with self.subTest(command=command):
                error = self.assert_error(self.cli(command, self.run_id, "--db", self.database))
                self.assertEqual(error["type"], "JournalError")
                self.assertIn("3", error["error"])
                self.assertEqual(self.raw_snapshot(), before)
                self.assertEqual(self.database.read_bytes(), content)
        self.assertNotIn("retry_not_before", before["columns"])

    def test_expired_durable_deadline_resumes_without_long_wait_and_is_cleared(self):
        before = self.interrupted_wait()
        prepared = self.workdir / "input.json"
        old_file = prepared.read_bytes(), prepared.stat().st_mtime_ns
        # Advance beyond the stored deadline without making the suite actually sleep.
        self.set_deadline(time.time() - 60)
        completed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(completed["tasks"]["prepare"], before["tasks"]["prepare"])
        self.assertEqual((prepared.read_bytes(), prepared.stat().st_mtime_ns), old_file)
        self.assertTrue(all(value is None for value in self.deadlines().values()))
        exported = self.assert_result(self.cli("export", self.run_id, "--db", self.database))
        self.assertEqual(exported["events"][:len(before["events"])], before["events"])
        self.assertEqual(sum(event["kind"] == "task_retry_scheduled" for event in exported["events"]), 1)
        for checkpoint in exported["tasks"].values():
            self.assertEqual(set(checkpoint), CHECKPOINT_FIELDS)

    def test_implausible_future_deadline_is_structured_error_without_spending_budget(self):
        self.interrupted_wait()
        self.set_deadline(time.time() + 3600)
        before = self.raw_snapshot()
        prepared = self.workdir / "input.json"
        old_file = prepared.read_bytes(), prepared.stat().st_mtime_ns
        error = self.assert_error(self.cli("resume", self.run_id, "--db", self.database))
        self.assertEqual(error["type"], "WorkflowError")
        self.assertEqual(self.raw_snapshot(), before)
        self.assertEqual((prepared.read_bytes(), prepared.stat().st_mtime_ns), old_file)
        self.assertFalse((self.workdir / "report.json").exists())

    def test_exhausted_cap_is_checked_before_a_future_deadline(self):
        self.legacy_journal({"max_attempts": 1, "delay_seconds": 60})
        # Query commands stay read-only. Prepare v2 explicitly before injecting
        # a deadline, without consuming the capped attempt via resume.
        with Journal(self.database):
            pass
        self.set_deadline(time.time() + 3600)
        failed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database), 1)
        self.assertEqual(failed["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(failed["tasks"]["gate"]["status"], "failed")
        self.assertEqual(failed["tasks"]["report"]["attempts"], 0)
        self.assertFalse((self.workdir / "report.json").exists())
        before = self.raw_snapshot()
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", self.database), 1), failed)
        self.assertEqual(self.raw_snapshot(), before)

    def test_isolated_zipapp_reads_v1_migrates_on_resume_and_rejects_bad_deadlines(self):
        self.legacy_journal()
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
        exported = self.assert_result(self.cli("export", self.run_id, "--db", self.database, command=command))
        self.assertEqual(exported["tasks"]["gate"]["attempts"], 1)
        self.assertEqual(self.raw_snapshot()["version"], 1)
        completed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, command=command))
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        self.assertEqual(self.raw_snapshot()["version"], 2)

        other_database = self.root / "state" / "bad-deadline.sqlite"
        other_workdir = self.root / "other-work"
        self.legacy_journal({"max_attempts": 3, "delay_seconds": 60},
                            database=other_database, workdir=other_workdir, run_id="archive-wait")
        with Journal(other_database):
            pass
        self.set_deadline(time.time() + 3600, database=other_database, run_id="archive-wait")
        before = self.raw_snapshot(other_database)
        error = self.assert_error(self.cli("resume", "archive-wait", "--db", other_database, command=command))
        self.assertEqual(error["type"], "WorkflowError")
        self.assertEqual(self.raw_snapshot(other_database), before)
        self.assertFalse((other_workdir / "report.json").exists())


if __name__ == "__main__":
    unittest.main()
