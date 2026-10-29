"""Cooperative cancellation across real executors, queries, and offline archives."""

from contextlib import closing
import json
import os
from pathlib import Path
from queue import Queue, Empty
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
import time
import unittest

from checkpointflow.journal import _SCHEMA
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]
CHECKPOINT_FIELDS = {"status", "attempts", "result", "error"}
EXPORT_RUN_FIELDS = {"id", "status", "digest", "workflow", "workdir"}


class CancellationCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "cancel-cli"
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
        error = json.loads(process.stderr)
        self.assertTrue(error["error"])
        return error

    def events(self, *, database=None, run_id=None, command=None):
        return self.assert_result(self.cli(
            "events", self.run_id if run_id is None else run_id,
            "--db", self.database if database is None else database, command=command,
        ))["events"]

    def write_workflow(self, *, waiting=False, simple=False):
        if simple:
            tasks = [{"id": "gate", "op": "fail_once"}]
        else:
            active = {"id": "active", "op": "write_json", "needs": ["prepare"],
                      "params": {"path": "claimed.json", "data": {"claimed": True}},
                      "retry": {"max_attempts": 3, "delay_seconds": 60}}
            if waiting:
                active = {"id": "active", "op": "fail_once", "needs": ["prepare"],
                          "retry": {"max_attempts": 3, "delay_seconds": 60}}
            tasks = [
                {"id": "prepare", "op": "write_json",
                 "params": {"path": "input.json", "data": {"value": "preserved"}}},
                active,
                {"id": "report", "op": "collect", "needs": ["prepare", "active"],
                 "params": {"path": "report.json"}},
            ]
        definition = self.root / "workflow.json"
        definition.write_text(json.dumps({"name": "cooperative-cancellation", "tasks": tasks}), encoding="utf-8")
        return definition

    @staticmethod
    def cleanup_child(process):
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=5)
        for stream in (process.stdin, process.stdout, process.stderr):
            if stream is not None:
                stream.close()

    def start_child(self, command):
        process = subprocess.Popen(
            command, cwd=self.root, env=self.environment, stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", bufsize=1,
        )
        self.addCleanup(self.cleanup_child, process)
        return process

    def blocked_executor(self):
        definition = self.write_workflow()
        script = """
import os, sys
import checkpointflow.runner as runner
from checkpointflow.cli import main
from checkpointflow.retry import RetryableOperationError
original = runner.execute_operation
def controlled_operation(task, root, attempt, inputs):
    if task.id == 'active':
        print('READY', flush=True)
        action = sys.stdin.readline().strip()
        if action == 'crash':
            os._exit(97)
        if action == 'fail':
            raise RetryableOperationError('claimed operation failed after cancellation request')
    return original(task, root, attempt, inputs)
runner.execute_operation = controlled_operation
sys.exit(main(['run', sys.argv[1], '--db', sys.argv[2], '--workdir', sys.argv[3], '--run-id', sys.argv[4]]))
"""
        process = self.start_child([sys.executable, "-c", script, str(definition),
                                    str(self.database), str(self.workdir), self.run_id])
        ready = Queue()
        reader = Thread(target=lambda: ready.put(process.stdout.readline()), daemon=True)
        reader.start()
        try:
            line = ready.get(timeout=10)
        except Empty:
            self.fail("executor did not reach its claimed operation within 10 seconds")
        reader.join(timeout=1)
        self.assertEqual(line.strip(), "READY")
        self.assertIsNone(process.poll())
        return process

    def finish_child(self, process, action=None, *, returncode=130):
        output, errors = process.communicate(input=None if action is None else action + "\n", timeout=10)
        self.assertEqual(process.returncode, returncode, errors or output)
        self.assertEqual(errors, "")
        return None if not output else json.loads(output)

    def assert_pending_request(self, process):
        requested = self.assert_result(self.cli("cancel", self.run_id, "--db", self.database))
        self.assertEqual(requested["status"], "running")
        self.assertIs(requested["cancel_requested"], True)
        self.assertEqual(requested["tasks"]["active"]["status"], "running")
        self.assertEqual(requested["tasks"]["active"]["attempts"], 1)
        self.assertEqual(requested["tasks"]["prepare"]["status"], "succeeded")
        self.assertIsNone(process.poll())
        self.assertFalse((self.workdir / "claimed.json").exists())
        self.assertFalse((self.workdir / "report.json").exists())
        return requested

    def assert_cancelled(self, report):
        self.assertEqual(report["status"], "cancelled")
        self.assertIs(report["cancel_requested"], False)
        for checkpoint in report["tasks"].values():
            self.assertEqual(set(checkpoint), CHECKPOINT_FIELDS)

    def assert_active_cancellation(self, action, expected_status):
        process = self.blocked_executor()
        source = self.workdir / "input.json"
        original_file = source.read_bytes(), source.stat().st_mtime_ns
        requested = self.assert_pending_request(process)
        # Requests can be repeated while the executor owns its OS run lock.
        before_repeat = self.events()
        self.assertEqual(self.assert_result(self.cli("cancel", self.run_id, "--db", self.database)), requested)
        self.assertEqual(self.events(), before_repeat)
        completed = self.finish_child(process, action)
        self.assert_cancelled(completed)
        self.assertEqual(completed["tasks"]["prepare"], requested["tasks"]["prepare"])
        self.assertEqual(completed["tasks"]["active"]["status"], expected_status)
        self.assertEqual(completed["tasks"]["active"]["attempts"], 1)
        self.assertEqual(completed["tasks"]["report"]["attempts"], 0)
        self.assertEqual((source.read_bytes(), source.stat().st_mtime_ns), original_file)
        self.assertFalse((self.workdir / "report.json").exists())
        self.assertEqual((self.workdir / "claimed.json").exists(), expected_status == "succeeded")
        events = self.events()
        kinds = [event["kind"] for event in events]
        self.assertEqual(kinds.count("run_cancel_requested"), 1)
        self.assertEqual(kinds.count("run_cancelled"), 1)
        completion = "task_succeeded" if expected_status == "succeeded" else "task_failed"
        completed_at = next(index for index, event in enumerate(events)
                            if event["task_id"] == "active" and event["kind"] == completion)
        self.assertLess(kinds.index("run_cancel_requested"), completed_at)
        self.assertLess(completed_at, kinds.index("run_cancelled"))
        self.assertNotIn("task_retry_scheduled", kinds)

    def test_cancel_during_claimed_operation_preserves_its_real_success(self):
        self.assert_active_cancellation("finish", "succeeded")

    def test_cancel_during_claimed_transient_failure_does_not_schedule_another_attempt(self):
        self.assert_active_cancellation("fail", "failed")

    def test_cancel_during_real_backoff_acknowledges_and_stops_executor_promptly(self):
        definition = self.write_workflow(waiting=True)
        process = self.start_child([sys.executable, "-m", "checkpointflow", "run", str(definition),
                                    "--db", str(self.database), "--workdir", str(self.workdir),
                                    "--run-id", self.run_id])
        limit = time.monotonic() + 10
        while True:
            waiting = False
            if self.database.is_file():
                try:
                    with closing(sqlite3.connect(self.database.as_uri() + "?mode=ro", uri=True, timeout=0.1)) as connection:
                        row = connection.execute(
                            "SELECT status, attempts, retry_not_before FROM tasks WHERE task_id = 'active'"
                        ).fetchone()
                        waiting = row is not None and row[0:2] == ("failed", 1) and row[2] is not None
                except sqlite3.Error:
                    pass  # The child may still be initializing or committing its first schedule.
            if waiting:
                break
            self.assertIsNone(process.poll(), "executor exited before reaching durable backoff")
            self.assertLess(time.monotonic(), limit, "executor did not schedule its retry within 10 seconds")
            time.sleep(0.02)
        requested = self.assert_result(self.cli("cancel", self.run_id, "--db", self.database))
        self.assert_cancelled(requested)
        completed = self.finish_child(process)
        self.assertEqual(completed, requested)
        self.assertEqual(completed["tasks"]["active"]["attempts"], 1)
        self.assertEqual(completed["tasks"]["report"]["attempts"], 0)
        with closing(sqlite3.connect(self.database)) as connection:
            self.assertIsNone(connection.execute(
                "SELECT retry_not_before FROM tasks WHERE task_id = 'active'"
            ).fetchone()[0])
        self.assertFalse((self.workdir / "report.json").exists())

    def test_pending_request_survives_executor_death_and_resume_never_claims_again(self):
        process = self.blocked_executor()
        requested = self.assert_pending_request(process)
        self.finish_child(process, "crash", returncode=97)
        persisted = self.assert_result(self.cli("inspect", self.run_id, "--db", self.database))
        self.assertEqual(persisted, requested)
        cancelled = self.assert_result(self.cli("resume", self.run_id, "--db", self.database), 130)
        self.assert_cancelled(cancelled)
        self.assertEqual(cancelled["tasks"]["prepare"], requested["tasks"]["prepare"])
        self.assertEqual(cancelled["tasks"]["active"]["attempts"], 1)
        self.assertEqual(cancelled["tasks"]["report"]["attempts"], 0)
        events = self.events()
        self.assertEqual(sum(event["task_id"] == "active" and event["kind"] == "task_started"
                             for event in events), 1)
        self.assertFalse((self.workdir / "claimed.json").exists())
        self.assertFalse((self.workdir / "report.json").exists())
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", self.database), 130), cancelled)
        self.assertEqual(self.events(), events)

    def test_cancelled_queries_backup_and_terminal_resume_preserve_format_and_do_no_work(self):
        definition = self.write_workflow(simple=True)
        self.assert_result(self.cli("run", definition, "--db", self.database,
                                    "--workdir", self.workdir, "--run-id", self.run_id), 1)
        cancelled = self.assert_result(self.cli("cancel", self.run_id, "--db", self.database))
        self.assert_cancelled(cancelled)
        definition.unlink()
        self.workdir.rmdir()
        before = self.events()
        self.assertEqual(self.assert_result(self.cli("inspect", self.run_id, "--db", self.database)), cancelled)
        self.assertEqual(self.assert_result(self.cli("cancel", self.run_id, "--db", self.database)), cancelled)
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", self.database), 130), cancelled)
        exported = self.assert_result(self.cli("export", self.run_id, "--db", self.database))
        self.assertEqual(set(exported), {"format", "format_version", "run", "tasks", "events"})
        self.assertEqual(exported["format_version"], 1)
        self.assertEqual(set(exported["run"]), EXPORT_RUN_FIELDS)
        self.assertEqual(exported["run"]["status"], "cancelled")
        self.assertEqual(exported["events"], before)
        for checkpoint in exported["tasks"].values():
            self.assertEqual(set(checkpoint), CHECKPOINT_FIELDS)
        self.assertTrue(self.assert_result(self.cli("check", self.run_id, "--db", self.database))["ok"])
        backup = self.root / "cancelled-backup.sqlite"
        self.assert_result(self.cli("backup", "--db", self.database, "--output", backup))
        self.assertEqual(self.assert_result(self.cli("export", self.run_id, "--db", backup)), exported)
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", backup), 130), cancelled)
        with closing(sqlite3.connect(backup)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 3)
            self.assertEqual(connection.execute("SELECT status, cancel_requested FROM runs").fetchone(),
                             ("cancelled", 0))
        self.assertEqual(self.events(), before)
        self.assertFalse(self.workdir.exists())

    def legacy_journal(self, version, database, workdir, run_id):
        workflow = parse_workflow({"name": "legacy-cancel", "tasks": [{"id": "gate", "op": "fail_once"}]})
        database.parent.mkdir(parents=True, exist_ok=True)
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)), "workdir": str(workdir)})
        with closing(sqlite3.connect(database)) as connection:
            for statement in _SCHEMA:
                connection.execute(statement)
            if version == 2:
                connection.execute("ALTER TABLE tasks ADD COLUMN retry_not_before REAL")
            self.assertNotIn("cancel_requested", [row[1] for row in connection.execute("PRAGMA table_info(runs)")])
            connection.execute(f"PRAGMA user_version = {version}")
            connection.execute("INSERT INTO runs VALUES (?, ?, ?, 'failed')", (run_id, workflow_digest(workflow), snapshot))
            connection.execute(
                "INSERT INTO tasks (run_id, task_id, position, status, attempts, error) VALUES (?, 'gate', 0, 'failed', 1, ?)",
                (run_id, "RetryableOperationError: legacy failure"),
            )
            connection.executemany(
                "INSERT INTO events (run_id, kind, task_id, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                [(run_id, kind, task_id, json.dumps(payload), "2026-10-29T13:00:00+00:00")
                 for kind, task_id, payload in [
                     ("run_created", None, {"digest": workflow_digest(workflow)}),
                     ("task_started", "gate", {"attempt": 1}),
                     ("task_failed", "gate", {"error": "RetryableOperationError: legacy failure"}),
                     ("run_failed", None, None),
                 ]],
            )
            connection.commit()

    def test_true_v1_v2_readers_stay_compatible_and_cancel_migrates_without_task_changes(self):
        for version in (1, 2):
            with self.subTest(version=version):
                database = self.root / f"state-{version}" / "journal.sqlite"
                workdir = self.root / f"legacy-work-{version}"
                run_id = f"legacy-{version}"
                self.legacy_journal(version, database, workdir, run_id)
                content = database.read_bytes()
                inspected = self.assert_result(self.cli("inspect", run_id, "--db", database))
                self.assertIs(inspected["cancel_requested"], False)
                exported = self.assert_result(self.cli("export", run_id, "--db", database))
                self.assertTrue(self.assert_result(self.cli("check", run_id, "--db", database))["ok"])
                self.assertEqual(set(exported["run"]), EXPORT_RUN_FIELDS)
                self.assertEqual(database.read_bytes(), content)
                cancelled = self.assert_result(self.cli("cancel", run_id, "--db", database))
                self.assert_cancelled(cancelled)
                self.assertEqual(cancelled["tasks"], inspected["tasks"])
                self.assertEqual(cancelled["digest"], inspected["digest"])
                self.assertEqual(self.assert_result(self.cli("resume", run_id, "--db", database), 130), cancelled)
                with closing(sqlite3.connect(database)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 3)
                self.assertFalse(workdir.exists())

    def test_cancel_of_successful_run_is_a_noop(self):
        definition = self.root / "success.json"
        definition.write_text(json.dumps({"name": "done", "tasks": [
            {"id": "write", "op": "write_json", "params": {"path": "done.json", "data": 7}},
        ]}), encoding="utf-8")
        completed = self.assert_result(self.cli("run", definition, "--db", self.database,
                                               "--workdir", self.workdir, "--run-id", self.run_id))
        before = self.events()
        self.assertIs(completed["cancel_requested"], False)
        self.assertEqual(self.assert_result(self.cli("cancel", self.run_id, "--db", self.database)), completed)
        self.assertEqual(self.events(), before)

    def test_cancel_errors_are_structured_and_do_not_create_missing_journals(self):
        error = self.assert_error(self.cli("cancel", self.run_id, "--db", self.database))
        self.assertEqual(error["type"], "WorkflowError")
        self.assertFalse(self.database.parent.exists())
        self.assertFalse(self.workdir.exists())
        self.legacy_journal(1, self.database, self.workdir, self.run_id)
        before = self.events()
        self.assert_error(self.cli("cancel", "missing", "--db", self.database))
        self.assertEqual(self.events(), before)
        self.assertFalse(self.workdir.exists())

    def test_isolated_zipapp_cancel_and_resume_keep_cancelled_run_terminal(self):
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
        definition = self.write_workflow(simple=True)
        self.assert_result(self.cli("run", definition, "--db", self.database, "--workdir", self.workdir,
                                    "--run-id", self.run_id, command=command), 1)
        cancelled = self.assert_result(self.cli("cancel", self.run_id, "--db", self.database, command=command))
        self.assert_cancelled(cancelled)
        definition.unlink()
        self.workdir.rmdir()
        before = self.events(command=command)
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", self.database, command=command), 130), cancelled)
        self.assertEqual(self.assert_result(self.cli("cancel", self.run_id, "--db", self.database, command=command)), cancelled)
        self.assertEqual(self.assert_result(self.cli("inspect", self.run_id, "--db", self.database, command=command)), cancelled)
        self.assertEqual(self.events(command=command), before)
        self.assertFalse(self.workdir.exists())


if __name__ == "__main__":
    unittest.main()
