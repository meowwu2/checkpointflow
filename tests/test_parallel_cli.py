"""Run parallel options and crash recovery through independent offline processes."""

from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.journal import Journal, _SCHEMA
from checkpointflow.locking import run_lock
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]


class ParallelCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "parallel-cli"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"

    def cli(self, *arguments, command=None):
        command = [sys.executable, "-m", "checkpointflow"] if command is None else command
        return subprocess.run(
            [*command, *(str(value) for value in arguments)], cwd=self.root,
            env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=25,
        )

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

    def definition(self, *, fail=False, conflict=False):
        tasks = [
            {"id": "a_keep", "op": "write_json", "params": {"path": "keep.json", "data": {"value": 7}}},
            {"id": "b_gate", "op": "fail_once"} if fail else
            {"id": "b_gate", "op": "write_json", "params": {"path": "gate.json", "data": {"value": 9}}},
            {"id": "report", "op": "collect", "needs": ["a_keep", "b_gate"],
             "params": {"path": "report.json"}},
        ]
        if conflict:
            tasks[1] = {"id": "b_gate", "op": "write_json",
                        "params": {"path": "keep.json", "data": {"different": True}}}
        return {"name": "parallel-offline", "tasks": tasks}

    def write_definition(self, data=None):
        data = self.definition() if data is None else data
        path = self.root / "workflow.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    def run_arguments(self, definition, *, jobs=2, run_id=None, workdir=None):
        return ["run", definition, "--db", self.database,
                "--workdir", self.workdir if workdir is None else workdir,
                "--run-id", self.run_id if run_id is None else run_id, "--jobs", jobs]

    def raw_record(self):
        with closing(sqlite3.connect(self.database)) as connection:
            return tuple(connection.execute(f"SELECT * FROM {table} ORDER BY 1,2").fetchall()
                         for table in ("runs", "tasks", "events"))

    def test_parallel_plan_and_run_keep_default_digest_and_snapshot_shape(self):
        definition = self.write_definition()
        serial_plan = self.assert_result(self.cli("plan", definition, "--workdir", self.workdir))
        parallel_plan = self.assert_result(self.cli("plan", definition, "--workdir", self.workdir, "--jobs", 2))
        self.assertNotIn("jobs", serial_plan)
        self.assertEqual(parallel_plan, {**serial_plan, "jobs": 2})
        self.assertFalse(self.database.exists())
        parallel = self.assert_result(self.cli(*self.run_arguments(definition)))
        serial = self.assert_result(self.cli(*self.run_arguments(
            definition, jobs=1, run_id="serial", workdir=self.root / "serial-work")))
        self.assertEqual(parallel["status"], "succeeded")
        self.assertEqual(parallel["digest"], serial["digest"])
        self.assertEqual(parallel["digest"], serial_plan["digest"])
        self.assertEqual(parallel["tasks"], serial["tasks"])
        with Journal(self.database, read_only=True) as journal:
            self.assertEqual(journal._db().execute("PRAGMA user_version").fetchone()[0], 3)
            saved = json.loads(journal.get_run(self.run_id)["workflow_json"])
            self.assertEqual(set(saved), {"workflow", "workdir"})
            self.assertNotIn("jobs", saved["workflow"])
        self.assertEqual(set(json.loads((self.workdir / "report.json").read_text())), {"a_keep", "b_gate"})

    def test_invalid_jobs_are_structured_before_state_is_created(self):
        definition = self.write_definition()
        for jobs in (0, -1, 33):
            for command in (
                ["plan", definition, "--workdir", self.workdir, "--jobs", jobs],
                self.run_arguments(definition, jobs=jobs),
                ["resume", self.run_id, "--db", self.database, "--jobs", jobs],
            ):
                with self.subTest(command=command):
                    self.assert_error(self.cli(*command))
                    self.assertFalse(self.database.parent.exists())
                    self.assertFalse(self.workdir.exists())

    def test_parallel_file_conflict_is_rejected_before_state_but_serial_remains_compatible(self):
        definition = self.write_definition(self.definition(conflict=True))
        self.assert_error(self.cli("plan", definition, "--workdir", self.workdir, "--jobs", 2))
        self.assert_error(self.cli(*self.run_arguments(definition)))
        self.assertFalse(self.database.parent.exists())
        self.assertFalse(self.workdir.exists())
        serial = self.assert_result(self.cli(*self.run_arguments(definition, jobs=1)))
        self.assertEqual(serial["status"], "succeeded")
        self.assertEqual(json.loads((self.workdir / "keep.json").read_text()), {"different": True})

    def test_resume_can_change_jobs_without_resetting_success_or_identity(self):
        definition = self.write_definition(self.definition(fail=True))
        failed = self.assert_result(self.cli(*self.run_arguments(definition)), 1)
        self.assertEqual(failed["tasks"]["a_keep"]["status"], "succeeded")
        keep = self.workdir / "keep.json"
        unchanged = keep.read_bytes(), keep.stat().st_mtime_ns
        definition.unlink()

        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 3))

        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["digest"], failed["digest"])
        self.assertEqual(resumed["tasks"]["a_keep"]["attempts"], 1)
        self.assertEqual(resumed["tasks"]["b_gate"]["attempts"], 2)
        self.assertEqual((keep.read_bytes(), keep.stat().st_mtime_ns), unchanged)
        before = self.raw_record()
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 1)), resumed)
        self.assertEqual(self.raw_record(), before)

    def test_real_process_crash_leaves_two_owned_attempts_and_preserves_completed_prefix(self):
        data = {"name": "parallel-crash", "tasks": [
            {"id": "prepare", "op": "write_json", "params": {"path": "prepare.json", "data": {"kept": True}}},
            {"id": "a", "op": "write_json", "needs": ["prepare"], "params": {"path": "a.json", "data": "a"}},
            {"id": "b", "op": "write_json", "needs": ["prepare"], "params": {"path": "b.json", "data": "b"}},
            {"id": "report", "op": "collect", "needs": ["a", "b"], "params": {"path": "report.json"}},
        ]}
        definition = self.write_definition(data)
        script = """import os, sys, threading
from pathlib import Path
from unittest.mock import patch
import checkpointflow.runner as runner
from checkpointflow.model import load_workflow
barrier = threading.Barrier(2)
operation = runner.execute_operation
def crash(task, root, attempt, inputs):
    if task.id in ('a', 'b'):
        barrier.wait(5)
        os._exit(94)
    return operation(task, root, attempt, inputs)
with patch.object(runner, 'execute_operation', crash):
    runner.run_workflow(load_workflow(Path(sys.argv[1])), Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4], jobs=2)
"""
        crashed = self.cli(definition, self.database, self.workdir, self.run_id,
                           command=[sys.executable, "-c", script])
        self.assertEqual(crashed.returncode, 94, crashed.stderr or crashed.stdout)
        with Journal(self.database, read_only=True) as journal:
            checkpoints = journal.task_states(self.run_id)
        self.assertEqual([checkpoints[key]["status"] for key in ("prepare", "a", "b", "report")],
                         ["succeeded", "running", "running", "pending"])
        prepared = self.workdir / "prepare.json"
        unchanged = prepared.read_bytes(), prepared.stat().st_mtime_ns

        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 2))

        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual({key: item["attempts"] for key, item in resumed["tasks"].items()},
                         {"prepare": 1, "a": 2, "b": 2, "report": 1})
        self.assertEqual((prepared.read_bytes(), prepared.stat().st_mtime_ns), unchanged)
        events = self.assert_result(self.cli("events", self.run_id, "--db", self.database))["events"]
        self.assertEqual({event["task_id"] for event in events if event["kind"] == "task_interrupted"}, {"a", "b"})
        self.assertEqual([event["task_id"] for event in events if event["kind"] == "task_started"].count("prepare"), 1)

    def test_native_sigint_drains_owned_writes_and_cli_returns_structured_130(self):
        data = {"name": "parallel-native-sigint", "tasks": [
            {"id": key, "op": "write_json", "params": {"path": key + ".json", "data": key}}
            for key in ("a", "b", "c")
        ]}
        definition = self.write_definition(data)
        script = """import signal, sys, threading
from unittest.mock import patch
import checkpointflow.cli as cli
import checkpointflow.runner as runner
operation = runner.execute_operation
actual_signal = signal.signal
barrier = threading.Barrier(2)
first, second, released = threading.Event(), threading.Event(), threading.Event()
delivered = []
def install(signum, handler):
    if signum == signal.SIGINT and callable(handler) and handler is not signal.default_int_handler:
        def observed(number, frame):
            handler(number, frame)
            delivered.append(number)
            (first if len(delivered) == 1 else second).set()
        return actual_signal(signum, observed)
    return actual_signal(signum, handler)
def controlled(task, root, attempt, inputs):
    if task.id in ('a', 'b'):
        barrier.wait(5)
        if task.id == 'a':
            signal.raise_signal(signal.SIGINT)
            if not first.wait(5):
                raise AssertionError('first native SIGINT was not delivered')
            signal.raise_signal(signal.SIGINT)
            if not second.wait(5):
                raise AssertionError('second native SIGINT was not delivered')
            released.set()
        elif not released.wait(5):
            raise AssertionError('native SIGINT test did not release peer')
    return operation(task, root, attempt, inputs)
with patch.object(signal, 'signal', install), patch.object(runner, 'execute_operation', controlled):
    exit_code = cli.main(sys.argv[1:])
assert len(delivered) == 2, delivered
assert signal.getsignal(signal.SIGINT) is signal.default_int_handler
raise SystemExit(exit_code)
"""

        interrupted = self.cli(*self.run_arguments(definition), command=[sys.executable, "-c", script])

        self.assertEqual(interrupted.returncode, 130, interrupted.stderr or interrupted.stdout)
        self.assertEqual(interrupted.stdout, "")
        self.assertEqual(json.loads(interrupted.stderr), {"error": "interrupted", "type": "KeyboardInterrupt"})
        self.assertNotIn("Traceback", interrupted.stderr)
        with Journal(self.database, read_only=True) as journal:
            checkpoints = journal.task_states(self.run_id)
            self.assertEqual(journal.get_run(self.run_id)["status"], "running")
        self.assertEqual([checkpoints[key]["status"] for key in ("a", "b", "c")],
                         ["succeeded", "succeeded", "pending"])
        preserved = {key: ((self.workdir / (key + ".json")).read_bytes(),
                           (self.workdir / (key + ".json")).stat().st_mtime_ns) for key in ("a", "b")}

        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 2))

        self.assertEqual(resumed["status"], "succeeded")
        self.assertTrue(all(item["attempts"] == 1 for item in resumed["tasks"].values()))
        for key in ("a", "b"):
            path = self.workdir / (key + ".json")
            self.assertEqual((path.read_bytes(), path.stat().st_mtime_ns), preserved[key])

    def test_cancel_request_under_lock_then_parallel_resume_acknowledges_stale_claims(self):
        workflow = parse_workflow(self.definition())
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)), "workdir": str(self.workdir)})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), snapshot,
                                   tuple(task.id for task in workflow.tasks))
            journal.start_task(self.run_id, "a_keep")
            journal.start_task(self.run_id, "b_gate")
        with run_lock(self.database, self.run_id):
            pending = self.assert_result(self.cli("cancel", self.run_id, "--db", self.database))
            self.assertTrue(pending["cancel_requested"])
            self.assertEqual(pending["status"], "running")
            self.assert_error(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 2))
        cancelled = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 2), 130)
        self.assertEqual(cancelled["status"], "cancelled")
        self.assertEqual([cancelled["tasks"][key]["attempts"] for key in ("a_keep", "b_gate", "report")], [1, 1, 0])
        self.assertFalse(self.workdir.exists())
        before = self.raw_record()
        self.assertEqual(self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 32), 130), cancelled)
        self.assertEqual(self.raw_record(), before)

    def test_actual_v1_resume_upgrades_and_keeps_successful_checkpoints(self):
        workflow = parse_workflow({"name": "legacy-parallel", "tasks": [
            {"id": "a_keep", "op": "fail_once"}, {"id": "b_gate", "op": "fail_once"},
            {"id": "report", "op": "collect", "needs": ["a_keep", "b_gate"], "params": {"path": "report.json"}},
        ]})
        self.database.parent.mkdir(parents=True)
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)), "workdir": str(self.workdir)})
        saved_result = {"attempt": 1, "recovered": True}
        with closing(sqlite3.connect(self.database)) as connection:
            for statement in _SCHEMA:
                connection.execute(statement)
            connection.execute("PRAGMA user_version = 1")
            connection.execute("INSERT INTO runs VALUES (?, ?, ?, 'failed')",
                               (self.run_id, workflow_digest(workflow), snapshot))
            connection.executemany("INSERT INTO tasks VALUES (?, ?, ?, ?, ?, ?, ?)", [
                (self.run_id, "a_keep", 0, "succeeded", 1, json.dumps(saved_result), None),
                (self.run_id, "b_gate", 1, "failed", 1, None, "original first failure"),
                (self.run_id, "report", 2, "pending", 0, None, None),
            ])
            for kind, task_id, payload in (
                ("run_created", None, {"digest": workflow_digest(workflow)}),
                ("task_started", "a_keep", {"attempt": 1}),
                ("task_succeeded", "a_keep", {"result": saved_result}),
                ("task_started", "b_gate", {"attempt": 1}),
                ("task_failed", "b_gate", {"error": "original first failure"}),
                ("run_failed", None, None),
            ):
                connection.execute("INSERT INTO events (run_id,kind,task_id,payload_json,created_at) VALUES (?,?,?,?,?)",
                                   (self.run_id, kind, task_id, json.dumps(payload), "2026-11-01T13:00:00+00:00"))
            connection.commit()

        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 2))

        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["tasks"]["a_keep"]["attempts"], 1)
        self.assertEqual(resumed["tasks"]["a_keep"]["result"], saved_result)
        self.assertEqual(resumed["tasks"]["b_gate"]["attempts"], 2)
        with Journal(self.database, read_only=True) as journal:
            self.assertEqual(journal._db().execute("PRAGMA user_version").fetchone()[0], 3)
        self.assertTrue((self.workdir / "report.json").is_file())

    def test_isolated_zipapp_plans_runs_and_resumes_with_parallel_jobs(self):
        definition = self.write_definition(self.definition(fail=True))
        source = self.root / "isolated-source"
        tools = source / "tools"
        tools.mkdir(parents=True)
        shutil.copytree(REPOSITORY / "checkpointflow", source / "checkpointflow",
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
        shutil.copyfile(REPOSITORY / "tools" / "build_zipapp.py", tools / "build_zipapp.py")
        built = subprocess.run([sys.executable, "-I", "-S", str(tools / "build_zipapp.py")],
                               cwd=source, capture_output=True, timeout=25)
        self.assertEqual(built.returncode, 0, built.stderr or built.stdout)
        command = [sys.executable, "-I", "-S", str(source / "dist" / "checkpointflow.pyz")]
        plan = self.assert_result(self.cli("plan", definition, "--workdir", self.workdir, "--jobs", 2, command=command))
        self.assertEqual(plan["jobs"], 2)
        self.assert_result(self.cli(*self.run_arguments(definition), command=command), 1)

        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database, "--jobs", 2, command=command))

        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["tasks"]["a_keep"]["attempts"], 1)
        self.assertEqual(resumed["tasks"]["b_gate"]["attempts"], 2)
        self.assertTrue(self.assert_result(self.cli("check", self.run_id, "--db", self.database, command=command))["ok"])


if __name__ == "__main__":
    unittest.main()
