import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.journal import Journal, JournalError
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, load_workflow, parse_workflow
from checkpointflow.operations import safe_path
from checkpointflow.runner import resume_run, run_workflow


class RunnerTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.workflow = load_workflow(Path(__file__).resolve().parents[1] / "examples/recovery.json")

    def test_failure_resume_preserves_successful_work_and_artifacts(self):
        failed = run_workflow(self.workflow, self.database, self.workdir, "recovery")
        self.assertEqual(failed["status"], "failed")
        source = self.workdir / "data/source.json"
        before = source.stat().st_mtime_ns
        self.assertEqual(failed["tasks"]["prepare"]["attempts"], 1)
        completed = resume_run(self.database, "recovery")
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(source.stat().st_mtime_ns, before)
        self.assertEqual(completed["tasks"]["prepare"]["attempts"], 1)
        self.assertEqual(completed["tasks"]["gate"]["attempts"], 2)
        report = json.loads((self.workdir / "report.json").read_text(encoding="utf-8"))
        self.assertEqual(report["prepare"]["sha256"], report["digest"]["sha256"])

    def test_completed_resume_is_a_noop(self):
        run_workflow(self.workflow, self.database, self.workdir, "done")
        resume_run(self.database, "done")
        with Journal(self.database) as journal:
            before = journal.events("done")
        completed = resume_run(self.database, "done")
        with Journal(self.database) as journal:
            self.assertEqual(journal.events("done"), before)
        self.assertEqual(completed["status"], "succeeded")

    def test_snapshot_resume_does_not_need_original_definition(self):
        run_workflow(self.workflow, self.database, self.workdir, "snapshot")
        # Resume accepts only the stored run identity, never a mutable source file.
        self.assertEqual(resume_run(self.database, "snapshot")["status"], "succeeded")

    def test_duplicate_run_id_is_rejected(self):
        run_workflow(self.workflow, self.database, self.workdir, "duplicate")
        with self.assertRaises(JournalError):
            run_workflow(self.workflow, self.database, self.workdir, "duplicate")

    def test_invalid_operation_creates_no_journal_or_workspace(self):
        invalid = parse_workflow({"name": "invalid", "tasks": [{"id": "bad", "op": "shell"}]})
        with self.assertRaises(WorkflowError):
            run_workflow(invalid, self.database, self.workdir, "invalid")
        self.assertFalse(self.database.exists())
        self.assertFalse(self.workdir.exists())

    def test_journal_cannot_be_overwritten_by_an_operation(self):
        unsafe = parse_workflow({"name": "unsafe", "tasks": [
            {"id": "overwrite", "op": "write_json", "params": {"path": "journal.sqlite", "data": {}}}
        ]})
        database = self.workdir / "journal.sqlite"
        with self.assertRaisesRegex(WorkflowError, "outside workdir"):
            run_workflow(unsafe, database, self.workdir, "unsafe")
        self.assertFalse(database.exists())
        self.assertFalse(self.workdir.exists())

    def test_lock_prevents_a_second_executor(self):
        with run_lock(self.database, "locked"):
            with self.assertRaises(RunLockedError):
                run_workflow(self.workflow, self.database, self.workdir, "locked")

    def test_independent_process_cannot_execute_a_locked_run(self):
        script = """
from pathlib import Path
import sys
from checkpointflow.locking import run_lock
with run_lock(Path(sys.argv[1]), 'locked'):
    print('ready', flush=True)
    sys.stdin.readline()
"""
        process = subprocess.Popen([sys.executable, "-c", script, str(self.database)],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True)
        try:
            self.assertEqual(process.stdout.readline().strip(), "ready")
            with self.assertRaises(RunLockedError):
                run_workflow(self.workflow, self.database, self.workdir, "locked")
            _, errors = process.communicate("release\n", timeout=20)
            self.assertEqual(process.returncode, 0, errors)
            with run_lock(self.database, "locked"):
                pass
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate(timeout=20)

    def test_symlink_to_outside_workspace_is_rejected(self):
        self.workdir.mkdir()
        outside = self.root / "outside"
        outside.mkdir()
        link = self.workdir / "link"
        try:
            link.symlink_to(outside, target_is_directory=True)
        except OSError:
            self.skipTest("symlink creation is unavailable on this host")
        with self.assertRaises(WorkflowError):
            safe_path(self.workdir, "link/escape.json")

    def test_resume_after_abrupt_process_exit(self):
        script = """
from pathlib import Path
import os, sys
import checkpointflow.runner as runner
from checkpointflow.model import load_workflow
original = runner.execute_operation
def crash(task, root, attempt, inputs):
    if task.id == 'gate':
        os._exit(91)
    return original(task, root, attempt, inputs)
runner.execute_operation = crash
runner.run_workflow(load_workflow(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]), 'crashed')
"""
        definition = Path(__file__).resolve().parents[1] / "examples/recovery.json"
        result = subprocess.run([sys.executable, "-c", script, str(definition),
                                 str(self.database), str(self.workdir)],
                                capture_output=True, timeout=20)
        self.assertEqual(result.returncode, 91, result.stderr.decode(errors="replace"))
        with Journal(self.database) as journal:
            self.assertEqual(journal.task_states("crashed")["gate"]["status"], "running")
        completed = resume_run(self.database, "crashed")
        self.assertEqual(completed["status"], "succeeded")
        self.assertEqual(completed["tasks"]["prepare"]["attempts"], 1)
        with Journal(self.database) as journal:
            self.assertIn("task_interrupted", [event["kind"] for event in journal.events("crashed")])

    def test_path_traversal_and_cross_platform_drives_are_rejected(self):
        for value in ("../escape", "C:\\escape.json", "C:escape.json", "/tmp/escape", ""):
            with self.subTest(value=value), self.assertRaises(WorkflowError):
                safe_path(self.workdir, value)

    def test_unknown_resume_does_not_create_database(self):
        with self.assertRaises(WorkflowError):
            resume_run(self.database, "missing")
        self.assertFalse(self.database.exists())
