"""Read bounded, stable event prefixes through independent offline CLI processes."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.journal import Journal
from checkpointflow.locking import run_lock
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]


class EventPagesCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "paged-run"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)

    def cli(self, *arguments, command=None):
        command = [sys.executable, "-m", "checkpointflow"] if command is None else command
        return subprocess.run(
            [*command, *(str(argument) for argument in arguments)], cwd=self.root,
            env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )

    def events(self, *options, command=None, database=None, run_id=None):
        return self.cli(
            "events", self.run_id if run_id is None else run_id,
            "--db", self.database if database is None else database, *options, command=command,
        )

    def assert_result(self, process):
        self.assertEqual(process.returncode, 0, process.stderr or process.stdout)
        self.assertEqual(process.stderr, "")
        return json.loads(process.stdout)

    def assert_error(self, process):
        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        document = json.loads(process.stderr)
        self.assertTrue(document["error"])
        return document

    def failed_fixture(self):
        workflow = parse_workflow({"name": "event-pagination", "tasks": [
            {"id": "gate", "op": "fail_once"},
            {"id": "tail", "op": "collect", "needs": ["gate"], "params": {"path": "report.json"}},
        ]})
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        other = parse_workflow({"name": "private-other-run-definition", "tasks": []})
        other_snapshot = json.dumps({"workflow": json.loads(canonical_json(other)),
                                     "workdir": str(self.root / "other-work")})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), snapshot, ("gate", "tail"))
            journal.initialize_run("other-run", workflow_digest(other), other_snapshot, ())
            journal.start_task(self.run_id, "gate")
            journal.fail_task(self.run_id, "gate", "intentional first attempt")
            journal.finish_run(self.run_id, "failed")

    def record(self):
        with Journal(self.database, read_only=True) as journal:
            return journal.read_run_record(self.run_id)

    def test_paged_roundtrip_preserves_legacy_shape_global_gaps_and_endpoint(self):
        self.failed_fixture()
        legacy = self.assert_result(self.events())
        self.assertEqual(set(legacy), {"run_id", "events"})
        self.assertEqual([event["seq"] for event in legacy["events"]], [1, 3, 4, 5])
        captured = []
        after, through = 0, None
        while True:
            options = ["--limit", 2, "--after", after]
            if through is not None:
                options += ["--through", through]
            document = self.assert_result(self.events(*options))
            self.assertEqual(set(document), {"run_id", "events", "page"})
            self.assertEqual(document["run_id"], self.run_id)
            self.assertLessEqual(len(document["events"]), 2)
            through = document["page"]["through"]
            captured.extend(document["events"])
            if not document["page"]["has_more"]:
                self.assertIsNone(document["page"]["next_after"])
                break
            after = document["page"]["next_after"]
        self.assertEqual(captured, legacy["events"])
        endpoint = self.assert_result(self.events("--limit", 2, "--after", through, "--through", through))
        self.assertEqual(endpoint["events"], [])
        self.assertFalse(endpoint["page"]["has_more"])
        self.assertIsNone(endpoint["page"]["next_after"])

    def test_same_through_excludes_a_real_resume_between_page_requests(self):
        self.failed_fixture()
        before = self.assert_result(self.events())["events"]
        first = self.assert_result(self.events("--limit", 1))
        through = first["page"]["through"]
        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        self.assertEqual(resumed["status"], "succeeded")

        rest = self.assert_result(self.events(
            "--limit", 1000, "--after", first["page"]["next_after"], "--through", through,
        ))

        self.assertEqual(first["events"] + rest["events"], before)
        self.assertEqual(rest["page"]["through"], through)
        self.assertFalse(rest["page"]["has_more"])
        fresh = self.assert_result(self.events("--limit", 1000))
        self.assertGreater(fresh["page"]["through"], through)
        self.assertEqual(fresh["events"][-1]["kind"], "run_succeeded")

    def test_querying_failed_then_cancelled_runs_succeeds_without_new_history(self):
        self.failed_fixture()
        failed_record = self.record()
        failed = self.assert_result(self.events("--limit", 1000))
        self.assertEqual(failed["events"], failed_record[2])
        self.assertEqual(self.record(), failed_record)
        self.assert_result(self.cli("cancel", self.run_id, "--db", self.database))
        cancelled_record = self.record()
        cancelled = self.assert_result(self.events("--limit", 1000))
        self.assertEqual(cancelled["events"][-1]["kind"], "run_cancelled")
        self.assertEqual(self.record(), cancelled_record)

    def test_held_execution_lock_running_checkpoint_and_invalid_definition_do_not_block_reading(self):
        self.failed_fixture()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "gate")
            # Events do not need the saved definition or unrelated result JSON.
            journal._db().execute("UPDATE runs SET workflow_json = '{' WHERE id = ?", (self.run_id,))
            journal._db().execute("UPDATE tasks SET result_json = '{' WHERE run_id = ? AND task_id = 'tail'",
                                  (self.run_id,))
            before = journal.events(self.run_id)
        before_bytes = self.database.read_bytes()

        with run_lock(self.database, self.run_id):
            document = self.assert_result(self.events("--limit", 1000))

        self.assertEqual(document["events"], before)
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.database.read_bytes(), before_bytes)
        with Journal(self.database, read_only=True) as journal:
            self.assertEqual(journal.get_run(self.run_id)["status"], "running")
            self.assertEqual(journal.events(self.run_id), before)
            self.assertEqual(journal._db().execute(
                "SELECT status, attempts FROM tasks WHERE run_id = ? AND task_id = 'gate'", (self.run_id,)
            ).fetchone()[:], ("running", 2))

    def test_invalid_bounds_and_cursor_without_limit_are_structured_and_read_only(self):
        self.failed_fixture()
        before = self.record()
        options = (
            ("--after", 0), ("--through", 5),
            ("--limit", 0), ("--limit", 1001), ("--limit", -1),
            ("--limit", 1, "--after", -1), ("--limit", 1, "--through", -1),
            ("--limit", 1, "--after", 1 << 63), ("--limit", 1, "--through", 1 << 63),
            ("--limit", 1, "--after", 6), ("--limit", 1, "--through", 6),
            ("--limit", 1, "--after", 4, "--through", 3),
        )
        for arguments in options:
            with self.subTest(arguments=arguments):
                self.assert_error(self.events(*arguments))
        self.assertEqual(self.record(), before)

    def test_missing_database_and_unknown_run_return_no_partial_stdout_or_creation(self):
        self.assert_error(self.events("--limit", 2))
        self.assertFalse(self.database.parent.exists())
        self.assertEqual(list(self.root.iterdir()), [])
        self.failed_fixture()
        before = self.record()
        self.assert_error(self.events("--limit", 2, run_id="unknown"))
        self.assertEqual(self.record(), before)

    def test_corrupt_later_payload_does_not_break_earlier_page_but_fails_when_requested(self):
        self.failed_fixture()
        with Journal(self.database) as journal:
            journal._db().execute("UPDATE events SET payload_json = '{' WHERE seq = 3")

        first = self.assert_result(self.events("--limit", 1))

        self.assertEqual([event["seq"] for event in first["events"]], [1])
        self.assertTrue(first["page"]["has_more"])
        error = self.assert_error(self.events(
            "--limit", 1, "--after", first["page"]["next_after"],
            "--through", first["page"]["through"],
        ))
        self.assertIn("Invalid JSON", error["error"])
        self.assertEqual(self.assert_result(self.events("--limit", 1)), first)

    def test_backup_keeps_event_page_and_cursor_bytes_identical(self):
        self.failed_fixture()
        expected = self.events("--limit", 2)
        self.assert_result(expected)
        destination = self.root / "backup.sqlite"
        self.assert_result(self.cli("backup", "--db", self.database, "--output", destination))

        copied = self.events("--limit", 2, database=destination)

        self.assert_result(copied)
        self.assertEqual(copied.stdout, expected.stdout)

    def test_isolated_zipapp_returns_same_page_outside_repository(self):
        self.failed_fixture()
        expected = self.events("--limit", 2, "--after", 1, "--through", 4)
        self.assert_result(expected)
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

        document = self.events("--limit", 2, "--after", 1, "--through", 4, command=command)

        self.assert_result(document)
        self.assertEqual(document.stdout, expected.stdout)


if __name__ == "__main__":
    unittest.main()
