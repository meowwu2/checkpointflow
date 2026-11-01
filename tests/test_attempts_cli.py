"""Exercise historical attempt reports through independent offline processes."""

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

from checkpointflow.journal import Journal, _ADD_RETRY_DEADLINE, _RUNS_V3, _SCHEMA
from checkpointflow.locking import run_lock
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]


class AttemptsCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "attempts-cli"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"
        self.environment["CHECKPOINTFLOW_ATTEMPTS_SECRET"] = "must-not-be-in-report"

    def cli(self, *arguments, command=None):
        command = [sys.executable, "-m", "checkpointflow"] if command is None else command
        return subprocess.run(
            [*command, *(str(argument) for argument in arguments)], cwd=self.root,
            env=self.environment, capture_output=True, text=True, encoding="utf-8", timeout=20,
        )

    def attempts(self, *options, task="gate", run_id=None, database=None, command=None):
        return self.cli(
            "attempts", self.run_id if run_id is None else run_id, "--task", task,
            "--db", self.database if database is None else database, *options, command=command,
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

    def initialize(self, tasks=None):
        tasks = [{"id": "gate", "op": "fail_once"}] if tasks is None else tasks
        workflow = parse_workflow({"name": "historical-attempts", "tasks": tasks})
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), snapshot,
                                   tuple(task.id for task in workflow.tasks))
        return workflow

    def raw_record(self):
        with closing(sqlite3.connect(self.database)) as connection:
            return tuple(connection.execute(f"SELECT * FROM {table} ORDER BY 1,2").fetchall()
                         for table in ("runs", "tasks", "events"))

    def test_real_failure_and_resume_keep_original_error_and_success_history(self):
        definition = self.root / "workflow.json"
        definition.write_text(json.dumps({"name": "real-attempts", "tasks": [
            {"id": "gate", "op": "fail_once"},
            {"id": "report", "op": "collect", "needs": ["gate"], "params": {"path": "out.json"}},
        ]}), encoding="utf-8")
        self.assert_result(self.cli("run", definition, "--db", self.database,
                                    "--workdir", self.workdir, "--run-id", self.run_id), 1)
        failed = self.assert_result(self.attempts())
        self.assertEqual(len(failed["attempts"]), 1)
        self.assertEqual(failed["attempts"][0]["status"], "failed")
        original_error = failed["attempts"][0]["error"]
        self.assertIn("RetryableOperationError", original_error)
        definition.unlink()
        self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        before = self.raw_record()

        process = self.attempts()
        complete = self.assert_result(process)

        self.assertEqual(set(complete), {"run_id", "task_id", "attempts", "page"})
        self.assertEqual(complete["run_id"], self.run_id)
        self.assertEqual(complete["task_id"], "gate")
        self.assertEqual([item["attempt"] for item in complete["attempts"]], [1, 2])
        self.assertEqual([item["status"] for item in complete["attempts"]], ["failed", "succeeded"])
        self.assertEqual(complete["attempts"][0]["error"], original_error)
        self.assertIsNone(complete["attempts"][1]["error"])
        self.assertTrue(all(item["end_seq"] > item["start_seq"] for item in complete["attempts"]))
        self.assertEqual(complete["page"]["limit"], 100)
        self.assertNotIn("must-not-be-in-report", process.stdout)
        self.assertNotIn(str(self.workdir), process.stdout)
        self.assertEqual(self.attempts().stdout, process.stdout)
        self.assertEqual(self.raw_record(), before)

    def test_fixed_boundary_preserves_unfinished_outcome_after_later_finish_and_retry(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "gate")
        first = self.assert_result(self.attempts("--limit", 1))
        self.assertEqual(first["attempts"][0]["status"], "recorded_running")
        self.assertIsNone(first["attempts"][0]["end_seq"])
        self.assertIsNone(first["attempts"][0]["elapsed_seconds"])
        through = first["page"]["through"]
        with Journal(self.database) as journal:
            journal.fail_task(self.run_id, "gate", "committed after captured prefix")
            journal.start_task(self.run_id, "gate")
            journal.succeed_task(self.run_id, "gate", {"large": "result omitted"})
            journal.finish_run(self.run_id, "succeeded")
        before = self.raw_record()

        captured = self.assert_result(self.attempts("--limit", 1, "--through", through))
        fresh = self.assert_result(self.attempts())

        self.assertEqual(captured, first)
        self.assertEqual([item["status"] for item in fresh["attempts"]], ["failed", "succeeded"])
        self.assertEqual(self.raw_record(), before)

    def test_cursor_roundtrip_keeps_start_sequences_across_other_tasks_and_runs(self):
        self.initialize([{"id": "gate", "op": "fail_once"}, {"id": "other", "op": "fail_once"}])
        with Journal(self.database) as journal:
            journal.initialize_run("outside", "unused", "{}", ())
            journal.start_task(self.run_id, "gate")
            journal.start_task(self.run_id, "other")
            journal.fail_task(self.run_id, "gate", "first failure")
            journal.fail_task(self.run_id, "other", "not selected")
            journal.start_task(self.run_id, "gate")
            journal.recover_interrupted(self.run_id)
            journal.start_task(self.run_id, "gate")
            journal.succeed_task(self.run_id, "gate", {"kept": True})
        expected = self.assert_result(self.attempts())
        captured = []
        after, through = 0, None
        while True:
            options = ["--limit", 1, "--after", after]
            if through is not None:
                options += ["--through", through]
            page = self.assert_result(self.attempts(*options))
            through = page["page"]["through"]
            captured.extend(page["attempts"])
            if not page["page"]["has_more"]:
                self.assertIsNone(page["page"]["next_after"])
                break
            after = page["page"]["next_after"]
            self.assertEqual(after, page["attempts"][-1]["start_seq"])
        self.assertEqual(captured, expected["attempts"])
        self.assertEqual([item["status"] for item in captured], ["failed", "interrupted", "succeeded"])
        self.assertTrue(all(right["start_seq"] > left["start_seq"] + 1
                            for left, right in zip(captured, captured[1:])))
        endpoint = self.assert_result(self.attempts("--after", through, "--through", through))
        self.assertEqual(endpoint["attempts"], [])

    def test_process_crash_is_only_reported_interrupted_after_real_resume_records_it(self):
        self.initialize()
        script = """import os, sys
from pathlib import Path
from checkpointflow.journal import Journal
from checkpointflow.locking import run_lock
database = Path(sys.argv[1])
with run_lock(database, sys.argv[2]), Journal(database) as journal:
    journal.start_task(sys.argv[2], 'gate')
    os._exit(93)
"""
        crashed = self.cli(self.database, self.run_id, command=[sys.executable, "-c", script])
        self.assertEqual(crashed.returncode, 93, crashed.stderr)
        before = self.raw_record()
        with run_lock(self.database, self.run_id):
            unfinished = self.assert_result(self.attempts())
        self.assertEqual(unfinished["attempts"][0]["status"], "recorded_running")
        self.assertEqual(self.raw_record(), before)
        self.assertFalse(self.workdir.exists())

        self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        resumed = self.assert_result(self.attempts())

        self.assertEqual([item["status"] for item in resumed["attempts"]], ["interrupted", "succeeded"])
        self.assertEqual([item["attempt"] for item in resumed["attempts"]], [1, 2])
        self.assertIsNone(resumed["attempts"][0]["error"])

    def test_bad_saved_definition_result_and_success_payload_do_not_block_history(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "gate")
            journal.succeed_task(self.run_id, "gate", {"private": "must-not-be-in-report"})
            journal._db().execute("UPDATE runs SET workflow_json = '{' WHERE id = ?", (self.run_id,))
            journal._db().execute("UPDATE tasks SET result_json = '{' WHERE run_id = ?", (self.run_id,))
            journal._db().execute("UPDATE events SET payload_json = '{' WHERE kind = 'task_succeeded'")
        before = self.database.read_bytes()

        report = self.assert_result(self.attempts())

        self.assertEqual(report["attempts"][0]["status"], "succeeded")
        self.assertEqual(self.database.read_bytes(), before)
        self.assertFalse(self.workdir.exists())

    def test_invalid_ranges_and_missing_identifiers_do_not_create_or_change_state(self):
        self.assert_error(self.attempts())
        self.assertFalse(self.database.parent.exists())
        self.initialize()
        before = self.raw_record()
        self.assert_error(self.attempts(run_id="missing"))
        self.assert_error(self.attempts(task="missing"))
        for options in (("--limit", 0), ("--limit", 1001), ("--limit", -1),
                        ("--after", -1), ("--through", -1), ("--after", 1 << 63),
                        ("--through", 1 << 63), ("--after", 2), ("--through", 2),
                        ("--after", 1, "--through", 0)):
            with self.subTest(options=options):
                self.assert_error(self.attempts(*options))
        missing_task = self.cli("attempts", self.run_id, "--db", self.database)
        self.assertEqual(missing_task.returncode, 2)
        self.assertEqual(missing_task.stdout, "")
        self.assertNotIn("Traceback", missing_task.stderr)
        self.assertEqual(self.raw_record(), before)

    def test_cancelled_run_with_no_attempts_returns_an_empty_page_without_resuming(self):
        self.initialize()
        self.assert_result(self.cli("cancel", self.run_id, "--db", self.database))
        before = self.raw_record()

        report = self.assert_result(self.attempts())

        self.assertEqual(report["attempts"], [])
        self.assertFalse(report["page"]["has_more"])
        self.assertIsNone(report["page"]["next_after"])
        self.assertEqual(self.raw_record(), before)
        self.assertFalse(self.workdir.exists())

    def test_relevant_payload_corruption_is_a_structured_error_without_partial_output(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "gate")
            journal.fail_task(self.run_id, "gate", "real failure")
            journal._db().execute("UPDATE events SET payload_json = '{' WHERE kind = 'task_failed'")
        before = self.database.read_bytes()

        self.assert_error(self.attempts())

        self.assertEqual(self.database.read_bytes(), before)

    def test_true_legacy_schemas_return_original_timestamps_and_wall_elapsed_without_upgrade(self):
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
                                       "VALUES (?, 'not-needed', '{', 'failed')", (self.run_id,))
                    connection.execute("INSERT INTO tasks (run_id, task_id, position, status, attempts, result_json) "
                                       "VALUES (?, 'gate', 0, 'failed', 1, '{')", (self.run_id,))
                    for kind, payload, stamp in (
                        ("task_started", '{"attempt":1}', "2026-10-31T21:00:00+08:00"),
                        ("task_failed", '{"error":"old failure"}', "2026-10-31T13:00:02+00:00"),
                    ):
                        connection.execute("INSERT INTO events (run_id, kind, task_id, payload_json, created_at) "
                                           "VALUES (?, ?, 'gate', ?, ?)", (self.run_id, kind, payload, stamp))
                    connection.commit()
                before = path.read_bytes()

                report = self.assert_result(self.attempts(database=path))

                attempt = report["attempts"][0]
                self.assertEqual(attempt["status"], "failed")
                self.assertEqual(attempt["started_at"], "2026-10-31T21:00:00+08:00")
                self.assertEqual(attempt["finished_at"], "2026-10-31T13:00:02+00:00")
                self.assertEqual(attempt["elapsed_seconds"], 2.0)
                self.assertIsNone(attempt["time_issue"])
                self.assertEqual(attempt["error"], "old failure")
                self.assertEqual(path.read_bytes(), before)
                with closing(sqlite3.connect(path)) as connection:
                    self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], version)

    def test_isolated_zipapp_returns_identical_history_outside_repository(self):
        self.initialize()
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "gate")
            journal.fail_task(self.run_id, "gate", "retained")
        expected = self.attempts()
        self.assert_result(expected)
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

        isolated = self.attempts(command=command)

        self.assert_result(isolated)
        self.assertEqual(isolated.stdout, expected.stdout)
        self.assertFalse(self.workdir.exists())


if __name__ == "__main__":
    unittest.main()
