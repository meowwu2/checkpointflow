"""Exercise stable, read-only run exports through independent CLI processes."""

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

from checkpointflow.journal import Journal
from checkpointflow.locking import run_lock
from checkpointflow.model import canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]


class ExportCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "export-cli"
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["CHECKPOINTFLOW_EXPORT_TEST_SECRET"] = "must-not-appear-in-run-export"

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

    def assert_error(self, process):
        self.assertEqual(process.returncode, 2, process.stderr or process.stdout)
        self.assertEqual(process.stdout, "")
        self.assertNotIn("Traceback", process.stderr)
        error = json.loads(process.stderr)
        self.assertTrue(error["error"])
        self.assertTrue(error["type"])
        return error

    def start_run(self, policy=None, *, run_id=None, workdir=None, name="export-workflow"):
        run_id = self.run_id if run_id is None else run_id
        workdir = self.workdir if workdir is None else workdir
        gate = {"id": "gate", "op": "fail_once", "needs": ["prepare"]}
        if policy is not None:
            gate["retry"] = policy
        data = {"name": name, "tasks": [
            {"id": "report", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
            {"id": "prepare", "op": "write_json",
             "params": {"path": "input.json", "data": {"value": "kept"}}},
            gate,
        ]}
        definition = self.root / f"{run_id}.json"
        definition.write_text(json.dumps(data), encoding="utf-8")
        exit_code = 0 if policy is not None and policy["max_attempts"] >= 2 else 1
        result = self.assert_result(self.cli(
            "run", definition, "--db", self.database, "--workdir", workdir, "--run-id", run_id,
        ), exit_code)
        return definition, parse_workflow(data), result

    def snapshot(self, run_id=None):
        run_id = self.run_id if run_id is None else run_id
        with Journal(self.database, read_only=True) as journal:
            return journal.get_run(run_id), journal.task_states(run_id), journal.events(run_id)

    def test_failed_legacy_run_exports_complete_stable_format_without_changing_state(self):
        _, workflow, failed = self.start_run()
        before = self.snapshot()
        database_content = self.database.read_bytes()
        source = self.workdir / "input.json"
        source_state = source.read_bytes(), source.stat().st_mtime_ns

        process = self.cli("export", self.run_id, "--db", self.database)
        document = self.assert_result(process)

        self.assertEqual(set(document), {"format", "format_version", "run", "tasks", "events"})
        self.assertEqual(document["format"], "checkpointflow.run-export")
        self.assertEqual(document["format_version"], 1)
        self.assertEqual(document["run"], {
            "id": self.run_id, "status": "failed", "digest": failed["digest"],
            "workflow": json.loads(canonical_json(workflow)), "workdir": str(self.workdir.resolve()),
        })
        self.assertEqual(list(document["tasks"]), ["gate", "prepare", "report"])
        self.assertEqual(document["tasks"], failed["tasks"])
        self.assertEqual(document["events"], before[2])
        self.assertNotIn(self.environment["CHECKPOINTFLOW_EXPORT_TEST_SECRET"], process.stdout)
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(self.database.read_bytes(), database_content)
        self.assertEqual((source.read_bytes(), source.stat().st_mtime_ns), source_state)

    def test_retry_success_and_exhaustion_both_export_with_exit_zero(self):
        for limit, run_id, status in ((2, "auto", "succeeded"), (1, "exhausted", "failed")):
            with self.subTest(limit=limit):
                _, workflow, result = self.start_run(
                    {"max_attempts": limit}, run_id=run_id, workdir=self.root / run_id,
                )
                before = self.snapshot(run_id)

                document = self.assert_result(self.cli("export", run_id, "--db", self.database))

                self.assertEqual(document["run"]["status"], status)
                self.assertEqual(document["run"]["workflow"], json.loads(canonical_json(workflow)))
                self.assertEqual(document["tasks"], result["tasks"])
                self.assertEqual(document["tasks"]["gate"]["attempts"], limit)
                expected_kind = "task_retry_scheduled" if limit == 2 else "task_retry_exhausted"
                self.assertIn(expected_kind, [event["kind"] for event in document["events"]])
                self.assertEqual(document["events"], before[2])
                self.assertEqual(self.snapshot(run_id), before)

    def test_export_needs_neither_source_definition_nor_artifacts_and_does_not_recreate_workdir(self):
        definition, _, _ = self.start_run()
        original = self.cli("export", self.run_id, "--db", self.database)
        self.assert_result(original)
        before = self.snapshot()
        definition.unlink()
        (self.workdir / "input.json").unlink()
        self.workdir.rmdir()

        process = self.cli("export", self.run_id, "--db", self.database)

        self.assert_result(process)
        self.assertEqual(process.stdout, original.stdout)
        self.assertFalse(definition.exists())
        self.assertFalse(self.workdir.exists())
        self.assertEqual(self.snapshot(), before)

    def test_export_is_allowed_while_run_execution_lock_is_held(self):
        self.start_run()
        before = self.snapshot()
        original = self.cli("export", self.run_id, "--db", self.database)
        self.assert_result(original)

        with run_lock(self.database, self.run_id):
            process = self.cli("export", self.run_id, "--db", self.database)
            self.assert_result(process)

        self.assertEqual(process.stdout, original.stdout)
        self.assertEqual(self.snapshot(), before)

    def test_other_runs_are_filtered_sequence_gaps_and_repeat_or_backup_output_are_preserved(self):
        self.start_run()
        self.start_run(run_id="other", workdir=self.root / "other-work",
                       name="private-other-run-marker")
        completed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database))
        self.assertEqual(completed["status"], "succeeded")
        before = self.snapshot()

        first = self.cli("export", self.run_id, "--db", self.database)
        document = self.assert_result(first)
        second = self.cli("export", self.run_id, "--db", self.database)
        self.assert_result(second)

        self.assertEqual(first.stdout, second.stdout)
        self.assertNotIn("private-other-run-marker", first.stdout)
        self.assertEqual(document["events"], before[2])
        sequences = [event["seq"] for event in document["events"]]
        self.assertEqual(sequences, sorted(set(sequences)))
        self.assertTrue(any(right - left > 1 for left, right in zip(sequences, sequences[1:])))
        destination = self.root / "export-copy.sqlite"
        self.assert_result(self.cli("backup", "--db", self.database, "--output", destination))
        copied = self.cli("export", self.run_id, "--db", destination)
        self.assert_result(copied)
        self.assertEqual(copied.stdout, first.stdout)
        self.assertEqual(self.snapshot(), before)

    def test_running_checkpoint_is_exported_without_recovery_or_workdir_creation(self):
        workflow = parse_workflow({"name": "running", "tasks": [{"id": "gate", "op": "fail_once"}]})
        stored = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                             "workdir": str(self.workdir)})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), stored, ("gate",))
            journal.start_task(self.run_id, "gate")
        before = self.snapshot()

        document = self.assert_result(self.cli("export", self.run_id, "--db", self.database))

        self.assertEqual(document["run"]["status"], "running")
        self.assertEqual(document["tasks"]["gate"]["status"], "running")
        self.assertEqual(document["tasks"]["gate"]["attempts"], 1)
        self.assertEqual([event["kind"] for event in document["events"]], ["run_created", "task_started"])
        self.assertFalse(self.workdir.exists())
        self.assertEqual(list(self.database.parent.glob("*.lock")), [])
        self.assertEqual(self.snapshot(), before)

    def test_missing_corrupt_and_unsupported_databases_return_only_structured_errors(self):
        self.assert_error(self.cli("export", self.run_id, "--db", self.database))
        self.assertFalse(self.database.parent.exists())
        self.assertEqual(list(self.root.iterdir()), [])
        corrupt = self.root / "corrupt.sqlite"
        corrupt.write_bytes(b"this is not a SQLite journal")
        self.assert_error(self.cli("export", self.run_id, "--db", corrupt))
        self.assertEqual(corrupt.read_bytes(), b"this is not a SQLite journal")
        for version in (0, 999):
            with self.subTest(version=version):
                database = self.root / f"version-{version}.sqlite"
                with closing(sqlite3.connect(database)) as connection:
                    connection.execute("CREATE TABLE unrelated (value INTEGER)")
                    connection.execute(f"PRAGMA user_version = {version}")
                    connection.commit()
                content = database.read_bytes()
                self.assert_error(self.cli("export", self.run_id, "--db", database))
                self.assertEqual(database.read_bytes(), content)

    def test_unknown_run_and_invalid_stored_snapshots_produce_no_partial_stdout(self):
        _, workflow, _ = self.start_run()
        original = self.snapshot()
        self.assert_error(self.cli("export", "unknown", "--db", self.database))
        self.assertEqual(self.snapshot(), original)
        canonical = json.loads(canonical_json(workflow))
        tampered = dict(canonical, name="fingerprint-does-not-match")
        snapshots = ["{", "[]", "{}",
                     json.dumps({"workflow": canonical, "workdir": "relative/path"}),
                     json.dumps({"workflow": tampered, "workdir": str(self.workdir)})]
        for stored in snapshots:
            with self.subTest(snapshot=stored):
                with closing(sqlite3.connect(self.database)) as connection:
                    connection.execute("UPDATE runs SET workflow_json = ? WHERE id = ?", (stored, self.run_id))
                    connection.commit()
                before = self.snapshot()
                self.assert_error(self.cli("export", self.run_id, "--db", self.database))
                self.assertEqual(self.snapshot(), before)

    def test_task_identity_mismatch_is_rejected_without_export_or_repair(self):
        self.start_run()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute(
                "INSERT INTO tasks (run_id, task_id, position, status) VALUES (?, 'unexpected', 99, 'pending')",
                (self.run_id,),
            )
            connection.commit()
        before = self.snapshot()

        self.assert_error(self.cli("export", self.run_id, "--db", self.database))

        self.assertEqual(self.snapshot(), before)
        self.assertEqual(before[1]["unexpected"]["status"], "pending")

    def test_non_json_metadata_in_text_column_is_a_structured_export_error(self):
        self.start_run({"max_attempts": 2})
        with closing(sqlite3.connect(self.database)) as connection:
            # SQLite's TEXT affinity does not prevent a BLOB being stored.
            connection.execute("UPDATE events SET created_at = ? WHERE run_id = ?",
                               (sqlite3.Binary(b"not-text"), self.run_id))
            connection.commit()
        before = self.snapshot()
        result = self.cli("export", self.run_id, "--db", self.database)
        self.assert_error(result)
        self.assertEqual(json.loads(result.stderr)["type"], "TypeError")
        self.assertEqual(self.snapshot(), before)

    def test_export_encoding_failure_is_structured_without_partial_stdout(self):
        from contextlib import redirect_stderr, redirect_stdout
        import io
        from unittest.mock import patch
        from checkpointflow.cli import main

        # Inject an encoder failure after the record was read successfully;
        # a shallow error reply must still be encoded and no prefix printed.
        record = {"format": "checkpointflow.run-export", "format_version": 1}
        encode = json.dumps

        def fail_record(value, **options):
            if value is record:
                raise RecursionError("export result exceeds encoder nesting limit")
            return encode(value, **options)

        output, errors = io.StringIO(), io.StringIO()
        with patch("checkpointflow.cli.export_run", return_value=record), \
             patch("checkpointflow.cli.json.dumps", side_effect=fail_record), \
             redirect_stdout(output), redirect_stderr(errors):
            result = main(["export", "deep", "--db", str(self.database)])
        self.assertEqual(result, 2)
        self.assertEqual(output.getvalue(), "")
        self.assertEqual(json.loads(errors.getvalue())["type"], "RecursionError")
        self.assertNotIn("Traceback", errors.getvalue())

    def test_isolated_zipapp_exports_the_same_document_and_bytes(self):
        self.start_run({"max_attempts": 2})
        expected = self.cli("export", self.run_id, "--db", self.database)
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

        exported = self.cli("export", self.run_id, "--db", self.database, command=command)

        self.assertEqual(self.assert_result(exported), json.loads(expected.stdout))
        self.assertEqual(exported.stdout, expected.stdout)


if __name__ == "__main__":
    unittest.main()
