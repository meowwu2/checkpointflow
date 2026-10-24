"""Exercise persisted artifact checks through the real command line process."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from checkpointflow.journal import Journal


REPOSITORY = Path(__file__).resolve().parents[1]
RECOVERY_WORKFLOW = REPOSITORY / "examples" / "recovery.json"


class IntegrityCliTests(unittest.TestCase):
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
        self.run_id = "integrity-cli"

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

    def start_successful_run(self):
        definition = self.root / "workflow.json"
        definition.write_text(json.dumps({
            "name": "artifact-check",
            "tasks": [
                {"id": "prepare", "op": "write_json",
                 "params": {"path": "input.json", "data": {"value": "original"}}},
                {"id": "digest", "op": "hash_file", "needs": ["prepare"],
                 "params": {"path": "input.json"}},
                {"id": "report", "op": "collect", "needs": ["prepare", "digest"],
                 "params": {"path": "report.json"}},
            ],
        }), encoding="utf-8")
        result = self.assert_result(self.cli(
            "run", definition, "--run-id", self.run_id,
            "--db", self.database, "--workdir", self.workdir,
        ), 0)
        self.assertEqual(result["status"], "succeeded")
        return definition, result

    def persisted_state(self):
        with Journal(self.database) as journal:
            return (journal.get_run(self.run_id), journal.task_states(self.run_id),
                    journal.events(self.run_id))

    def check(self, returncode=0):
        return self.assert_result(self.cli("check", self.run_id, "--db", self.database), returncode)

    def assert_summary(self, report, **counts):
        expected = dict.fromkeys(
            ("checked", "ok", "missing", "modified", "invalid", "unreadable", "not_file"), 0,
        )
        expected.update(counts)
        self.assertEqual(report["summary"], expected)

    def test_check_uses_saved_snapshot_without_changing_completed_run(self):
        definition, completed = self.start_successful_run()
        definition.unlink()
        before = self.persisted_state()
        database_content = self.database.read_bytes()
        artifacts_before = {
            path.name: (path.read_bytes(), path.stat().st_mtime_ns)
            for path in self.workdir.iterdir()
        }

        report = self.check()

        self.assertEqual(report["run_id"], self.run_id)
        self.assertEqual(report["status"], "succeeded")
        self.assertEqual(report["digest"], completed["digest"])
        self.assertIs(report["ok"], True)
        self.assertEqual(report["skipped"], [{"task_id": "digest", "reason": "not_output"}])
        artifacts = {item["task_id"]: item for item in report["artifacts"]}
        self.assertEqual(set(artifacts), {"prepare", "report"})
        for task_id, path in (("prepare", "input.json"), ("report", "report.json")):
            with self.subTest(task=task_id):
                content = artifacts_before[path][0]
                expected = {"bytes": len(content), "sha256": sha256(content).hexdigest()}
                self.assertEqual(artifacts[task_id]["path"], path)
                self.assertEqual(artifacts[task_id]["status"], "ok")
                self.assertEqual(artifacts[task_id]["expected"], expected)
                self.assertEqual(artifacts[task_id]["observed"], expected)
        self.assert_summary(report, checked=2, ok=2)
        self.assertEqual(self.check(), report)
        self.assertEqual(self.persisted_state(), before)
        self.assertEqual(self.database.read_bytes(), database_content)
        self.assertEqual({
            path.name: (path.read_bytes(), path.stat().st_mtime_ns)
            for path in self.workdir.iterdir()
        }, artifacts_before)

    def test_check_detects_same_length_content_change_without_repair(self):
        _, completed = self.start_successful_run()
        source = self.workdir / "input.json"
        original = source.read_bytes()
        changed = original.replace(b"original", b"modified")
        self.assertNotEqual(changed, original)
        self.assertEqual(len(changed), len(original))
        source.write_bytes(changed)
        modified_at = source.stat().st_mtime_ns
        before = self.persisted_state()

        report = self.check(1)

        self.assertIs(report["ok"], False)
        self.assertEqual(report["status"], "succeeded")
        artifacts = {item["task_id"]: item for item in report["artifacts"]}
        self.assertEqual(artifacts["prepare"]["status"], "modified")
        self.assertEqual(artifacts["report"]["status"], "ok")
        expected = completed["tasks"]["prepare"]["result"]
        self.assertEqual(artifacts["prepare"]["expected"], {
            "bytes": expected["bytes"], "sha256": expected["sha256"],
        })
        self.assertEqual(artifacts["prepare"]["observed"], {
            "bytes": len(changed), "sha256": sha256(changed).hexdigest(),
        })
        self.assert_summary(report, checked=2, ok=1, modified=1)
        self.assertEqual(source.read_bytes(), changed)
        self.assertEqual(source.stat().st_mtime_ns, modified_at)
        self.assertEqual(self.persisted_state(), before)

    def test_check_reports_missing_output_and_resume_keeps_successful_checkpoint(self):
        self.start_successful_run()
        output = self.workdir / "report.json"
        output.unlink()
        before = self.persisted_state()

        report = self.check(1)

        artifacts = {item["task_id"]: item for item in report["artifacts"]}
        self.assertEqual(artifacts["report"]["path"], "report.json")
        self.assertEqual(artifacts["report"]["status"], "missing")
        self.assertIsNone(artifacts["report"]["observed"])
        self.assert_summary(report, checked=2, ok=1, missing=1)
        self.assertFalse(output.exists())
        self.assertEqual(self.persisted_state(), before)
        resumed = self.assert_result(self.cli("resume", self.run_id, "--db", self.database), 0)
        self.assertEqual(resumed["status"], "succeeded")
        self.assertEqual(resumed["tasks"]["report"]["attempts"], 1)
        self.assertFalse(output.exists())
        self.assertEqual(self.persisted_state(), before)

    def test_check_reports_directory_in_place_of_output_without_touching_it(self):
        self.start_successful_run()
        output = self.workdir / "report.json"
        output.unlink()
        output.mkdir()
        child = output / "keep.txt"
        child.write_text("preserve this directory", encoding="utf-8")
        before = self.persisted_state()

        report = self.check(1)

        artifact = next(item for item in report["artifacts"] if item["task_id"] == "report")
        self.assertEqual(artifact["status"], "not_file")
        self.assertIsNone(artifact["observed"])
        self.assert_summary(report, checked=2, ok=1, not_file=1)
        self.assertEqual(child.read_text(encoding="utf-8"), "preserve this directory")
        self.assertEqual(self.persisted_state(), before)

    def test_check_failed_run_checks_only_successful_writers(self):
        failed = self.assert_result(self.cli(
            "run", RECOVERY_WORKFLOW, "--run-id", self.run_id,
            "--db", self.database, "--workdir", self.workdir,
        ), 1)
        before = self.persisted_state()

        report = self.check()

        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["digest"], failed["digest"])
        self.assertIs(report["ok"], True)
        self.assertEqual([item["task_id"] for item in report["artifacts"]], ["prepare"])
        self.assertEqual(report["artifacts"][0]["status"], "ok")
        self.assertEqual({item["task_id"]: item["reason"] for item in report["skipped"]}, {
            "gate": "not_output", "digest": "not_output", "report": "not_succeeded",
        })
        self.assert_summary(report, checked=1, ok=1)
        self.assertFalse((self.workdir / "report.json").exists())
        self.assertEqual(self.persisted_state(), before)

    def test_check_missing_database_is_structured_error_without_creation(self):
        error = self.assert_error(
            self.cli("check", self.run_id, "--db", self.database), "WorkflowError",
        )
        self.assertIn("journal", error["error"].lower())
        self.assertFalse(self.database.exists())
        self.assertFalse(self.database.parent.exists())
        self.assertFalse(self.workdir.exists())
        self.assertEqual(list(self.root.iterdir()), [])

    def test_check_unknown_run_is_structured_error_without_changing_existing_run(self):
        self.start_successful_run()
        before = self.persisted_state()
        error = self.assert_error(
            self.cli("check", "unknown", "--db", self.database), "JournalError",
        )
        self.assertIn("Unknown run", error["error"])
        self.assertEqual(self.persisted_state(), before)

    def test_check_invalid_artifact_metadata_is_a_report_not_a_command_failure(self):
        _, completed = self.start_successful_run()
        metadata = dict(completed["tasks"]["prepare"]["result"])
        metadata["bytes"] = True
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute(
                "UPDATE tasks SET result_json = ? WHERE run_id = ? AND task_id = 'prepare'",
                (json.dumps(metadata), self.run_id),
            )
            connection.commit()
        before = self.persisted_state()
        content = (self.workdir / "input.json").read_bytes()

        report = self.check(1)

        self.assertEqual(report["status"], "succeeded")
        self.assertIs(report["ok"], False)
        artifact = next(item for item in report["artifacts"] if item["task_id"] == "prepare")
        self.assertEqual(artifact["status"], "invalid")
        self.assertIsNone(artifact["expected"])
        self.assertIsNone(artifact["observed"])
        self.assertTrue(artifact["error"])
        self.assert_summary(report, checked=2, ok=1, invalid=1)
        self.assertEqual((self.workdir / "input.json").read_bytes(), content)
        self.assertEqual(self.persisted_state(), before)

    def test_check_rejects_tampered_snapshot_without_changing_tasks_or_files(self):
        self.start_successful_run()
        with closing(sqlite3.connect(self.database)) as connection:
            stored = connection.execute(
                "SELECT workflow_json FROM runs WHERE id = ?", (self.run_id,),
            ).fetchone()[0]
            snapshot = json.loads(stored)
            snapshot["workflow"]["name"] = "tampered"
            connection.execute(
                "UPDATE runs SET workflow_json = ? WHERE id = ?",
                (json.dumps(snapshot), self.run_id),
            )
            connection.commit()
        before = self.persisted_state()
        content = (self.workdir / "report.json").read_bytes()

        error = self.assert_error(
            self.cli("check", self.run_id, "--db", self.database), "WorkflowError",
        )

        self.assertIn("fingerprint", error["error"])
        self.assertEqual((self.workdir / "report.json").read_bytes(), content)
        self.assertEqual(self.persisted_state(), before)


if __name__ == "__main__":
    unittest.main()
