"""Behavior of the read-only evidence report used before a recovery."""

from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

from checkpointflow.integrity import check_run, preflight_run
from checkpointflow.journal import Journal, _SCHEMA
from checkpointflow.locking import run_lock
from checkpointflow.model import WorkflowError, parse_workflow, workflow_digest
from checkpointflow.runner import run_workflow


class PreflightTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name).resolve()
        self.database = self.directory / "journal.sqlite"
        self.workdir = self.directory / "work"
        self.workdir.mkdir()
        self.run_id = "preflight"

    def run_tasks(self, *tasks):
        workflow = parse_workflow({"name": "preflight", "tasks": list(tasks)})
        return run_workflow(workflow, self.database, self.workdir, self.run_id)

    def start_reader(self, declared_path="input.bin"):
        return self.run_tasks({"id": "reader", "op": "hash_file",
                               "params": {"path": declared_path}})

    def journal_state(self):
        with Journal(self.database, read_only=True) as journal:
            return journal.read_run_snapshot(self.run_id), journal.events(self.run_id)

    def test_report_combines_outputs_and_historical_inputs_with_direct_dependents(self):
        source = self.workdir / "input.bin"
        source.write_bytes(b"before")
        run = self.run_tasks(
            {"id": "zz-indirect", "op": "fail_once", "needs": ["a-report"]},
            {"id": "z-gate", "op": "fail_once", "needs": ["reader"]},
            {"id": "reader", "op": "hash_file", "params": {"path": "./input.bin"}},
            {"id": "a-report", "op": "collect", "needs": ["reader"],
             "params": {"path": "report.json"}},
            {"id": "z-next", "op": "hash_file", "needs": ["z-gate"],
             "params": {"path": "future.bin"}},
        )
        self.assertEqual(run["status"], "failed")
        before = self.journal_state()
        self.assertTrue(preflight_run(self.database, self.run_id)["ok"])
        source.write_bytes(b"after!")  # Same size; a byte count alone would miss the change.
        report_file = self.workdir / "report.json"
        expected_artifact = report_file.read_bytes(), report_file.stat().st_mtime_ns
        with run_lock(self.database, self.run_id):
            report = preflight_run(self.database, self.run_id)
        self.assertFalse(report["ok"])
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["digest"], run["digest"])
        self.assertEqual(report["artifacts"], check_run(self.database, self.run_id)["artifacts"])
        self.assertEqual(report["inputs"], [{
            "task_id": "reader", "path": "input.bin", "declared_path": "./input.bin",
            "resolved_path": "input.bin", "status": "modified",
            "expected": {"bytes": 6, "sha256": sha256(b"before").hexdigest()},
            "observed": {"bytes": 6, "sha256": sha256(b"after!").hexdigest()},
            "dependents": [{"task_id": "a-report", "status": "succeeded"},
                           {"task_id": "z-gate", "status": "failed"}],
        }])
        self.assertEqual(report["unobserved_inputs"], [
            {"task_id": "z-next", "declared_path": "future.bin",
             "status": "pending", "dependents": []},
        ])
        self.assertEqual(report["summary"], {
            "checked": 2, "ok": 1, "missing": 0, "modified": 1, "invalid": 0,
            "unreadable": 0, "not_file": 0, "retargeted": 0, "unobserved_inputs": 1,
        })
        self.assertEqual(self.journal_state(), before)
        self.assertEqual((report_file.read_bytes(), report_file.stat().st_mtime_ns), expected_artifact)
        self.assertFalse((self.workdir / "future.bin").exists())

    def test_failed_input_has_no_fingerprint_even_if_a_file_now_exists(self):
        self.assertEqual(self.start_reader()["status"], "failed")
        (self.workdir / "input.bin").write_bytes(b"appeared later")
        before = self.journal_state()
        with mock.patch.object(Path, "open", side_effect=AssertionError("unobserved input opened")):
            report = preflight_run(self.database, self.run_id)
        self.assertTrue(report["ok"])
        self.assertEqual(report["inputs"], [])
        self.assertEqual(report["summary"]["checked"], 0)
        self.assertEqual(report["unobserved_inputs"], [
            {"task_id": "reader", "declared_path": "input.bin", "status": "failed", "dependents": []},
        ])
        self.assertEqual(self.journal_state(), before)

    def test_missing_input_and_directory_replacement_have_distinct_statuses(self):
        source = self.workdir / "input.bin"
        source.write_bytes(b"input")
        self.start_reader()
        source.unlink()
        missing = preflight_run(self.database, self.run_id)
        self.assertFalse(missing["ok"])
        self.assertEqual(missing["inputs"][0]["status"], "missing")
        source.mkdir()
        with mock.patch.object(Path, "open", side_effect=AssertionError("directory opened")):
            non_file = preflight_run(self.database, self.run_id)
        self.assertFalse(non_file["ok"])
        self.assertEqual(non_file["inputs"][0]["status"], "not_file")
        self.assertIsNone(non_file["inputs"][0]["observed"])

    def test_resolved_path_change_is_reported_before_content_is_opened(self):
        original = self.workdir / "input.bin"
        replacement = self.workdir / "replacement.bin"
        original.write_bytes(b"same")
        replacement.write_bytes(b"same")
        self.start_reader()
        with mock.patch("checkpointflow.integrity.safe_path", return_value=replacement), \
                mock.patch.object(Path, "open", side_effect=AssertionError("retargeted input opened")):
            report = preflight_run(self.database, self.run_id)
        self.assertFalse(report["ok"])
        self.assertEqual(report["summary"]["retargeted"], 1)
        self.assertEqual(report["inputs"], [{
            "task_id": "reader", "path": "input.bin", "declared_path": "input.bin",
            "resolved_path": "replacement.bin", "status": "retargeted",
            "expected": {"bytes": 4, "sha256": sha256(b"same").hexdigest()},
            "observed": None, "dependents": [],
        }])

    def test_retargeted_input_rejects_identical_bytes_and_an_outside_target(self):
        # A colon is ordinary in a POSIX filename reached through an alias.
        original = self.workdir / ("original.bin" if os.name == "nt" else "C:original.bin")
        replacement = self.workdir / "replacement.bin"
        outside = self.directory / "outside.bin"
        for path in (original, replacement, outside):
            path.write_bytes(b"identical")
        alias = self.workdir / "alias.bin"
        try:
            alias.symlink_to(original)
        except OSError as exc:
            self.skipTest(f"symbolic links unavailable: {exc}")
        self.start_reader("alias.bin")
        same = preflight_run(self.database, self.run_id)["inputs"][0]
        self.assertEqual((same["path"], same["resolved_path"], same["status"]),
                         (original.name, original.name, "ok"))
        for target, status, resolved in ((replacement, "retargeted", "replacement.bin"),
                                         (outside, "invalid", None)):
            with self.subTest(status=status):
                alias.unlink()
                alias.symlink_to(target)
                with mock.patch.object(Path, "open", side_effect=AssertionError("alias target opened")):
                    report = preflight_run(self.database, self.run_id)
                self.assertFalse(report["ok"])
                entry = report["inputs"][0]
                self.assertEqual(entry["path"], original.name)
                self.assertEqual(entry["declared_path"], "alias.bin")
                self.assertEqual(entry["resolved_path"], resolved)
                self.assertEqual(entry["status"], status)
                self.assertIsNone(entry["observed"])

    def test_malformed_input_metadata_is_invalid_without_opening_files(self):
        (self.workdir / "input.bin").write_bytes(b"input")
        recorded = self.start_reader()["tasks"]["reader"]["result"]
        invalid_values = (
            None, {**recorded, "bytes": True}, {**recorded, "sha256": "a"},
            {**recorded, "path": "../outside.bin"}, {**recorded, "path": "./input.bin"},
            {**recorded, "path": "bad\0path"},
        )
        for result in invalid_values:
            with self.subTest(result=result):
                with closing(sqlite3.connect(self.database)) as connection:
                    connection.execute("UPDATE tasks SET result_json = ? WHERE task_id = 'reader'",
                                       (json.dumps(result),))
                    connection.commit()
                with mock.patch.object(Path, "open", side_effect=AssertionError("invalid metadata opened")):
                    report = preflight_run(self.database, self.run_id)
                self.assertFalse(report["ok"])
                entry = report["inputs"][0]
                self.assertEqual(entry["status"], "invalid")
                self.assertIsNone(entry["expected"])
                self.assertIsNone(entry["observed"])

    def test_pinned_definition_is_validated_before_file_probes(self):
        (self.workdir / "input.bin").write_bytes(b"input")
        self.start_reader()
        with closing(sqlite3.connect(self.database)) as connection:
            connection.execute("UPDATE runs SET workflow_digest = 'incorrect'")
            connection.commit()
        with mock.patch.object(Path, "open", side_effect=AssertionError("untrusted definition opened")):
            with self.assertRaisesRegex(WorkflowError, "fingerprint"):
                preflight_run(self.database, self.run_id)

    def test_real_v1_input_fingerprint_is_read_without_migration(self):
        (self.workdir / "input.bin").write_bytes(b"old input")
        definition = {"name": "legacy", "tasks": [
            {"id": "reader", "op": "hash_file", "params": {"path": "input.bin"}},
        ]}
        digest = workflow_digest(parse_workflow(definition))
        snapshot = {"workflow": definition, "workdir": str(self.workdir)}
        result = {"path": "input.bin", "bytes": 9, "sha256": sha256(b"old input").hexdigest()}
        with closing(sqlite3.connect(self.database)) as connection:
            for statement in _SCHEMA:
                connection.execute(statement)
            connection.execute("PRAGMA user_version = 1")
            connection.execute("INSERT INTO runs VALUES (?, ?, ?, 'succeeded')",
                               (self.run_id, digest, json.dumps(snapshot)))
            connection.execute("INSERT INTO tasks VALUES (?, 'reader', 0, 'succeeded', 1, ?, NULL)",
                               (self.run_id, json.dumps(result)))
            connection.commit()
        before = self.database.read_bytes()
        report = preflight_run(self.database, self.run_id)
        self.assertTrue(report["ok"])
        self.assertEqual(report["inputs"][0]["status"], "ok")
        self.assertEqual(report["inputs"][0]["observed"], {"bytes": 9, "sha256": result["sha256"]})
        self.assertEqual(self.database.read_bytes(), before)
        with closing(sqlite3.connect(self.database)) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone(), (1,))
