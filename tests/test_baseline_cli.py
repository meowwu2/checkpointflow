"""The baseline CLI emits runnable JSON only after complete successful capture."""

from contextlib import redirect_stderr, redirect_stdout
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from checkpointflow.cli import main
from checkpointflow.model import canonical_json, load_workflow, parse_workflow


REPOSITORY = Path(__file__).resolve().parents[1]


class BaselineCliTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.work = self.directory / "work"
        self.work.mkdir()
        self.source = self.work / "input.bin"
        self.source.write_bytes(b"alpha")
        self.definition = self.directory / "workflow.json"
        self.data = {"name": "baseline-cli", "tasks": [
            {"id": "gate", "op": "fail_once"},
            {"id": "reader", "op": "hash_file", "needs": ["gate"], "params": {"path": "input.bin"}},
        ]}
        self.environment = os.environ.copy()
        self.environment["PYTHONPATH"] = str(REPOSITORY)
        self.environment["PYTHONIOENCODING"] = "utf-8"

    def save(self):
        self.definition.write_text(json.dumps(self.data), encoding="utf-8")

    def process(self, *args):
        return subprocess.run([sys.executable, "-m", "checkpointflow", *map(str, args)],
                              cwd=self.directory, env=self.environment, capture_output=True,
                              encoding="utf-8", timeout=20)

    def capture(self, expected=0, *extra):
        result = self.process("baseline", self.definition, "--workdir", self.work, "--task", "reader", *extra)
        self.assertEqual(result.returncode, expected, result.stderr or result.stdout)
        if result.stderr:
            self.assertEqual(result.stdout, "")
            self.assertNotIn("Traceback", result.stderr)
            return json.loads(result.stderr)
        return json.loads(result.stdout)

    def test_raw_output_loads_plans_and_runs_with_pinned_definition(self):
        self.save()
        source_metadata = self.definition.read_bytes(), self.definition.stat().st_mtime_ns
        input_metadata = self.source.read_bytes(), self.source.stat().st_mtime_ns
        captured = self.capture()
        self.assertEqual(set(captured), {"name", "tasks", "version"})
        expected = {"bytes": 5, "sha256": sha256(b"alpha").hexdigest()}
        self.assertEqual(next(t for t in captured["tasks"] if t["id"] == "reader")["params"]["expected"], expected)
        self.assertFalse((self.directory / ".checkpointflow").exists())
        self.assertEqual((self.definition.read_bytes(), self.definition.stat().st_mtime_ns), source_metadata)
        self.assertEqual((self.source.read_bytes(), self.source.stat().st_mtime_ns), input_metadata)
        pinned = self.directory / "pinned.json"
        pinned.write_text(json.dumps(captured), encoding="utf-8")
        self.assertEqual(canonical_json(load_workflow(pinned)), canonical_json(parse_workflow(captured)))
        planned = self.process("plan", pinned, "--workdir", self.work)
        self.assertEqual(planned.returncode, 0, planned.stderr)
        database = self.directory / "journal.sqlite"
        failed = self.process("run", pinned, "--db", database, "--workdir", self.work, "--run-id", "captured")
        self.assertEqual(failed.returncode, 1, failed.stderr)
        self.definition.unlink()
        pinned.unlink()
        restored = self.process("resume", "captured", "--db", database, "--preflight", "--jobs", 2)
        self.assertEqual(restored.returncode, 0, restored.stderr)
        self.assertEqual(json.loads(restored.stdout)["tasks"]["reader"]["result"], {"path": "input.bin", **expected})

    def test_existing_expected_requires_explicit_replacement_and_source_is_unchanged(self):
        self.data["tasks"][1]["params"]["expected"] = {"bytes": 5, "sha256": sha256(b"ALPHA").hexdigest()}
        self.save()
        before = self.definition.read_bytes(), self.definition.stat().st_mtime_ns
        error = self.capture(2)
        self.assertEqual(error["type"], "WorkflowError")
        self.assertIn("explicit replacement", error["error"])
        replacement = self.capture(0, "--replace-expected")
        self.assertEqual(next(t for t in replacement["tasks"] if t["id"] == "reader")["params"]["expected"]["sha256"], sha256(b"alpha").hexdigest())
        self.assertEqual((self.definition.read_bytes(), self.definition.stat().st_mtime_ns), before)

    def test_late_failure_emits_no_partial_workflow_and_writes_no_state(self):
        self.data["tasks"].append({"id": "z_missing", "op": "hash_file", "params": {"path": "missing.bin"}})
        self.save()
        before = self.definition.read_bytes()
        error = self.capture(2, "--task", "z_missing")
        self.assertEqual(error["type"], "WorkflowError")
        self.assertEqual(self.definition.read_bytes(), before)
        self.assertFalse((self.directory / ".checkpointflow").exists())
        self.assertFalse((self.work / "missing.bin").exists())

    def test_duplicate_unknown_and_non_hash_selection_are_structured_errors(self):
        self.save()
        for extra in (("--task", "reader"), ("--task", "missing"), ("--task", "gate")):
            with self.subTest(extra=extra):
                self.assertEqual(self.capture(2, *extra)["type"], "WorkflowError")
        result = self.process("baseline", self.definition, "--workdir", self.work)
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("Traceback", result.stderr)

    def test_help_and_validated_matching_repeat_keep_same_definition(self):
        self.save()
        first = self.capture()
        self.data = first
        self.save()
        repeated = self.capture()
        self.assertEqual(canonical_json(parse_workflow(first)), canonical_json(parse_workflow(repeated)))
        result = self.process("baseline", "--help")
        self.assertEqual(result.returncode, 0)
        help_text = " ".join(result.stdout.split())
        self.assertIn("only after all captures succeed", help_text)
        self.assertIn("not a cross-file snapshot or execution history", help_text)

    def test_resolver_runtime_error_is_structured_exit_two_without_traceback(self):
        self.save()
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr), \
                mock.patch("checkpointflow.baseline.Path.resolve", side_effect=RuntimeError("resolver symlink loop")):
            code = main(["baseline", str(self.definition), "--workdir", str(self.work), "--task", "reader"])
        self.assertEqual(code, 2)
        self.assertEqual(stdout.getvalue(), "")
        error = json.loads(stderr.getvalue())
        self.assertEqual(error["type"], "WorkflowError")
        self.assertIn("cannot validate baseline paths", error["error"])
        self.assertNotIn("Traceback", stderr.getvalue())
