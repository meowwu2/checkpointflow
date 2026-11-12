"""Explicit capture emits independent definitions without task execution."""

from hashlib import sha256
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from checkpointflow.baseline import capture_inputs
from checkpointflow.exporting import export_run
from checkpointflow.fingerprints import observe_file
from checkpointflow.integrity import preflight_run
from checkpointflow.model import WorkflowError, canonical_json, parse_workflow, workflow_digest
from checkpointflow.runner import ResumePreflightError, resume_run, run_workflow


class BaselineCaptureTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name).resolve()
        self.root = self.directory / "work"
        self.root.mkdir()
        (self.root / "a.bin").write_bytes(b"alpha")
        (self.root / "b.bin").write_bytes("中文".encode())

    def workflow(self, *tasks):
        return parse_workflow({"name": "capture", "tasks": list(tasks)})

    def reader(self, identity="a", path="a.bin", expected=None):
        params = {"path": path}
        if expected is not None:
            params["expected"] = expected
        return {"id": identity, "op": "hash_file", "params": params}

    def fingerprint(self, content):
        return {"bytes": len(content), "sha256": sha256(content).hexdigest()}

    def test_selected_inputs_only_and_deterministic_independent_definition(self):
        original = self.workflow(self.reader("b", "b.bin"), self.reader(), self.reader("unselected", "absent.bin"))
        before = canonical_json(original)
        files = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.root.iterdir()}
        with mock.patch("checkpointflow.baseline.observe_file", wraps=observe_file) as observer:
            captured = capture_inputs(original, self.root, ("b", "a"))
        self.assertEqual({c.args[0].name for c in observer.call_args_list}, {"a.bin", "b.bin"})
        params = {task.id: task.params for task in captured.tasks}
        self.assertEqual(params["a"]["expected"], self.fingerprint(b"alpha"))
        self.assertEqual(params["b"]["expected"], self.fingerprint("中文".encode()))
        self.assertNotIn("expected", params["unselected"])
        self.assertEqual(canonical_json(original), before)
        self.assertNotEqual(workflow_digest(captured), workflow_digest(original))
        self.assertEqual(canonical_json(captured), canonical_json(capture_inputs(original, self.root, ("a", "b"))))
        params["a"]["expected"]["bytes"] = 99
        self.assertEqual(canonical_json(original), before)
        self.assertEqual({p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.root.iterdir()}, files)
        self.assertFalse((self.directory / ".checkpointflow").exists())

    def test_existing_expected_match_is_idempotent_and_drift_requires_explicit_replacement(self):
        original = self.workflow(self.reader(expected=self.fingerprint(b"alpha")))
        before = canonical_json(original)
        self.assertEqual(canonical_json(capture_inputs(original, self.root, ("a",))), before)
        (self.root / "a.bin").write_bytes(b"ALPHA")
        with self.assertRaisesRegex(WorkflowError, "explicit replacement"):
            capture_inputs(original, self.root, ("a",))
        replacement = capture_inputs(original, self.root, ("a",), replace_expected=True)
        self.assertEqual(replacement.tasks[0].params["expected"], self.fingerprint(b"ALPHA"))
        self.assertNotEqual(workflow_digest(replacement), workflow_digest(original))
        self.assertEqual(canonical_json(original), before)

    def test_invalid_selection_and_options_do_not_probe(self):
        original = self.workflow(self.reader(), {"id": "gate", "op": "fail_once"})
        options = [((), {}), (["a"], {}), (("a", "a"), {}), (("",), {}),
                   (("unknown",), {}), (("gate",), {}), (("a",), {"replace_expected": 1})]
        with mock.patch("checkpointflow.baseline.observe_file", side_effect=AssertionError("invalid selection probed")):
            for selected, extra in options:
                with self.subTest(selected=selected, extra=extra), self.assertRaises(WorkflowError):
                    capture_inputs(original, self.root, selected, **extra)

    def test_entire_dag_and_operation_schema_are_validated_before_capture(self):
        cycle_a, cycle_b = self.reader(), self.reader("b", "b.bin")
        cycle_a["needs"], cycle_b["needs"] = ["b"], ["a"]
        workflows = [self.workflow(cycle_a, cycle_b),
                     self.workflow(self.reader(), {"id": "unsupported", "op": "unknown"}),
                     self.workflow(self.reader(expected={"bytes": True, "sha256": "a" * 64}))]
        with mock.patch("checkpointflow.baseline.observe_file", side_effect=AssertionError("invalid workflow probed")):
            for original in workflows:
                with self.subTest(original=original), self.assertRaises(WorkflowError):
                    capture_inputs(original, self.root, ("a",), replace_expected=True)

    def test_later_missing_file_never_mutates_original_or_creates_partial_state(self):
        original = self.workflow(self.reader(), self.reader("z", "missing.bin"))
        before, listing = canonical_json(original), set(self.directory.rglob("*"))
        with mock.patch("checkpointflow.baseline.observe_file", wraps=observe_file) as observer:
            with self.assertRaisesRegex(WorkflowError, "task 'z'"):
                capture_inputs(original, self.root, ("a", "z"))
            self.assertEqual(observer.call_count, 2)
        self.assertEqual(canonical_json(original), before)
        self.assertEqual(set(self.directory.rglob("*")), listing)
        self.assertTrue(all("expected" not in task.params for task in original.tasks))

    def test_nonregular_and_escaping_inputs_are_rejected_without_opening_contents(self):
        (self.root / "directory").mkdir()
        original = self.workflow(self.reader(path="directory"))
        with mock.patch.object(Path, "open", side_effect=AssertionError("directory opened")):
            with self.assertRaisesRegex(WorkflowError, "regular file"):
                capture_inputs(original, self.root, ("a",))
        outside = self.directory / "outside.bin"
        outside.write_bytes(b"alpha")
        original = self.workflow(self.reader(path="../outside.bin"))
        with mock.patch("checkpointflow.baseline.observe_file", side_effect=AssertionError("escaped file probed")):
            with self.assertRaisesRegex(WorkflowError, "escapes"):
                capture_inputs(original, self.root, ("a",))

    def test_file_observation_failure_and_control_interrupt_keep_original_intact(self):
        original = self.workflow(self.reader())
        before = canonical_json(original)
        with mock.patch("checkpointflow.baseline.observe_file", side_effect=OSError("file changed")):
            with self.assertRaisesRegex(WorkflowError, "file changed") as caught:
                capture_inputs(original, self.root, ("a",))
            self.assertIsInstance(caught.exception.__cause__, OSError)
        with mock.patch("checkpointflow.baseline.observe_file", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                capture_inputs(original, self.root, ("a",))
        self.assertEqual(canonical_json(original), before)

    def test_captured_definition_drives_real_execution_and_guarded_resume(self):
        read = self.reader()
        read["needs"] = ["gate"]
        original = self.workflow({"id": "gate", "op": "fail_once"}, read,
            {"id": "report", "op": "collect", "needs": ["a"], "params": {"path": "report.json"}})
        frozen = capture_inputs(original, self.root, ("a",))
        database = self.directory / "journal.sqlite"
        failed = run_workflow(frozen, database, self.root, "captured")
        self.assertEqual(failed["tasks"]["a"]["attempts"], 0)
        before = export_run(database, "captured")
        (self.root / "a.bin").write_bytes(b"ALPHA")
        self.assertFalse(preflight_run(database, "captured")["ok"])
        with self.assertRaises(ResumePreflightError):
            resume_run(database, "captured", preflight=True)
        self.assertEqual(export_run(database, "captured"), before)
        (self.root / "a.bin").write_bytes(b"alpha")
        success = resume_run(database, "captured", preflight=True, jobs=2)
        self.assertEqual(success["status"], "succeeded")
        self.assertEqual((success["tasks"]["gate"]["attempts"], success["tasks"]["a"]["attempts"]), (2, 1))
        self.assertTrue((self.root / "report.json").is_file())

    def test_path_validation_resolver_errors_are_labelled_before_content_observation(self):
        original = self.workflow(self.reader())
        before = canonical_json(original)
        for target in ("checkpointflow.baseline.Path.resolve", "checkpointflow.baseline.validate_operation"):
            with self.subTest(target=target), \
                    mock.patch(target, side_effect=RuntimeError("resolver symlink loop")), \
                    mock.patch("checkpointflow.baseline.observe_file", side_effect=AssertionError("path error probed contents")):
                with self.assertRaisesRegex(WorkflowError, "cannot validate baseline paths") as caught:
                    capture_inputs(original, self.root, ("a",))
                self.assertIsInstance(caught.exception.__cause__, RuntimeError)
        self.assertEqual(canonical_json(original), before)
