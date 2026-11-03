"""A newly created parent must not turn a valid Windows path into an escape."""

import json
import os
from pathlib import Path, PureWindowsPath
import tempfile
import unittest
from unittest.mock import patch

from checkpointflow.model import Task, Workflow, WorkflowError
from checkpointflow.operations import (
    _ordinary_windows_component, _resolution_key, execute_operation, safe_path,
)
from checkpointflow.runner import run_workflow


class ResolutionNamespaceTests(unittest.TestCase):
    def test_only_resolved_dos_and_complete_unc_namespaces_are_equated(self):
        pairs = (
            (r"\\?\C:\work\nested\output.json", r"C:\work\nested\output.json"),
            (r"\\?\UNC\server\share\work\output.json", r"\\server\share\work\output.json"),
        )
        for extended, ordinary in pairs:
            with self.subTest(path=extended):
                self.assertEqual(_resolution_key(PureWindowsPath(extended)), PureWindowsPath(ordinary))
                self.assertEqual(_resolution_key(PureWindowsPath(ordinary)), PureWindowsPath(ordinary))
        for device in (r"\\.\C:\work\file", r"\\?\Volume{test}\work\file",
                       r"\\?\GLOBALROOT\Device\HarddiskVolume1\file", r"\\?\UNC\server"):
            with self.subTest(path=device):
                self.assertEqual(_resolution_key(PureWindowsPath(device)), PureWindowsPath(device))

    def test_rebasing_must_not_change_extended_only_file_names(self):
        for component in ("file.", "file ", "stream:part", "NUL", "Nul.json", "COM1.txt",
                          "LPT²", "CONIN$", "conout$.txt", "bad?name", "control\x01"):
            with self.subTest(component=component):
                self.assertFalse(_ordinary_windows_component(component))
        for component in ("input.json", "nested", "COM10.txt", "LPT0", "名字.json"):
            with self.subTest(component=component):
                self.assertTrue(_ordinary_windows_component(component))


class SafePathResolutionTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name).resolve()
        self.root = self.directory / "work"
        self.root.mkdir()

    def test_missing_nested_file_is_confined_and_true_traversal_is_rejected(self):
        target = safe_path(self.root, "missing/deeper/file.json")
        self.assertEqual(target, self.root / "missing" / "deeper" / "file.json")
        self.assertFalse(target.parent.exists())
        for value in ("..", "../outside.json", ".", "missing/../.."):
            with self.subTest(value=value):
                with self.assertRaisesRegex(WorkflowError, "escapes"):
                    safe_path(self.root, value)

    @unittest.skipUnless(os.name == "nt", "requires Windows realpath error codes")
    def test_parent_creation_between_error3_and_error2_keeps_the_root_namespace(self):
        import ntpath
        target = self.root / "inputs" / "file.json"
        original = ntpath._getfinalpathname
        errors = []
        created = False

        def create_parent_during_resolution(path):
            nonlocal created
            try:
                return original(path)
            except OSError as error:
                if str(path) == str(target):
                    errors.append(error.winerror)
                    if not created and error.winerror == 3:
                        created = True
                        target.parent.mkdir()
                raise

        with patch("ntpath._getfinalpathname", create_parent_during_resolution):
            received = safe_path(self.root, "inputs/file.json")
        self.assertTrue(created)
        self.assertIn(3, errors)
        self.assertIn(2, errors)
        self.assertEqual(received, target)
        self.assertEqual(received.relative_to(self.root), Path("inputs/file.json"))
        self.assertFalse(received.exists())

    @unittest.skipUnless(os.name == "nt", "requires native extended Windows paths")
    def test_extended_root_retains_long_path_and_literal_name_namespace(self):
        root = Path("\\\\?\\" + str(self.root))
        long_root = root.joinpath(*("long-directory-" + "x" * 45 for _ in range(5)))
        self.assertGreater(len(str(long_root)), 260)
        for selected in (root, long_root):
            for value in ("nested/file.json", "nested/literal.", "nested/literal "):
                with self.subTest(root=str(selected), value=value):
                    result = safe_path(selected, value)
                    self.assertTrue(str(result).startswith("\\\\?\\"))
                    self.assertEqual(result.relative_to(selected), Path(value))

    @unittest.skipUnless(os.name == "nt", "requires native extended Windows paths")
    def test_root_resolution_prefix_change_preserves_caller_and_publication_metadata(self):
        extended_root = Path("\\\\?\\" + str(self.root))
        extended_target = extended_root / "nested" / "file.json"
        task = Task("write", "write_json", params={"path": "nested/file.json", "data": {"v": 1}})
        # Both root and candidate can retain the prefix, even though the
        # caller's ordinary root still denotes exactly the same directory.
        with patch.object(Path, "resolve", side_effect=(
                extended_root, extended_target, extended_root, extended_target)):
            metadata = execute_operation(task, self.root, 1, {})
        self.assertEqual(metadata["path"], "nested/file.json")
        self.assertEqual(json.loads((self.root / "nested/file.json").read_bytes()), {"v": 1})

    def test_a_resolved_root_relocation_is_not_replaced_by_the_original_alias(self):
        actual = self.directory / "actual"
        candidate = actual / "file.json"
        with patch.object(Path, "resolve", side_effect=(actual, candidate)):
            result = safe_path(self.root, "file.json")
        self.assertEqual(result, candidate)

    @unittest.skipUnless(os.name == "nt", "requires native extended Windows paths")
    def test_ordinary_root_rejects_real_escape_and_unrepresentable_resolved_alias(self):
        for candidate in (
            Path("\\\\?\\" + str(self.directory / "outside.json")),
            Path("\\\\?\\" + str(self.root / "literal.")),
            Path("\\\\?\\" + str(self.root / "NUL.json")),
            Path(r"\\?\GLOBALROOT\Device\HarddiskVolume1\outside.json"),
        ):
            for resolved_root in (self.root, Path("\\\\?\\" + str(self.root))):
                with self.subTest(candidate=str(candidate), resolved_root=str(resolved_root)):
                    # This also models a real symlink whose resolved name has
                    # meaning only in the extended Windows namespace.
                    with patch.object(Path, "resolve", side_effect=(resolved_root, candidate)):
                        with self.assertRaises(WorkflowError):
                            safe_path(self.root, "link.json")

    def test_parallel_sibling_outputs_can_create_a_shared_missing_parent(self):
        for repetition in range(4):
            root = self.directory / f"parallel-{repetition}"
            workflow = Workflow("shared-parent", tuple(
                Task(f"w{number:02}", "write_json", params={
                    "path": f"inputs/{number:02}.json", "data": {"number": number},
                }) for number in range(12)
            ))
            result = run_workflow(
                workflow, self.directory / f"journal-{repetition}.sqlite", root,
                f"parent-{repetition}", jobs=4,
            )
            self.assertEqual(result["status"], "succeeded")
            self.assertTrue(all(state["attempts"] == 1 for state in result["tasks"].values()))
            for number in range(12):
                self.assertEqual(json.loads((root / f"inputs/{number:02}.json").read_bytes()),
                                 {"number": number})


if __name__ == "__main__":
    unittest.main()
