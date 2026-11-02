"""Parallel preflight constrains side effects before any execution state exists."""

import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from checkpointflow.access import validate_parallel_access
from checkpointflow.model import Task, Workflow, WorkflowError, workflow_digest
from checkpointflow.planner import plan


class ParallelAccessTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.root = self.directory / "work"

    def writer(self, task_id, path="shared.json", *, needs=(), op="write_json"):
        params = {"path": path}
        if op == "write_json":
            params["data"] = {"producer": task_id}
        return Task(task_id, op, needs, params)

    def reader(self, task_id, path="shared.json", *, needs=()):
        return Task(task_id, "hash_file", needs, {"path": path})

    def validate(self, *tasks):
        workflow = Workflow("parallel-access", tasks)
        validate_parallel_access(plan(workflow), self.root)

    def test_unordered_writers_of_the_same_target_are_rejected(self):
        for op in ("write_json", "collect"):
            with self.subTest(op=op):
                with self.assertRaisesRegex(WorkflowError, "parallel file access conflict.*'first'.*'second'"):
                    self.validate(self.writer("first"), self.writer("second", op=op))
        self.assertFalse(self.root.exists())
        self.assertEqual(list(self.directory.iterdir()), [])

    def test_unordered_reader_and_writer_are_rejected_in_either_order(self):
        for left, right in ((self.reader("first"), self.writer("second")),
                            (self.writer("first"), self.reader("second"))):
            with self.subTest(first=left.op):
                with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
                    self.validate(left, right)
        self.assertFalse(self.root.exists())

    def test_shared_readers_are_allowed_without_reading_input_contents(self):
        self.root.mkdir()
        source = self.root / "shared.json"
        source.write_bytes(b"content is never read by preflight")
        before = source.read_bytes(), source.stat().st_mtime_ns
        with patch.object(Path, "open", side_effect=AssertionError("preflight read file contents")):
            self.validate(self.reader("first"), self.reader("second"))
        self.assertEqual((source.read_bytes(), source.stat().st_mtime_ns), before)
        self.assertEqual(list(self.root.iterdir()), [source])

    def test_direct_and_transitive_dependencies_order_shared_accesses(self):
        for tasks in (
            (self.writer("first"), self.reader("second", needs=("first",))),
            (self.writer("first"), Task("middle", "fail_once", ("first",)),
             self.reader("second", needs=("middle",))),
            (self.writer("first"), Task("middle", "fail_once", ("first",)),
             self.writer("second", needs=("middle",), op="collect")),
        ):
            with self.subTest(tasks=[task.id for task in tasks]):
                self.validate(*reversed(tasks))
        self.assertFalse(self.root.exists())

    def test_shared_ancestor_does_not_order_sibling_accesses(self):
        with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
            self.validate(Task("source", "fail_once"),
                          self.writer("left", needs=("source",)),
                          self.reader("right", needs=("source",)))

    def test_distinct_siblings_and_nonancestor_prefixes_remain_independent(self):
        tasks = (self.writer("first", "same-parent/first.json"),
                 self.writer("second", "same-parent/second.json"),
                 self.writer("third", "tree.json"),
                 self.reader("fourth", "tree.json-more/child.json"))
        workflow = Workflow("unchanged-identity", tasks)
        before = workflow_digest(workflow)
        validate_parallel_access(plan(workflow), self.root)
        self.assertEqual(workflow_digest(workflow), before)
        self.assertFalse(self.root.exists())
        self.assertEqual(list(self.directory.iterdir()), [])

    def test_ancestor_and_descendant_targets_conflict_when_a_writer_is_unordered(self):
        pairs = ((self.writer("first", "target"), self.reader("second", "target/child.json")),
                 (self.reader("first", "target"), self.writer("second", "target/child.json")),
                 (self.writer("first", "target/child.json"), self.writer("second", "target")))
        for left, right in pairs:
            with self.subTest(left=left.params["path"], right=right.params["path"]):
                with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
                    self.validate(left, right)

    def test_existing_hardlink_aliases_conflict_for_writes_but_allow_readers(self):
        self.root.mkdir()
        source = self.root / "source.json"
        alias = self.root / "alias.json"
        source.write_bytes(b"preserve original bytes")
        try:
            os.link(source, alias)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"hardlink creation is unavailable on this host: {error}")
        if not source.stat().st_dev or not source.stat().st_ino:
            self.skipTest("filesystem does not expose nonzero file identities")
        before = source.read_bytes(), alias.read_bytes()
        with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
            self.validate(self.writer("first", "source.json"), self.reader("second", "alias.json"))
        self.validate(self.reader("first", "source.json"), self.reader("second", "alias.json"))
        self.assertEqual((source.read_bytes(), alias.read_bytes()), before)

    def test_internal_directory_symlink_aliases_use_resolved_paths(self):
        self.root.mkdir()
        target = self.root / "target"
        target.mkdir()
        alias = self.root / "alias"
        try:
            alias.symlink_to(target, target_is_directory=True)
        except (OSError, NotImplementedError) as error:
            self.skipTest(f"symlink creation is unavailable on this host: {error}")
        with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
            self.validate(self.writer("first", "alias/new.json"), self.reader("second", "target/new.json"))
        self.assertFalse((target / "new.json").exists())

    def test_only_available_nonzero_file_identities_alias_distinct_paths(self):
        paths = {self.root / "first.json", self.root / "second.json"}
        original_stat = Path.stat
        for device, inode in ((17, 19), (17, 0), (0, 17), (0, 0)):
            with self.subTest(device=device, inode=inode):
                def metadata(path, *args, **kwargs):
                    if path in paths:
                        return SimpleNamespace(st_dev=device, st_ino=inode)
                    return original_stat(path, *args, **kwargs)

                with patch.object(Path, "stat", metadata):
                    if device and inode:
                        with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
                            self.validate(self.writer("first", "first.json"), self.writer("second", "second.json"))
                    else:
                        self.validate(self.writer("first", "first.json"), self.writer("second", "second.json"))
        self.assertFalse(self.root.exists())

    def test_metadata_permission_failure_propagates_without_creating_paths(self):
        target = self.root / "private" / "out.json"
        original_stat = Path.stat

        def denied(path, *args, **kwargs):
            if path == target:
                raise PermissionError("injected metadata denial")
            return original_stat(path, *args, **kwargs)

        with patch.object(Path, "stat", denied):
            with self.assertRaisesRegex(PermissionError, "metadata denial"):
                self.validate(self.writer("first", "private/out.json"))
        self.assertFalse(self.root.exists())
        self.assertEqual(list(self.directory.iterdir()), [])

    def test_portable_case_keys_reject_conflicts_on_all_platforms(self):
        for left, right in (("Data.json", "data.json"), ("DATA", "data/child.json"),
                            ("Straße.json", "STRASSE.json")):
            with self.subTest(left=left, right=right):
                with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
                    self.validate(self.writer("first", left), self.reader("second", right))
        self.assertFalse(self.root.exists())

    def test_unicode_normalization_aliases_are_conservatively_rejected(self):
        for left, right in (("café.json", "cafe\u0301.json"),
                            ("CAFÉ", "cafe\u0301/child.json")):
            with self.subTest(left=left, right=right):
                with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
                    self.validate(self.writer("first", left), self.reader("second", right))
        self.assertFalse(self.root.exists())

    def test_ambiguous_components_are_rejected_before_path_resolution(self):
        for value in ("target.", "target ", "parent./out.json", "parent /out.json", "file:stream"):
            with self.subTest(value=value), \
                 patch("checkpointflow.operations.safe_path", side_effect=AssertionError("resolved unsafe name")), \
                 patch("checkpointflow.access.safe_path", side_effect=AssertionError("resolved unsafe name")):
                with self.assertRaisesRegex(WorkflowError, "ambiguous component"):
                    self.validate(self.writer("first", value))
        self.assertFalse(self.root.exists())

    def test_existing_target_does_not_hide_the_original_ambiguous_spelling(self):
        self.root.mkdir()
        target = self.root / "target"
        target.write_bytes(b"preserve target")
        for value in ("target.", "target ", "target:metadata"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(WorkflowError, "ambiguous component"):
                    self.validate(self.writer("first", value), self.reader("second", "target"))
        self.assertEqual(target.read_bytes(), b"preserve target")
        self.assertEqual(list(self.root.iterdir()), [target])

    def test_portable_keys_still_allow_multiple_readers_of_case_aliases(self):
        self.validate(self.reader("first", "Data.json"), self.reader("second", "data.json"))
        self.assertFalse(self.root.exists())

    def test_normalized_parent_traversal_uses_the_canonical_conflict_target(self):
        for value in ("nested/../shared.json", "./shared.json"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(WorkflowError, "parallel file access conflict"):
                    self.validate(self.writer("first", value), self.reader("second", "shared.json"))
        self.assertFalse(self.root.exists())

    def test_unknown_operation_and_invalid_builtin_params_are_not_assumed_safe(self):
        for task in (Task("unknown", "future_operation"), Task("invalid", "hash_file", params={})):
            with self.subTest(task=task.id):
                with self.assertRaises(WorkflowError):
                    self.validate(task)
        self.assertFalse(self.root.exists())


if __name__ == "__main__":
    unittest.main()
