from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from checkpointflow.model import Task, Workflow, WorkflowError
from checkpointflow.operations import execute_operation
from checkpointflow.runner import run_workflow


class OperationPublicationTests(unittest.TestCase):
    def setUp(self):
        base = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.root = self.directory / "work"

    def publish(self, op="write_json", *, data=None, policy=None, attempt=1):
        params = {"path": "nested/result.json"}
        if op == "write_json":
            params["data"] = data
        if policy is not None:
            params["on_conflict"] = policy
        return execute_operation(Task("publish", op, params=params), self.root,
                                 attempt, data if op == "collect" else {})

    def target(self):
        return self.root / "nested" / "result.json"

    def test_identical_canonical_json_preserves_file_and_metadata(self):
        first = self.publish(data={"z": 2, "a": "中文"})
        expected = '{\n  "a": "中文",\n  "z": 2\n}\n'.encode("utf-8")
        self.assertEqual(self.target().read_bytes(), expected)
        os.utime(self.target(), ns=(1_600_000_000_000_000_000,) * 2)
        before = self.target().stat().st_mtime_ns
        for policy in ("replace", "error"):
            with self.subTest(policy=policy), mock.patch(
                    "checkpointflow.operations.os.replace") as replace:
                repeated = self.publish(data={"a": "中文", "z": 2},
                                        policy=policy, attempt=2)
                replace.assert_not_called()
                self.assertEqual(repeated, first)
                self.assertEqual(self.target().stat().st_mtime_ns, before)
        self.assertEqual(first, {"path": "nested/result.json", "bytes": len(expected),
                                 "sha256": sha256(expected).hexdigest()})

    def test_default_policy_replaces_different_content(self):
        self.publish(data={"value": "old"})
        result = self.publish(data={"value": "new"})
        self.assertEqual(json.loads(self.target().read_bytes()), {"value": "new"})
        self.assertEqual(result["sha256"], sha256(self.target().read_bytes()).hexdigest())
        self.assertEqual(list(self.target().parent.glob(".checkpoint-*")), [])

    def test_error_policy_creates_absent_target(self):
        self.publish(data=[1, 2], policy="error")
        self.assertEqual(json.loads(self.target().read_bytes()), [1, 2])

    def test_error_policy_preserves_different_existing_bytes(self):
        for op in ("write_json", "collect"):
            with self.subTest(op=op):
                self.target().parent.mkdir(parents=True, exist_ok=True)
                # Semantically equal JSON with different bytes is still a conflict.
                original = b'{"value": 1}'
                self.target().write_bytes(original)
                before = self.target().stat().st_mtime_ns
                with mock.patch("checkpointflow.operations.os.replace") as replace:
                    with self.assertRaisesRegex(WorkflowError, "conflict.*result.json"):
                        self.publish(op, data={"value": 1}, policy="error")
                    replace.assert_not_called()
                self.assertEqual(self.target().read_bytes(), original)
                self.assertEqual(self.target().stat().st_mtime_ns, before)
                self.assertEqual(list(self.target().parent.glob(".checkpoint-*")), [])

    def test_collect_retry_reuses_identical_dependency_results(self):
        inputs = {"prepare": {"bytes": 4, "sha256": "a"}, "gate": {"attempt": 2}}
        first = self.publish("collect", data=inputs)
        before = self.target().stat().st_mtime_ns
        with mock.patch("checkpointflow.operations.os.replace") as replace:
            second = self.publish("collect", data=dict(reversed(list(inputs.items()))),
                                  policy="error", attempt=2)
        replace.assert_not_called()
        self.assertEqual(second, first)
        self.assertEqual(self.target().stat().st_mtime_ns, before)
        self.assertEqual(json.loads(self.target().read_bytes()), inputs)

    def test_collect_default_policy_replaces_changed_dependency_results(self):
        self.publish("collect", data={"prepare": {"bytes": 1}})
        self.publish("collect", data={"prepare": {"bytes": 2}})
        self.assertEqual(json.loads(self.target().read_bytes()), {"prepare": {"bytes": 2}})

    def test_error_before_replacement_cleans_temp_and_preserves_original(self):
        for op in ("write_json", "collect"):
            with self.subTest(op=op):
                self.target().parent.mkdir(parents=True, exist_ok=True)
                original = b"previous published artifact\n"
                self.target().write_bytes(original)
                before = self.target().stat().st_mtime_ns

                def deny_replace(temporary, target):
                    self.assertEqual(Path(target), self.target())
                    self.assertEqual(json.loads(Path(temporary).read_bytes()), {"ready": True})
                    self.assertEqual(self.target().read_bytes(), original)
                    raise PermissionError("injected publication failure")

                with mock.patch("checkpointflow.operations.os.replace", side_effect=deny_replace):
                    with self.assertRaisesRegex(PermissionError, "injected publication failure"):
                        self.publish(op, data={"ready": True})
                self.assertEqual(self.target().read_bytes(), original)
                self.assertEqual(self.target().stat().st_mtime_ns, before)
                self.assertEqual(list(self.target().parent.glob(".checkpoint-*")), [])

    def test_size_mismatch_does_not_open_existing_output(self):
        self.target().parent.mkdir(parents=True)
        with self.target().open("wb") as stream:
            stream.truncate(64 * 1024 * 1024)
        with mock.patch.object(Path, "open", side_effect=AssertionError("unexpected file read")):
            with self.assertRaisesRegex(WorkflowError, "conflict"):
                self.publish(data={}, policy="error")

    def test_identical_large_output_is_compared_with_bounded_reads(self):
        data = "x" * (2 * 1024 * 1024 + 7)
        self.publish(data=data)
        original_open = Path.open
        requests = []

        class RecordingReader:
            def __init__(self, stream):
                self.stream = stream

            def __enter__(self):
                self.stream.__enter__()
                return self

            def __exit__(self, *args):
                return self.stream.__exit__(*args)

            def read(self, size):
                requests.append(size)
                return self.stream.read(size)

        def record_open(path, *args, **kwargs):
            stream = original_open(path, *args, **kwargs)
            return RecordingReader(stream)

        with mock.patch.object(Path, "open", record_open), mock.patch(
                "checkpointflow.operations.os.replace") as replace:
            self.publish(data=data, policy="error")
        replace.assert_not_called()
        self.assertTrue(requests)
        self.assertTrue(all(0 < request <= 1024 * 1024 for request in requests))
        self.assertEqual(sum(requests), self.target().stat().st_size)

    def test_existing_directory_is_rejected_without_creating_tempfile(self):
        self.target().mkdir(parents=True)
        with mock.patch("checkpointflow.operations.tempfile.mkstemp") as temporary:
            with self.assertRaisesRegex(WorkflowError, "regular file"):
                self.publish(data={})
        temporary.assert_not_called()
        self.assertTrue(self.target().is_dir())

    @unittest.skipUnless(hasattr(os, "mkfifo"), "named pipes require POSIX")
    def test_named_pipe_is_rejected_before_open(self):
        self.target().parent.mkdir(parents=True)
        os.mkfifo(self.target())
        with mock.patch.object(Path, "open", side_effect=AssertionError("must not open FIFO")):
            with self.assertRaisesRegex(WorkflowError, "regular file"):
                self.publish(data={})

    def test_invalid_conflict_policy_fails_before_creating_state(self):
        for op in ("write_json", "collect"):
            for policy in (None, True, 0, [], {}, "", "REPLACE", "ignore"):
                with self.subTest(op=op, policy=policy):
                    params = {"path": "nested/result.json", "on_conflict": policy}
                    if op == "write_json":
                        params["data"] = {}
                    workflow = Workflow("invalid", (Task("bad", op, params=params),))
                    database = self.directory / "journal.sqlite"
                    with self.assertRaisesRegex(WorkflowError, "on_conflict"):
                        run_workflow(workflow, database, self.root, "invalid")
                    self.assertFalse(database.exists())
                    self.assertFalse(self.root.exists())

    def test_unknown_and_missing_fields_fail_before_creating_state(self):
        invalid = [
            ("write_json", {"path": "result.json"}),
            ("write_json", {"path": "result.json", "data": {}, "other": True}),
            ("collect", {}),
            ("collect", {"path": "result.json", "data": {}}),
            ("hash_file", {}),
            ("hash_file", {"path": "result.json", "on_conflict": "replace"}),
            ("fail_once", {"on_conflict": "error"}),
        ]
        for op, params in invalid:
            with self.subTest(op=op, params=params):
                workflow = Workflow("invalid", (Task("bad", op, params=params),))
                database = self.directory / "journal.sqlite"
                with self.assertRaises(WorkflowError):
                    run_workflow(workflow, database, self.root, "invalid")
                self.assertFalse(database.exists())
                self.assertFalse(self.root.exists())

    def test_invalid_paths_and_parameter_objects_have_no_side_effects(self):
        for params in ([], None, "path", {"path": 1, "data": {}},
                       {"path": "../escape.json", "data": {}}):
            with self.subTest(params=params):
                with self.assertRaises(WorkflowError):
                    execute_operation(Task("bad", "write_json", params=params),
                                      self.root, 1, {})
                self.assertFalse(self.root.exists())
                self.assertFalse((self.directory / "escape.json").exists())

    def test_unserializable_data_is_rejected_before_state_creation(self):
        for data in (float("nan"), object(), "\ud800"):
            with self.subTest(data=repr(data)):
                with self.assertRaises(WorkflowError):
                    self.publish(data=data)
                self.assertFalse(self.root.exists())


if __name__ == "__main__":
    unittest.main()
