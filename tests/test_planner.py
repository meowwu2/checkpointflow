"""Schema, workflow identity, and dependency planning regression tests."""

import copy
import json
from pathlib import Path
import tempfile
import unittest

from checkpointflow.model import (
    Task,
    Workflow,
    WorkflowError,
    canonical_json,
    load_workflow,
    parse_workflow,
    workflow_digest,
)
from checkpointflow.planner import plan


def definition(tasks=None):
    return {
        "version": 1,
        "name": "Daily report",
        "tasks": tasks if tasks is not None else [{"id": "prepare", "op": "write_json"}],
    }


class WorkflowSchemaTests(unittest.TestCase):
    def test_defaults_and_copied_params(self):
        source = definition([{"id": "prepare", "op": "write_json", "params": {"data": [1]}}])
        workflow = parse_workflow(source)
        source["tasks"][0]["params"]["data"].append(2)
        self.assertEqual(workflow.tasks[0], Task("prepare", "write_json", (), {"data": [1]}))

    def test_missing_and_wrong_shape_fields(self):
        for value in (None, [], {}, {"name": " ", "tasks": []}, {"name": "x", "tasks": {}}):
            with self.subTest(value=value), self.assertRaises(WorkflowError):
                parse_workflow(value)

    def test_unknown_fields(self):
        for source in (definition() | {"typo": 1}, definition([{"id": "a", "op": "noop", "param": {}}])):
            with self.subTest(source=source), self.assertRaisesRegex(WorkflowError, "unknown field"):
                parse_workflow(source)

    def test_version_rejects_bool_and_other_numbers(self):
        for version in (True, False, 1.0, 2, "1", None):
            with self.subTest(version=version), self.assertRaisesRegex(WorkflowError, "version"):
                parse_workflow(definition() | {"version": version})

    def test_identifiers_and_operation_validation(self):
        for field in ("id", "op"):
            for value in ("", "1task", "space task", "a" * 65, "a\n", True, None):
                task = {"id": "a", "op": "noop", field: value}
                with self.subTest(field=field, value=value), self.assertRaisesRegex(WorkflowError, field):
                    parse_workflow(definition([task]))

    def test_duplicate_task_ids(self):
        with self.assertRaisesRegex(WorkflowError, "duplicate task ID 'a'"):
            parse_workflow(definition([{"id": "a", "op": "noop"}, {"id": "a", "op": "noop"}]))

    def test_invalid_dependencies_have_actionable_errors(self):
        cases = [
            (["missing"], "unknown dependency.*missing"),
            (["a"], "depend on itself"),
            (["b", "b"], "duplicate dependency 'b'"),
            ("b", "needs: expected an array"),
            ([True], "needs\\[0\\]"),
        ]
        for needs, message in cases:
            with self.subTest(needs=needs), self.assertRaisesRegex(WorkflowError, message):
                parse_workflow(definition([{"id": "a", "op": "noop", "needs": needs}, {"id": "b", "op": "noop"}]))

    def test_json_values_reject_nonfinite_numbers_and_python_only_types(self):
        for value in (float("nan"), float("inf"), float("-inf"), {1: "value"}, (1, 2), {1, 2}, Path("x")):
            with self.subTest(value=value), self.assertRaisesRegex(WorkflowError, "task 'a'.params"):
                parse_workflow(definition([{"id": "a", "op": "noop", "params": {"nested": [value]}}]))

    def test_json_values_allow_shared_containers_but_reject_cycles(self):
        shared = [None, True, 3, 1.25, "你好"]
        parse_workflow(definition([{"id": "a", "op": "noop", "params": {"x": shared, "y": shared}}]))
        shared.append(shared)
        with self.assertRaisesRegex(WorkflowError, "container cycle"):
            parse_workflow(definition([{"id": "a", "op": "noop", "params": {"x": shared}}]))

    def test_loader_reports_path_and_json_line(self):
        temp_root = Path(__file__).resolve().parents[1] / ".local" / "test-temp"
        temp_root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=temp_root) as directory:
            path = Path(directory) / "workflow.json"
            path.write_text('{\n"name": }', encoding="utf-8")
            with self.assertRaisesRegex(WorkflowError, r"workflow\.json:2:"):
                load_workflow(path)
            path.write_text(json.dumps(definition()), encoding="utf-8-sig")
            self.assertEqual(load_workflow(str(path)).name, "Daily report")
            for text in ('{"name":"a","name":"b","tasks":[]}', '{"name":"a","tasks":[],"version":NaN}'):
                path.write_text(text, encoding="utf-8")
                with self.subTest(text=text), self.assertRaises(WorkflowError):
                    load_workflow(path)
            with self.assertRaisesRegex(WorkflowError, "cannot read workflow"):
                load_workflow(Path(directory) / "missing.json")


class WorkflowPlannerTests(unittest.TestCase):
    def test_lexicographic_order_is_reconsidered_after_each_task(self):
        workflow = parse_workflow(definition([
            {"id": "z", "op": "noop"},
            {"id": "b", "op": "noop", "needs": ["a"]},
            {"id": "a", "op": "noop"},
            {"id": "final", "op": "noop", "needs": ["b", "z"]},
        ]))
        self.assertEqual([task.id for task in plan(workflow)], ["a", "b", "z", "final"])

    def test_empty_workflow(self):
        self.assertEqual(plan(parse_workflow(definition([]))), ())

    def test_cycle_reports_actual_loop_without_downstream_tasks(self):
        workflow = parse_workflow(definition([
            {"id": "blocked", "op": "noop", "needs": ["c"]},
            {"id": "c", "op": "noop", "needs": ["b"]},
            {"id": "b", "op": "noop", "needs": ["c"]},
        ]))
        with self.assertRaisesRegex(WorkflowError, "dependency cycle: b -> c -> b"):
            plan(workflow)

    def test_deep_cycles_do_not_need_python_recursion(self):
        tasks = tuple(Task(f"t{i}", "noop", (f"t{(i + 1) % 1200}",)) for i in range(1200))
        with self.assertRaisesRegex(WorkflowError, "dependency cycle"):
            plan(Workflow("deep cycle", tasks))

    def test_direct_dataclass_construction_is_validated(self):
        for workflow in (
            Workflow("bad", (Task("a", "noop", ("missing",)),)),
            Workflow("bad", (Task("a", "noop"), Task("a", "noop"))),
            Workflow("bad", (Task("a", "noop"),), version=True),
        ):
            with self.subTest(workflow=workflow), self.assertRaises(WorkflowError):
                plan(workflow)


class WorkflowFingerprintTests(unittest.TestCase):
    def test_fingerprint_ignores_declaration_dependency_and_object_key_order(self):
        first = definition([
            {"id": "c", "op": "noop", "needs": ["b", "a"], "params": {"z": 1, "a": {"y": 2, "b": 3}}},
            {"id": "a", "op": "noop"},
            {"id": "b", "op": "noop"},
        ])
        second = copy.deepcopy(first)
        second["tasks"].reverse()
        second["tasks"][2]["needs"].reverse()
        second["tasks"][2]["params"] = {"a": {"b": 3, "y": 2}, "z": 1}
        self.assertEqual(canonical_json(parse_workflow(first)), canonical_json(parse_workflow(second)))
        self.assertEqual(workflow_digest(parse_workflow(first)), workflow_digest(parse_workflow(second)))
        self.assertEqual(len(workflow_digest(parse_workflow(first))), 64)

    def test_meaningful_definition_changes_change_fingerprint(self):
        original = definition([{"id": "a", "op": "noop", "params": {"items": [1, 2]}}, {"id": "b", "op": "noop"}])
        digest = workflow_digest(parse_workflow(original))
        variants = []
        renamed = copy.deepcopy(original)
        renamed["name"] = "New name"
        variants.append(renamed)
        changed_op = copy.deepcopy(original)
        changed_op["tasks"][0]["op"] = "write_json"
        variants.append(changed_op)
        changed_list = copy.deepcopy(original)
        changed_list["tasks"][0]["params"]["items"].reverse()
        variants.append(changed_list)
        changed_needs = copy.deepcopy(original)
        changed_needs["tasks"][1]["needs"] = ["a"]
        variants.append(changed_needs)
        for variant in variants:
            with self.subTest(variant=variant):
                self.assertNotEqual(digest, workflow_digest(parse_workflow(variant)))


if __name__ == "__main__":
    unittest.main()
