"""Opt-in retry definitions preserve legacy identities and validate before runs."""

from dataclasses import FrozenInstanceError
import json
import unittest

from checkpointflow.model import (
    RetryPolicy,
    Task,
    Workflow,
    WorkflowError,
    canonical_json,
    parse_workflow,
    workflow_digest,
)
from checkpointflow.planner import plan


def definition(retry):
    return {"name": "retry-example", "tasks": [{"id": "gate", "op": "fail_once", "retry": retry}]}


def legacy_definition():
    return {
        "name": "Daily report",
        "tasks": [
            {"id": "publish", "op": "collect", "needs": ["prepare", "gate"],
             "params": {"path": "report.json"}},
            {"id": "prepare", "op": "write_json",
             "params": {"path": "data.json", "data": {"value": 3, "message": "你好"}}},
            {"id": "gate", "op": "fail_once", "needs": ["prepare"]},
        ],
    }


class RetryModelTests(unittest.TestCase):
    def test_policy_defaults_and_frozen_dataclass(self):
        policy = RetryPolicy()
        self.assertEqual(policy.max_attempts, 1)
        self.assertEqual(policy.delay_seconds, 0.0)
        self.assertIs(type(policy.delay_seconds), float)
        with self.assertRaises(FrozenInstanceError):
            policy.max_attempts = 2

    def test_absent_policy_stays_none_for_json_and_legacy_python_construction(self):
        workflow = parse_workflow({"name": "legacy", "tasks": [{"id": "gate", "op": "fail_once"}]})
        self.assertIsNone(workflow.tasks[0].retry)
        self.assertIsNone(Task("gate", "fail_once").retry)
        self.assertNotIn("retry", json.loads(canonical_json(workflow))["tasks"][0])

    def test_policy_requires_explicit_maximum_but_defaults_delay(self):
        workflow = parse_workflow(definition({"max_attempts": 3}))
        self.assertEqual(workflow.tasks[0].retry, RetryPolicy(3, 0.0))
        with self.assertRaisesRegex(WorkflowError, r"task 'gate'\.retry\.max_attempts"):
            parse_workflow(definition({}))
        with self.assertRaisesRegex(WorkflowError, "max_attempts"):
            parse_workflow(definition({"delay_seconds": 1}))

    def test_policy_shape_unknown_fields_and_null_are_rejected(self):
        for invalid in (None, True, 3, [], "automatic", {"max_attempts": 2, "backoff": 1}):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(WorkflowError, r"task 'gate'\.retry"):
                parse_workflow(definition(invalid))

    def test_attempt_cap_rejects_bool_float_and_out_of_range_values(self):
        for invalid in (True, False, 0, -1, 101, 10**1000, 1.0, "2", None):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(WorkflowError, "max_attempts"):
                parse_workflow(definition({"max_attempts": invalid}))
        for maximum in (1, 100):
            with self.subTest(maximum=maximum):
                self.assertEqual(
                    parse_workflow(definition({"max_attempts": maximum})).tasks[0].retry.max_attempts,
                    maximum,
                )

    def test_delay_rejects_bool_nonfinite_and_out_of_range_values(self):
        invalid_delays = (
            True, False, None, "0", [], -0.01, 60.01, 10**1000,
            float("nan"), float("inf"), float("-inf"),
        )
        for invalid in invalid_delays:
            with self.subTest(invalid=invalid), self.assertRaisesRegex(WorkflowError, "delay_seconds"):
                parse_workflow(definition({"max_attempts": 2, "delay_seconds": invalid}))

    def test_delay_boundaries_and_fractional_values_normalize_to_float(self):
        for delay in (0, 0.0, -0.0, 0.125, 60, 60.0):
            with self.subTest(delay=delay):
                policy = parse_workflow(definition({"max_attempts": 2, "delay_seconds": delay})).tasks[0].retry
                self.assertIs(type(policy.delay_seconds), float)
                self.assertEqual(policy.delay_seconds, delay)

    def test_programmatic_policy_roundtrips_and_normalizes(self):
        workflow = Workflow("retry-example", (Task("gate", "fail_once", (), {}, RetryPolicy(3, 2)),))
        normalized = parse_workflow(json.loads(canonical_json(workflow)))
        self.assertEqual(normalized.tasks[0].retry, RetryPolicy(3, 2.0))
        self.assertIs(type(normalized.tasks[0].retry.delay_seconds), float)
        self.assertEqual(plan(workflow), normalized.tasks)
        self.assertEqual(canonical_json(normalized), canonical_json(workflow))

    def test_programmatic_wrong_policy_types_and_invalid_fields_are_rejected(self):
        invalid_policies = (
            {"max_attempts": 2}, 2, True, (), object(),
            RetryPolicy(0), RetryPolicy(101), RetryPolicy(True), RetryPolicy(1.0),
            RetryPolicy(2, True), RetryPolicy(2, -1), RetryPolicy(2, 61),
            RetryPolicy(2, float("nan")), RetryPolicy(2, float("inf")),
        )
        for policy in invalid_policies:
            workflow = Workflow("invalid", (Task("gate", "fail_once", retry=policy),))
            for validator in (canonical_json, plan):
                with self.subTest(policy=policy, validator=validator.__name__), self.assertRaisesRegex(WorkflowError, "retry"):
                    validator(workflow)


class RetryIdentityTests(unittest.TestCase):
    def test_legacy_empty_definition_keeps_pre_retry_canonical_bytes_and_digest(self):
        workflow = parse_workflow({"name": "empty", "tasks": []})
        self.assertEqual(canonical_json(workflow), '{"name":"empty","tasks":[],"version":1}')
        self.assertEqual(workflow_digest(workflow), "b24461365010c31be5d06253e486d8a23fb5edbef92bfc60ebd8e7567e7d4958")

    def test_legacy_definition_keeps_pre_retry_canonical_bytes_and_digest(self):
        workflow = parse_workflow(legacy_definition())
        # Captured from the pre-retry model, including Unicode escaping and task sorting.
        expected = (
            '{"name":"Daily report","tasks":['
            '{"id":"gate","needs":["prepare"],"op":"fail_once","params":{}},'
            '{"id":"prepare","needs":[],"op":"write_json","params":'
            r'{"data":{"message":"\u4f60\u597d","value":3},"path":"data.json"}},'
            '{"id":"publish","needs":["gate","prepare"],"op":"collect",'
            '"params":{"path":"report.json"}}],"version":1}'
        )
        self.assertEqual(canonical_json(workflow), expected)
        self.assertEqual(workflow_digest(workflow), "6ac70630f5046826cc4db6ab806e4b72b8d3efde99d6011a8bc903964e496b8b")

    def test_explicit_one_attempt_policy_is_retained_and_changes_identity(self):
        legacy = parse_workflow({"name": "retry-example", "tasks": [{"id": "gate", "op": "fail_once"}]})
        opted_in = parse_workflow(definition({"max_attempts": 1}))
        self.assertEqual(
            json.loads(canonical_json(opted_in))["tasks"][0]["retry"],
            {"max_attempts": 1, "delay_seconds": 0.0},
        )
        self.assertNotEqual(workflow_digest(legacy), workflow_digest(opted_in))
        self.assertEqual(opted_in.tasks[0].retry, RetryPolicy())

    def test_retry_values_change_identity_and_equivalent_numbers_share_identity(self):
        baseline = workflow_digest(parse_workflow(definition({"max_attempts": 2})))
        for equivalent in (
            {"max_attempts": 2, "delay_seconds": 0},
            {"delay_seconds": 0.0, "max_attempts": 2},
            {"max_attempts": 2, "delay_seconds": -0.0},
        ):
            with self.subTest(equivalent=equivalent):
                self.assertEqual(baseline, workflow_digest(parse_workflow(definition(equivalent))))
        for changed in ({"max_attempts": 3}, {"max_attempts": 2, "delay_seconds": 0.5}):
            with self.subTest(changed=changed):
                self.assertNotEqual(baseline, workflow_digest(parse_workflow(definition(changed))))
        integer_delay = parse_workflow(definition({"max_attempts": 2, "delay_seconds": 1}))
        float_delay = parse_workflow(definition({"max_attempts": 2, "delay_seconds": 1.0}))
        self.assertEqual(canonical_json(integer_delay), canonical_json(float_delay))

    def test_retry_roundtrip_retains_identity_when_task_declarations_are_reordered(self):
        source = legacy_definition()
        source["tasks"][2]["retry"] = {"max_attempts": 3, "delay_seconds": 0.25}
        original = parse_workflow(source)
        source["tasks"].reverse()
        reordered = parse_workflow(source)
        restored = parse_workflow(json.loads(canonical_json(original)))
        self.assertEqual(workflow_digest(original), workflow_digest(reordered))
        self.assertEqual(workflow_digest(original), workflow_digest(restored))


if __name__ == "__main__":
    unittest.main()
