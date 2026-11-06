"""Bounded backoff definitions and lifetime-attempt delay semantics."""

from dataclasses import FrozenInstanceError
import json
import math
import unittest

from checkpointflow.model import (
    BackoffPolicy, RetryPolicy, Task, Workflow, WorkflowError,
    canonical_json, parse_workflow, workflow_digest,
)
from checkpointflow.planner import plan
from checkpointflow.retry import retry_delay


def definition(backoff):
    return {"name": "backoff", "tasks": [{
        "id": "gate", "op": "fail_once", "retry": {
            "max_attempts": 8, "delay_seconds": 1, "backoff": backoff,
        },
    }]}


class BackoffModelTests(unittest.TestCase):
    def test_explicit_policy_roundtrips_and_normalizes_numeric_fields(self):
        workflow = parse_workflow(definition({"factor": 2, "max_delay_seconds": 10}))
        policy = workflow.tasks[0].retry
        self.assertEqual(policy, RetryPolicy(8, 1.0, BackoffPolicy(2.0, 10.0)))
        self.assertIs(type(policy.backoff.factor), float)
        self.assertIs(type(policy.backoff.max_delay_seconds), float)
        with self.assertRaises(FrozenInstanceError):
            policy.backoff.factor = 3
        encoded = canonical_json(workflow)
        self.assertEqual(json.loads(encoded)["tasks"][0]["retry"]["backoff"],
                         {"factor": 2.0, "max_delay_seconds": 10.0})
        restored = parse_workflow(json.loads(encoded))
        self.assertEqual(restored, workflow)
        self.assertEqual(canonical_json(restored), encoded)

    def test_fixed_policy_keeps_legacy_canonical_bytes_and_digest(self):
        workflow = Workflow("backoff-compat", (Task("gate", "fail_once", retry=RetryPolicy(5, 0.125)),))
        expected = ('{"name":"backoff-compat","tasks":[{"id":"gate","needs":[],"op":"fail_once",'
                    '"params":{},"retry":{"delay_seconds":0.125,"max_attempts":5}}],"version":1}')
        self.assertIsNone(workflow.tasks[0].retry.backoff)
        self.assertEqual(canonical_json(workflow), expected)
        self.assertEqual(workflow_digest(workflow),
                         "5d4a24875a6de66e28c110337586fbd2ac60d4519ea98c2a2c806813e62a3499")

    def test_backoff_requires_an_object_with_both_known_fields(self):
        for invalid in (None, True, 1, [], "exponential", {}, {"factor": 2},
                        {"max_delay_seconds": 10},
                        {"factor": 2, "max_delay_seconds": 10, "jitter": True}):
            with self.subTest(backoff=invalid), self.assertRaisesRegex(WorkflowError, "backoff"):
                parse_workflow(definition(invalid))

    def test_factor_bounds_and_numeric_types_are_enforced(self):
        for factor in (True, False, None, "2", [], 0, 1, 1.99, 10.01,
                       10**1000, float("nan"), float("inf"), float("-inf")):
            with self.subTest(factor=factor), self.assertRaisesRegex(WorkflowError, "factor"):
                parse_workflow(definition({"factor": factor, "max_delay_seconds": 10}))
        for factor in (2, 2.5, 10):
            with self.subTest(factor=factor):
                policy = parse_workflow(definition({"factor": factor, "max_delay_seconds": 10})).tasks[0].retry
                self.assertEqual(policy.backoff.factor, factor)

    def test_cap_is_finite_bounded_and_at_least_the_base_delay(self):
        for cap in (True, False, None, "10", [], -1, 0, 0.5, 60.01,
                    10**1000, float("nan"), float("inf"), float("-inf")):
            with self.subTest(cap=cap), self.assertRaisesRegex(WorkflowError, "max_delay_seconds"):
                parse_workflow(definition({"factor": 2, "max_delay_seconds": cap}))
        for cap in (1, 1.25, 60):
            with self.subTest(cap=cap):
                policy = parse_workflow(definition({"factor": 2, "max_delay_seconds": cap})).tasks[0].retry
                self.assertEqual(policy.backoff.max_delay_seconds, cap)

    def test_programmatic_backoff_is_validated_through_normal_entry_points(self):
        invalid = (
            {}, True, object(), BackoffPolicy(True, 10), BackoffPolicy(1, 10),
            BackoffPolicy(float("inf"), 10), BackoffPolicy(2, 0),
            BackoffPolicy(2, True), BackoffPolicy(2, 61), BackoffPolicy(2, float("nan")),
        )
        for backoff in invalid:
            workflow = Workflow("manual", (Task("gate", "fail_once", retry=RetryPolicy(8, 1, backoff)),))
            for validate in (canonical_json, plan):
                with self.subTest(backoff=backoff, entry=validate.__name__), \
                        self.assertRaisesRegex(WorkflowError, "backoff"):
                    validate(workflow)
        valid = Workflow("manual", (Task("gate", "fail_once", retry=RetryPolicy(8, 1, BackoffPolicy(2, 10))),))
        normalized = plan(valid)[0].retry
        self.assertIs(type(normalized.backoff.factor), float)

    def test_explicit_backoff_and_each_setting_participate_in_identity(self):
        baseline = parse_workflow(definition({"factor": 2, "max_delay_seconds": 10}))
        equivalent = parse_workflow(definition({"max_delay_seconds": 10.0, "factor": 2.0}))
        self.assertEqual(canonical_json(baseline), canonical_json(equivalent))
        baseline_digest = workflow_digest(baseline)
        for backoff in ({"factor": 3, "max_delay_seconds": 10},
                        {"factor": 2, "max_delay_seconds": 11}):
            with self.subTest(backoff=backoff):
                self.assertNotEqual(baseline_digest, workflow_digest(parse_workflow(definition(backoff))))
        raw = definition({"factor": 2, "max_delay_seconds": 10})
        del raw["tasks"][0]["retry"]["backoff"]
        self.assertNotEqual(baseline_digest, workflow_digest(parse_workflow(raw)))


class BackoffDelayTests(unittest.TestCase):
    def test_lifetime_failure_attempt_progresses_and_saturates_at_cap(self):
        policy = RetryPolicy(8, 1, BackoffPolicy(2, 10))
        self.assertEqual([retry_delay(policy, attempt) for attempt in range(1, 9)],
                         [1, 2, 4, 8, 10, 10, 10, 10])
        self.assertEqual(retry_delay(policy, 4), 8)
        fractional = RetryPolicy(8, 0.25, BackoffPolicy(2.5, 10))
        self.assertEqual(retry_delay(fractional, 3), 1.5625)
        self.assertEqual([retry_delay(RetryPolicy(8, 0.125), attempt) for attempt in (1, 4, 8)],
                         [0.125, 0.125, 0.125])

    def test_zero_and_extreme_valid_delays_remain_finite(self):
        raw = definition({"factor": 10, "max_delay_seconds": -0.0})
        raw["tasks"][0]["retry"]["delay_seconds"] = -0.0
        zero = parse_workflow(raw).tasks[0].retry
        self.assertEqual(canonical_json(parse_workflow(raw)).count("-0.0"), 0)
        for attempt in (1, 100):
            self.assertEqual(retry_delay(zero, attempt), 0.0)
        for policy in (RetryPolicy(100, 60, BackoffPolicy(10, 60)),
                       RetryPolicy(100, 5e-324, BackoffPolicy(10, 60))):
            delay = retry_delay(policy, 100)
            self.assertTrue(math.isfinite(delay))
            self.assertGreaterEqual(delay, policy.delay_seconds)
            self.assertLessEqual(delay, 60)

    def test_failure_number_is_a_strict_lifetime_attempt_index(self):
        policy = RetryPolicy(8, 1, BackoffPolicy(2, 10))
        for attempt in (True, False, None, 0, -1, 101, 1.0, "1"):
            with self.subTest(attempt=attempt), self.assertRaisesRegex(WorkflowError, "failed_attempt"):
                retry_delay(policy, attempt)
        with self.assertRaisesRegex(WorkflowError, "RetryPolicy"):
            retry_delay(None, 1)
