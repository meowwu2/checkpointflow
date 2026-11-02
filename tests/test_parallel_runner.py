"""Verify bounded worker waves retain durable ownership and drain live effects."""

import json
from pathlib import Path
import signal
import tempfile
import threading
import unittest
from unittest.mock import patch

import checkpointflow.runner as runner
from checkpointflow.journal import Journal, JournalError
from checkpointflow.locking import RunLockedError, run_lock
from checkpointflow.model import WorkflowError, canonical_json, parse_workflow, workflow_digest


REPOSITORY = Path(__file__).resolve().parents[1]


class ParallelRunnerTests(unittest.TestCase):
    def setUp(self):
        base = REPOSITORY / ".local" / "test-temp"
        base.mkdir(parents=True, exist_ok=True)
        self.temporary = tempfile.TemporaryDirectory(dir=base)
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.database = self.root / "state" / "journal.sqlite"
        self.workdir = self.root / "work"
        self.run_id = "parallel-runner"

    def workflow(self, *, retry=None, join=False):
        tasks = [
            {"id": name, "op": "write_json", "params": {"path": name + ".json", "data": name}}
            for name in ("a", "b", "c")
        ]
        if retry is not None:
            tasks[0] = {"id": "a", "op": "fail_once", "retry": retry}
        if join:
            tasks.append({"id": "join", "op": "collect", "needs": ["a", "b", "c"],
                          "params": {"path": "joined.json"}})
        return parse_workflow({"name": "worker-waves", "tasks": tasks})

    def initialize(self, workflow):
        snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                               "workdir": str(self.workdir)})
        with Journal(self.database) as journal:
            journal.initialize_run(self.run_id, workflow_digest(workflow), snapshot,
                                   tuple(task.id for task in workflow.tasks))

    def record(self):
        with Journal(self.database, read_only=True) as journal:
            return journal.read_run_record(self.run_id)

    def launch(self, function):
        state = {"result": None, "error": None, "ident": None}
        finished = threading.Event()

        def execute():
            state["ident"] = threading.get_ident()
            try:
                state["result"] = function()
            except BaseException as error:
                state["error"] = error
            finally:
                finished.set()

        thread = threading.Thread(target=execute, daemon=True)
        thread.start()
        self.addCleanup(lambda: thread.join(5))
        return thread, state, finished

    def finish(self, thread, state, *, error=None):
        thread.join(8)
        self.assertFalse(thread.is_alive(), "coordinator did not finish after workers were released")
        if error is None:
            if state["error"] is not None:
                raise state["error"]
        else:
            self.assertIsInstance(state["error"], error)
        return state["result"]

    def assert_locked(self):
        with self.assertRaises(RunLockedError):
            with run_lock(self.database, self.run_id):
                self.fail("a live worker outlived its execution lock")

    def test_waves_overlap_with_a_bound_and_only_the_coordinator_uses_the_journal(self):
        workflow = self.workflow(join=True)
        releases = threading.Event()
        self.addCleanup(releases.set)
        started = {name: threading.Event() for name in ("a", "b")}
        guard = threading.Lock()
        active, peak, ended, worker_ids, journal_ids = 0, 0, set(), set(), []
        operation = runner.execute_operation
        original_start, original_success = Journal.start_task, Journal.succeed_task

        def start(journal, *args, **kwargs):
            journal_ids.append(threading.get_ident())
            return original_start(journal, *args, **kwargs)

        def success(journal, *args, **kwargs):
            journal_ids.append(threading.get_ident())
            return original_success(journal, *args, **kwargs)

        def controlled(task, root, attempt, inputs):
            nonlocal active, peak
            with guard:
                worker_ids.add(threading.get_ident())
                active += 1
                peak = max(peak, active)
                if task.id == "c":
                    self.assertTrue({"a", "b"} <= ended)
                if task.id == "join":
                    self.assertEqual(set(inputs), {"a", "b", "c"})
                    self.assertTrue({"a", "b", "c"} <= ended)
            try:
                if task.id in started:
                    started[task.id].set()
                    if not releases.wait(5):
                        raise AssertionError("test did not release first wave")
                return operation(task, root, attempt, inputs)
            finally:
                with guard:
                    ended.add(task.id)
                    active -= 1

        with patch.object(runner, "execute_operation", controlled), \
             patch.object(Journal, "start_task", start), patch.object(Journal, "succeed_task", success):
            thread, state, _ = self.launch(lambda: runner.run_workflow(
                workflow, self.database, self.workdir, self.run_id, jobs=2))
            self.assertTrue(started["a"].wait(5))
            self.assertTrue(started["b"].wait(5))
            checkpoints = self.record()[1]
            self.assertEqual([checkpoints[key]["status"] for key in ("a", "b", "c")],
                             ["running", "running", "pending"])
            self.assert_locked()
            releases.set()
            result = self.finish(thread, state)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(peak, 2)
        self.assertEqual(set(journal_ids), {state["ident"]})
        self.assertNotIn(state["ident"], worker_ids)
        self.assertTrue(all(item["attempts"] == 1 for item in result["tasks"].values()))
        self.assertEqual(set(json.loads((self.workdir / "joined.json").read_text())), {"a", "b", "c"})

    def test_hard_failure_drains_other_claimed_results_and_stops_the_next_wave(self):
        released = threading.Event()
        b_started, failure_committed = threading.Event(), threading.Event()
        self.addCleanup(released.set)
        operation, original_failure = runner.execute_operation, Journal.fail_task

        def controlled(task, root, attempt, inputs):
            if task.id == "a":
                if not b_started.wait(5):
                    raise AssertionError("second worker was never started")
                raise RuntimeError("unretryable fixture")
            if task.id == "b":
                b_started.set()
                if not released.wait(5):
                    raise AssertionError("test did not release b")
            return operation(task, root, attempt, inputs)

        def fail(journal, run_id, task_id, error):
            original_failure(journal, run_id, task_id, error)
            if task_id == "a":
                failure_committed.set()

        with patch.object(runner, "execute_operation", controlled), patch.object(Journal, "fail_task", fail):
            thread, state, finished = self.launch(lambda: runner.run_workflow(
                self.workflow(), self.database, self.workdir, self.run_id, jobs=2))
            self.assertTrue(failure_committed.wait(5))
            self.assertFalse(finished.is_set())
            self.assert_locked()
            self.assertEqual(self.record()[1]["c"]["attempts"], 0)
            released.set()
            result = self.finish(thread, state)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["tasks"]["a"]["status"], "failed")
        self.assertEqual(result["tasks"]["b"]["status"], "succeeded")
        self.assertEqual(result["tasks"]["c"]["attempts"], 0)
        self.assertFalse((self.workdir / "c.json").exists())

    def test_cancel_waits_for_both_owned_effects_then_preserves_a_terminal_resume(self):
        released = threading.Event()
        self.addCleanup(released.set)
        started = {key: threading.Event() for key in ("a", "b")}
        operation = runner.execute_operation

        def controlled(task, root, attempt, inputs):
            if task.id in started:
                started[task.id].set()
                if not released.wait(5):
                    raise AssertionError("test did not release cancelled workers")
            return operation(task, root, attempt, inputs)

        with patch.object(runner, "execute_operation", controlled):
            thread, state, finished = self.launch(lambda: runner.run_workflow(
                self.workflow(), self.database, self.workdir, self.run_id, jobs=2))
            self.assertTrue(started["a"].wait(5))
            self.assertTrue(started["b"].wait(5))
            pending = runner.cancel_run(self.database, self.run_id)
            self.assertTrue(pending["cancel_requested"])
            self.assertEqual(pending["status"], "running")
            self.assertFalse(finished.is_set())
            self.assert_locked()
            released.set()
            result = self.finish(thread, state)
        self.assertEqual(result["status"], "cancelled")
        self.assertEqual([result["tasks"][key]["status"] for key in ("a", "b", "c")],
                         ["succeeded", "succeeded", "pending"])
        before = self.record()
        with patch.object(runner, "execute_operation", side_effect=AssertionError("terminal run executed")):
            self.assertEqual(runner.resume_run(self.database, self.run_id, jobs=32), result)
        self.assertEqual(self.record(), before)
        self.assertEqual(before[2][-1]["kind"], "run_cancelled")

    def test_retry_budget_and_successful_results_survive_waves_and_repeated_resume(self):
        result = runner.run_workflow(self.workflow(retry={"max_attempts": 2}, join=True),
                                     self.database, self.workdir, self.run_id, jobs=2)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(result["tasks"]["a"]["attempts"], 2)
        self.assertTrue(all(result["tasks"][key]["attempts"] == 1 for key in ("b", "c", "join")))
        before = self.record()
        self.assertEqual([event["kind"] for event in before[2]].count("task_retry_scheduled"), 1)
        with patch.object(runner, "execute_operation", side_effect=AssertionError("success executed again")):
            self.assertEqual(runner.resume_run(self.database, self.run_id, jobs=3), result)
        self.assertEqual(self.record(), before)

    def test_exhausted_cap_does_not_refresh_on_resume_or_claim_new_work(self):
        workflow = self.workflow(retry={"max_attempts": 1})
        first = runner.run_workflow(workflow, self.database, self.workdir, self.run_id, jobs=2)
        self.assertEqual(first["status"], "failed")
        self.assertEqual(first["tasks"]["a"]["attempts"], 1)
        before = self.record()
        with patch.object(runner, "execute_operation", side_effect=AssertionError("exhausted run executed")):
            second = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(second, first)
        self.assertEqual(self.record(), before)
        self.assertEqual(first["tasks"]["c"]["attempts"], 0)

    def test_all_selected_retry_waits_happen_before_any_worker_is_dispatched(self):
        workflow = self.workflow(retry={"max_attempts": 3, "delay_seconds": 30})
        self.initialize(workflow)
        with Journal(self.database) as journal:
            journal.start_task(self.run_id, "a")
            journal.fail_task(self.run_id, "a", "previous transient failure")
            journal.schedule_retry(self.run_id, "a", max_attempts=3, delay_seconds=30,
                                   error_type="TransientError", not_before=100.0)
        observed = []

        def wait(journal, run_id, task):
            self.assertFalse(journal._db().in_transaction)
            self.assertFalse(any(item["status"] == "running" for item in journal.task_states(run_id).values()))
            observed.append(task.id)

        with patch.object(runner, "_wait_for_retry", wait):
            result = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(result["status"], "succeeded")
        self.assertEqual(observed[:2], ["a", "b"])
        self.assertEqual(result["tasks"]["a"]["attempts"], 2)
        self.assertEqual(result["tasks"]["b"]["attempts"], 1)

    def test_worker_interrupt_drains_successful_peer_before_releasing_lock_then_recovers(self):
        released, b_started, interrupted = threading.Event(), threading.Event(), threading.Event()
        self.addCleanup(released.set)
        operation = runner.execute_operation

        def controlled(task, root, attempt, inputs):
            if task.id == "a":
                if not b_started.wait(5):
                    raise AssertionError("peer was not started")
                interrupted.set()
                raise KeyboardInterrupt("worker interrupt")
            if task.id == "b":
                b_started.set()
                if not released.wait(5):
                    raise AssertionError("test did not release peer")
            return operation(task, root, attempt, inputs)

        with patch.object(runner, "execute_operation", controlled):
            thread, state, finished = self.launch(lambda: runner.run_workflow(
                self.workflow(), self.database, self.workdir, self.run_id, jobs=2))
            self.assertTrue(interrupted.wait(5))
            self.assertFalse(finished.wait(0.05))
            self.assert_locked()
            released.set()
            self.finish(thread, state, error=KeyboardInterrupt)
        before = self.record()
        self.assertEqual(before[1]["a"]["status"], "running")
        self.assertEqual(before[1]["b"]["status"], "succeeded")
        self.assertEqual(before[1]["c"]["attempts"], 0)
        self.assertNotIn("task_failed", [event["kind"] for event in before[2]])
        recovered = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(recovered["status"], "succeeded")
        self.assertEqual(recovered["tasks"]["a"]["attempts"], 2)
        self.assertEqual(recovered["tasks"]["b"]["attempts"], 1)

    def test_journal_result_failure_drains_peer_and_keeps_ambiguous_checkpoint_for_recovery(self):
        released, b_started, write_failed = threading.Event(), threading.Event(), threading.Event()
        self.addCleanup(released.set)
        operation, original_success = runner.execute_operation, Journal.succeed_task

        def controlled(task, root, attempt, inputs):
            if task.id == "a":
                if not b_started.wait(5):
                    raise AssertionError("peer was not started")
            if task.id == "b":
                b_started.set()
                if not released.wait(5):
                    raise AssertionError("test did not release peer")
            return operation(task, root, attempt, inputs)

        def success(journal, run_id, task_id, result):
            if task_id == "a":
                write_failed.set()
                raise JournalError("injected result write failure")
            return original_success(journal, run_id, task_id, result)

        with patch.object(runner, "execute_operation", controlled), patch.object(Journal, "succeed_task", success):
            thread, state, finished = self.launch(lambda: runner.run_workflow(
                self.workflow(), self.database, self.workdir, self.run_id, jobs=2))
            self.assertTrue(write_failed.wait(5))
            self.assertFalse(finished.is_set())
            self.assert_locked()
            released.set()
            self.finish(thread, state, error=JournalError)
        before = self.record()
        self.assertEqual(before[1]["a"]["status"], "running")
        self.assertEqual(before[1]["b"]["status"], "succeeded")
        self.assertEqual(before[1]["c"]["attempts"], 0)
        self.assertTrue((self.workdir / "a.json").is_file())
        recovered = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(recovered["status"], "succeeded")
        self.assertEqual(recovered["tasks"]["a"]["attempts"], 2)
        self.assertEqual(recovered["tasks"]["b"]["attempts"], 1)

    def test_uncertain_worker_start_never_publishes_unaccepted_effects(self):
        workflow = self.workflow()
        original_start = threading.Thread.start
        for variant in ("constructor", "before-start", "after-start"):
            with self.subTest(variant=variant):
                database = self.root / variant / "journal.sqlite"
                workdir = self.root / variant / "work"
                started_threads = []

                def fail_start(thread):
                    if variant == "after-start":
                        original_start(thread)
                        started_threads.append(thread)
                    raise RuntimeError("injected worker startup failure")

                target = "checkpointflow.parallel.threading.Thread" if variant == "constructor" else "threading.Thread.start"
                replacement = RuntimeError("injected constructor failure") if variant == "constructor" else None
                with patch.object(runner, "execute_operation", side_effect=AssertionError("unaccepted worker ran")):
                    manager = patch(target, side_effect=replacement) if replacement is not None else patch(target, fail_start)
                    with manager, self.assertRaises(WorkflowError):
                        runner.run_workflow(workflow, database, workdir, self.run_id, jobs=2)
                for thread in started_threads:
                    thread.join(3)
                    self.assertFalse(thread.is_alive())
                self.assertFalse(workdir.exists())
                with Journal(database, read_only=True) as journal:
                    checkpoints = journal.task_states(self.run_id)
                    self.assertEqual(checkpoints["a"]["status"], "running")
                    self.assertEqual(checkpoints["a"]["attempts"], 1)
                    self.assertEqual(checkpoints["b"]["attempts"], 0)
                recovered = runner.resume_run(database, self.run_id, jobs=2)
                self.assertEqual(recovered["status"], "succeeded")
                self.assertEqual(recovered["tasks"]["a"]["attempts"], 2)

    def test_invalid_jobs_are_rejected_before_any_journal_or_workdir_creation(self):
        workflow = self.workflow()
        for jobs in (True, False, None, 0, -1, 33, 1.0, "2"):
            with self.subTest(jobs=jobs):
                with self.assertRaises(WorkflowError):
                    runner.run_workflow(workflow, self.database, self.workdir, self.run_id, jobs=jobs)
                with self.assertRaises(WorkflowError):
                    runner.resume_run(self.database, self.run_id, jobs=jobs)
        self.assertFalse(self.database.parent.exists())
        self.assertFalse(self.workdir.exists())

    def test_main_thread_signal_policy_rejects_custom_handlers_but_preserves_ignore(self):
        previous = signal.getsignal(signal.SIGINT)
        try:
            for label, handler in (("custom", lambda number, frame: None), ("default-action", signal.SIG_DFL)):
                with self.subTest(handler=label):
                    database = self.root / label / "journal.sqlite"
                    workdir = self.root / label / "work"
                    signal.signal(signal.SIGINT, handler)
                    with self.assertRaisesRegex(WorkflowError, "SIGINT handler"):
                        runner.run_workflow(self.workflow(), database, workdir, self.run_id, jobs=2)
                    self.assertIs(signal.getsignal(signal.SIGINT), handler)
                    with Journal(database, read_only=True) as journal:
                        self.assertTrue(all(item["attempts"] == 0 for item in journal.task_states(self.run_id).values()))
                    self.assertFalse(workdir.exists())
                    signal.signal(signal.SIGINT, signal.SIG_IGN)
                    result = runner.resume_run(database, self.run_id, jobs=2)
                    self.assertEqual(result["status"], "succeeded")
                    self.assertEqual(signal.getsignal(signal.SIGINT), signal.SIG_IGN)
        finally:
            signal.signal(signal.SIGINT, previous)

    def test_repeated_coordinator_interrupts_do_not_abandon_an_owned_wave(self):
        released, inject, twice = threading.Event(), threading.Event(), threading.Event()
        self.addCleanup(released.set)
        started = {key: threading.Event() for key in ("a", "b")}
        operation, original_wait = runner.execute_operation, threading.Event.wait
        state_holder, interruptions = [], []

        def controlled(task, root, attempt, inputs):
            if task.id in started:
                started[task.id].set()
                if not released.wait(5):
                    raise AssertionError("test did not release interrupted wave")
            return operation(task, root, attempt, inputs)

        def wait(event, timeout=None):
            if (state_holder and threading.get_ident() == state_holder[0]["ident"]
                    and inject.is_set() and len(interruptions) < 2):
                interruptions.append(True)
                if len(interruptions) == 2:
                    twice.set()
                raise KeyboardInterrupt("coordinator interrupted while draining")
            return original_wait(event, timeout)

        with patch.object(runner, "execute_operation", controlled), patch.object(threading.Event, "wait", wait):
            thread, state, finished = self.launch(lambda: runner.run_workflow(
                self.workflow(), self.database, self.workdir, self.run_id, jobs=2))
            state_holder.append(state)
            self.assertTrue(started["a"].wait(5))
            self.assertTrue(started["b"].wait(5))
            inject.set()
            self.assertTrue(twice.wait(5))
            self.assertFalse(finished.is_set())
            self.assert_locked()
            released.set()
            self.finish(thread, state, error=KeyboardInterrupt)
        checkpoints = self.record()[1]
        self.assertEqual([checkpoints[key]["status"] for key in ("a", "b", "c")],
                         ["succeeded", "succeeded", "pending"])
        self.assertEqual(len(interruptions), 2)
        recovered = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(recovered["status"], "succeeded")
        self.assertTrue(all(item["attempts"] == 1 for item in recovered["tasks"].values()))

    def test_interrupted_dispatch_gate_is_released_before_owned_effects_are_drained(self):
        import checkpointflow.parallel as parallel

        released, injected, operation_started = threading.Event(), threading.Event(), threading.Event()
        self.addCleanup(released.set)
        operation, original_claim = runner.execute_operation, parallel._Claim
        wrapped = []

        class InterruptedGate:
            def __init__(self):
                self.actual = threading.Event()
                self.failed = False

            def wait(self, timeout=None):
                return self.actual.wait(timeout)

            def set(self):
                if not self.failed:
                    self.failed = True
                    injected.set()
                    raise KeyboardInterrupt("dispatch gate release interrupted")
                return self.actual.set()

        def claim(*args, **kwargs):
            value = original_claim(*args, **kwargs)
            gate = InterruptedGate()
            value.decision = gate
            wrapped.append(gate)
            return value

        def controlled(task, root, attempt, inputs):
            operation_started.set()
            if not released.wait(5):
                raise AssertionError("test did not release accepted operation")
            return operation(task, root, attempt, inputs)

        with patch.object(parallel, "_Claim", claim), patch.object(runner, "execute_operation", controlled):
            thread, state, finished = self.launch(lambda: runner.run_workflow(
                self.workflow(), self.database, self.workdir, self.run_id, jobs=2))
            self.assertTrue(injected.wait(5))
            self.assertTrue(operation_started.wait(5))
            self.assertFalse(finished.is_set())
            self.assert_locked()
            released.set()
            self.finish(thread, state, error=KeyboardInterrupt)
        self.assertEqual(len(wrapped), 1)
        checkpoints = self.record()[1]
        self.assertEqual(checkpoints["a"]["status"], "succeeded")
        self.assertEqual(checkpoints["b"]["attempts"], 0)
        recovered = runner.resume_run(self.database, self.run_id, jobs=2)
        self.assertEqual(recovered["status"], "succeeded")
        self.assertEqual(recovered["tasks"]["a"]["attempts"], 1)


if __name__ == "__main__":
    unittest.main()
