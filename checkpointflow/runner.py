"""Execution from immutable definitions and durable task states."""

from pathlib import Path
from uuid import uuid4
import json
import math
import re
import time

from .journal import Journal, RunCancellationRequested
from .integrity import preflight_run
from .locking import run_lock
from .model import Task, Workflow, WorkflowError, canonical_json, workflow_digest
from .operations import execute_operation, validate_operation
from .planner import plan
from .retry import is_retryable, retry_delay
from .snapshot import load_run_definition
from .supersession import validate_supersession_paths


class ResumePreflightError(WorkflowError):
    """Recorded file differences prevent an explicitly guarded resume."""

    def __init__(self, report: dict):
        self.report = report
        super().__init__("resume preflight rejected recorded file differences")


def _validate_run_id(run_id: str) -> None:
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", run_id):
        raise WorkflowError("run id must be 1-128 letters, digits, dots, dashes or underscores")


def _validate_jobs(jobs: int) -> None:
    if type(jobs) is not int or not 1 <= jobs <= 32:
        raise WorkflowError("jobs must be an integer from 1 to 32")


def validate_workflow(workflow: Workflow, workdir: Path | str, *, jobs: int = 1):
    _validate_jobs(jobs)
    root = Path(workdir).resolve()
    ordered = plan(workflow)
    for task in ordered:
        validate_operation(task, root)
    validate_supersession_paths(ordered, root)
    if jobs > 1:
        from .access import validate_parallel_access
        validate_parallel_access(ordered, root)
    return ordered


def _validate_locations(database: Path, root: Path) -> None:
    if database.is_relative_to(root) or root.is_relative_to(database):
        raise WorkflowError("journal and work directory must have separate paths; keep the journal outside workdir")


def _retry_now() -> float:
    value = time.time()
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise WorkflowError("retry clock must be a finite nonnegative Unix timestamp")
    return float(value)


def _wait_for_retry(journal: Journal, run_id: str, task: Task) -> None:
    journal.raise_if_cancelled(run_id)
    deadline = journal.retry_deadline(run_id, task.id)
    if deadline is None:
        return
    if task.retry is None:
        raise WorkflowError(f"task {task.id!r}: stored retry deadline has no retry policy")
    expected_delay = task.retry.delay_seconds
    if task.retry.backoff is not None:
        failed_attempt = journal.task_states(run_id)[task.id]["attempts"]
        expected_delay = retry_delay(task.retry, failed_attempt)
    started = time.monotonic()
    while True:
        journal.raise_if_cancelled(run_id)
        remaining = deadline - _retry_now()
        if remaining <= 0:
            return
        wait_budget = expected_delay + 1.0 - (time.monotonic() - started)
        if wait_budget <= 0:
            raise WorkflowError(f"task {task.id!r}: retry clock did not reach the stored deadline")
        # A policy never schedules more than this attempt's delay into the future.
        # Allow small clock adjustments, but never silently shorten a deadline
        # or wait without a bound after a large clock rollback/corrupt value.
        if remaining > expected_delay + 1.0:
            raise WorkflowError(
                f"task {task.id!r}: retry deadline exceeds configured delay; "
                "check the system clock and journal"
            )
        # Failed state + deadline are committed, and the run lock stays owned.
        # Early sleep returns and interrupted waits cannot start an attempt.
        time.sleep(min(remaining, wait_budget, 0.25))


def _execute(journal: Journal, run_id: str, workflow: Workflow, root: Path, *, jobs: int = 1) -> dict:
    try:
        journal.raise_if_cancelled(run_id)
        return _execute_active(journal, run_id, workflow, root, jobs=jobs)
    except RunCancellationRequested:
        # The caller owns this run's OS lock. No live operation is executing
        # here; an interrupted attempt must be recorded before cancellation.
        journal.recover_interrupted(run_id)
        journal.acknowledge_cancel(run_id)
        return inspect_run(journal, run_id)


def _execute_active(journal: Journal, run_id: str, workflow: Workflow, root: Path, *, jobs: int = 1) -> dict:
    _validate_locations(journal.path.resolve(), root)
    ordered = validate_workflow(workflow, root, jobs=jobs)
    if set(journal.task_states(run_id)) != {task.id for task in ordered}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    journal.recover_interrupted(run_id)
    journal.raise_if_cancelled(run_id)
    if jobs > 1:
        from .parallel import execute_parallel
        status = execute_parallel(
            journal, run_id, ordered, root, jobs, operation=execute_operation,
            wait_for_retry=_wait_for_retry, retry_now=_retry_now,
        )
        journal.finish_run(run_id, status)
        return inspect_run(journal, run_id)
    for task in ordered:
        journal.raise_if_cancelled(run_id)
        states = journal.task_states(run_id)
        if states[task.id]["status"] == "succeeded":
            continue
        if not all(states[dependency]["status"] == "succeeded" for dependency in task.needs):
            raise WorkflowError(f"task {task.id!r}: dependencies are not complete")
        inputs = {dependency: states[dependency]["result"] for dependency in task.needs}
        while True:
            journal.raise_if_cancelled(run_id)
            state = journal.task_states(run_id)[task.id]
            policy = task.retry
            if policy is not None and state["attempts"] >= policy.max_attempts:
                journal.exhaust_task(run_id, task.id, max_attempts=policy.max_attempts)
                journal.finish_run(run_id, "failed")
                return inspect_run(journal, run_id)
            _wait_for_retry(journal, run_id, task)
            # The journal samples its clock after acquiring its SQL write
            # transaction; a value sampled before BEGIN could become stale.
            attempt = journal.start_task(run_id, task.id)
            try:
                root.mkdir(parents=True, exist_ok=True)
                result = execute_operation(task, root, attempt, inputs)
            except RunCancellationRequested:
                raise
            except Exception as exc:
                journal.fail_task(run_id, task.id, f"{type(exc).__name__}: {exc}")
                journal.raise_if_cancelled(run_id)
                if policy is not None:
                    if attempt >= policy.max_attempts:
                        journal.exhaust_task(run_id, task.id, max_attempts=policy.max_attempts)
                    elif is_retryable(exc):
                        delay = retry_delay(policy, attempt)
                        journal.schedule_retry(
                            run_id, task.id, max_attempts=policy.max_attempts,
                            delay_seconds=delay, error_type=type(exc).__name__,
                            not_before=_retry_now() + delay,
                        )
                        continue
                journal.finish_run(run_id, "failed")
                return inspect_run(journal, run_id)
            journal.succeed_task(run_id, task.id, result)
            journal.raise_if_cancelled(run_id)
            break
    if journal.get_run(run_id)["status"] != "succeeded":
        journal.finish_run(run_id, "succeeded")
    return inspect_run(journal, run_id)


def inspect_run(journal: Journal, run_id: str) -> dict:
    run = journal.get_run(run_id)
    return {"run_id": run_id, "status": run["status"], "digest": run["digest"],
            "cancel_requested": run["cancel_requested"],
            "tasks": journal.task_states(run_id)}


def run_workflow(workflow: Workflow, database: Path | str, workdir: Path | str,
                 run_id: str | None = None, *, jobs: int = 1) -> dict:
    _validate_jobs(jobs)
    run_id = run_id or uuid4().hex[:16]
    _validate_run_id(run_id)
    root = Path(workdir).resolve()
    validate_workflow(workflow, root, jobs=jobs)  # Fail before creating any state.
    database = Path(database).resolve()
    _validate_locations(database, root)
    snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                           "workdir": str(root)}, ensure_ascii=False, allow_nan=False)
    with run_lock(database, run_id), Journal(database) as journal:
        journal.initialize_run(run_id, workflow_digest(workflow), snapshot,
                               tuple(task.id for task in workflow.tasks))
        return _execute(journal, run_id, workflow, root, jobs=jobs)


def _check_resume_preflight(database: Path, run_id: str) -> None:
    """Check files under the run lock before any writable journal is opened."""
    with Journal(database, read_only=True) as journal:
        journal.validate_schema()
        run = journal.get_run(run_id)
    if run["status"] in ("succeeded", "cancelled") or run["cancel_requested"]:
        return
    probe_error = None
    try:
        report = preflight_run(database, run_id)
    except Exception as exc:
        probe_error = exc
    # Cancellation can be requested independently of the executor's OS lock
    # while the file probes run. Let its existing acknowledgement path proceed.
    with Journal(database, read_only=True) as journal:
        journal.validate_schema()
        run = journal.get_run(run_id)
    if run["status"] in ("succeeded", "cancelled") or run["cancel_requested"]:
        return
    if probe_error is not None:
        raise probe_error
    if not report["ok"]:
        raise ResumePreflightError(report)


def resume_run(database: Path | str, run_id: str, *, jobs: int = 1,
               preflight: bool = False) -> dict:
    _validate_jobs(jobs)
    _validate_run_id(run_id)
    if type(preflight) is not bool:
        raise WorkflowError("preflight must be a boolean")
    database = Path(database).resolve()
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with run_lock(database, run_id):
        if preflight:
            _check_resume_preflight(database, run_id)
        with Journal(database) as journal:
            run = journal.get_run(run_id)
            if run["status"] == "cancelled":
                return inspect_run(journal, run_id)
            if run["cancel_requested"]:
                journal.recover_interrupted(run_id)
                journal.acknowledge_cancel(run_id)
                return inspect_run(journal, run_id)
            workflow, root = load_run_definition(run)
            return _execute(journal, run_id, workflow, root, jobs=jobs)


def cancel_run(database: Path | str, run_id: str) -> dict:
    """Persist cancellation without acquiring the active executor's run lock.

    An unclaimed run is acknowledged immediately. A claimed operation keeps
    ownership until its result is recorded; the executor then acknowledges.
    """
    _validate_run_id(run_id)
    database = Path(database).resolve()
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database) as journal:
        journal.request_cancel(run_id)
        return inspect_run(journal, run_id)
