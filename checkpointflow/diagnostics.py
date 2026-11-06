"""Explain persisted task conditions without claiming work or reading artifacts."""

import math
from pathlib import Path
import time

from .journal import Journal
from .model import WorkflowError
from .planner import plan
from .retry import retry_delay
from .snapshot import load_run_definition


_TASK_STATUSES = ("pending", "running", "succeeded", "failed")
_REASONS = (
    "completed", "run_cancelled", "recorded_running", "cancel_requested",
    "retry_exhausted", "dependencies", "retry_clock_anomaly", "retry_wait",
    "failed_attempt", "ready",
)


def _timestamp(value: object, label: str) -> float:
    try:
        if type(value) not in (int, float):
            raise ValueError("expected a number")
        converted = float(value)
        if not math.isfinite(converted) or converted < 0:
            raise ValueError("expected a finite nonnegative number")
        return converted
    except (ValueError, OverflowError) as exc:
        raise WorkflowError(f"{label} must be a finite nonnegative number") from exc


def diagnose_run(database: Path | str, run_id: str, *, now: float | None = None) -> dict:
    """Summarize one committed checkpoint snapshot and its immediate blockers.

    ``evaluated_at`` is the wall-clock value sampled after reading the snapshot
    (or the caller's supplied value). It only evaluates stored retry deadlines.
    A recorded running task does not prove that an executor is alive, and ready
    means recorded conditions fit, not that a task will be claimed immediately.
    """
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        run, states = journal.read_diagnostic_snapshot(run_id)
    workflow, _ = load_run_definition(run, resolve_workdir=False)
    ordered = plan(workflow)  # Validate dependencies, including cycles, without file operations.
    if set(states) != {task.id for task in ordered}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    if run["status"] not in ("running", "succeeded", "failed", "cancelled"):
        raise WorkflowError("invalid stored run status")
    if type(run["cancel_requested"]) is not bool:
        raise WorkflowError("invalid stored cancellation flag")
    for task in ordered:
        state = states[task.id]
        if state["status"] not in _TASK_STATUSES:
            raise WorkflowError(f"task {task.id!r}: invalid stored status")
        if type(state["attempts"]) is not int or state["attempts"] < 0:
            raise WorkflowError(f"task {task.id!r}: stored attempts must be a nonnegative integer")
        if state["error"] is not None and not isinstance(state["error"], str):
            raise WorkflowError(f"task {task.id!r}: stored error must be text or null")
        if state["retry_not_before"] is not None:
            state["retry_not_before"] = _timestamp(
                state["retry_not_before"], f"task {task.id!r}: stored retry deadline",
            )
            if task.retry is None:
                raise WorkflowError(f"task {task.id!r}: stored retry deadline has no retry policy")
    if run["status"] == "succeeded" and (
        run["cancel_requested"] or any(state["status"] != "succeeded" for state in states.values())
    ):
        raise WorkflowError("succeeded run has unfinished tasks or a cancellation request")
    if run["status"] == "cancelled" and (
        run["cancel_requested"] or any(state["status"] == "running" for state in states.values())
    ):
        raise WorkflowError("cancelled run has running tasks or a cancellation request")
    evaluated_at = _timestamp(time.time() if now is None else now, "diagnostic clock")
    counts = {
        "total": len(states), "started_attempts": 0,
        "by_status": dict.fromkeys(_TASK_STATUSES, 0),
        "by_reason": dict.fromkeys(_REASONS, 0),
    }
    tasks = {}
    for task in sorted(ordered, key=lambda item: item.id):
        state = states[task.id]
        status = state["status"]
        blocked_by = sorted(dependency for dependency in task.needs
                            if states[dependency]["status"] != "succeeded")
        cap = None if task.retry is None else task.retry.max_attempts
        remaining = None if cap is None else max(0, cap - state["attempts"])
        deadline = state["retry_not_before"]
        wait = 0.0 if deadline is None else max(0.0, deadline - evaluated_at)
        expected_delay = None if task.retry is None else task.retry.delay_seconds
        if task.retry is not None and task.retry.backoff is not None and deadline is not None:
            expected_delay = retry_delay(task.retry, state["attempts"])
        if status == "succeeded":
            reason = "completed"
        elif run["status"] == "cancelled":
            reason = "run_cancelled"
        elif status == "running":
            reason = "recorded_running"
        elif run["cancel_requested"]:
            reason = "cancel_requested"
        elif remaining == 0:
            reason = "retry_exhausted"
        elif blocked_by:
            reason = "dependencies"
        elif expected_delay is not None and wait > expected_delay + 1.0:
            reason = "retry_clock_anomaly"
        elif wait > 0:
            reason = "retry_wait"
        elif status == "failed" and deadline is None:
            # Error text is not a retry classifier. The executor may also be
            # between its failure checkpoint and its separate retry decision.
            reason = "failed_attempt"
        else:
            reason = "ready"
        tasks[task.id] = {
            "status": status, "attempts": state["attempts"], "error": state["error"],
            "reason": reason, "blocked_by": blocked_by,
            "max_attempts": cap, "remaining_attempts": remaining,
            "retry_not_before": deadline, "wait_seconds": wait,
        }
        counts["started_attempts"] += state["attempts"]
        counts["by_status"][status] += 1
        counts["by_reason"][reason] += 1
    return {
        "run_id": run["id"], "status": run["status"], "digest": run["digest"],
        "cancel_requested": run["cancel_requested"], "evaluated_at": evaluated_at,
        "counts": counts, "tasks": tasks,
    }
