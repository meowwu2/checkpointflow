"""Sequential execution from immutable definitions and durable task states."""

from pathlib import Path
from uuid import uuid4
import json
import re
import time

from .journal import Journal
from .locking import run_lock
from .model import Workflow, WorkflowError, canonical_json, workflow_digest
from .operations import execute_operation, validate_operation
from .planner import plan
from .retry import is_retryable
from .snapshot import load_run_definition


def _validate_run_id(run_id: str) -> None:
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", run_id):
        raise WorkflowError("run id must be 1-128 letters, digits, dots, dashes or underscores")


def validate_workflow(workflow: Workflow, workdir: Path | str):
    root = Path(workdir).resolve()
    ordered = plan(workflow)
    for task in ordered:
        validate_operation(task, root)
    return ordered


def _validate_locations(database: Path, root: Path) -> None:
    if database.is_relative_to(root) or root.is_relative_to(database):
        raise WorkflowError("journal and work directory must have separate paths; keep the journal outside workdir")


def _execute(journal: Journal, run_id: str, workflow: Workflow, root: Path) -> dict:
    _validate_locations(journal.path.resolve(), root)
    ordered = validate_workflow(workflow, root)
    if set(journal.task_states(run_id)) != {task.id for task in ordered}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    journal.recover_interrupted(run_id)
    if not ordered and journal.get_run(run_id)["status"] != "succeeded":
        root.mkdir(parents=True, exist_ok=True)
    for task in ordered:
        states = journal.task_states(run_id)
        if states[task.id]["status"] == "succeeded":
            continue
        if not all(states[dependency]["status"] == "succeeded" for dependency in task.needs):
            raise WorkflowError(f"task {task.id!r}: dependencies are not complete")
        inputs = {dependency: states[dependency]["result"] for dependency in task.needs}
        while True:
            state = journal.task_states(run_id)[task.id]
            policy = task.retry
            if policy is not None and state["attempts"] >= policy.max_attempts:
                journal.exhaust_task(run_id, task.id, max_attempts=policy.max_attempts)
                journal.finish_run(run_id, "failed")
                return inspect_run(journal, run_id)
            root.mkdir(parents=True, exist_ok=True)
            attempt = journal.start_task(run_id, task.id)
            try:
                result = execute_operation(task, root, attempt, inputs)
            except Exception as exc:
                journal.fail_task(run_id, task.id, f"{type(exc).__name__}: {exc}")
                if policy is not None:
                    if attempt >= policy.max_attempts:
                        journal.exhaust_task(run_id, task.id, max_attempts=policy.max_attempts)
                    elif is_retryable(exc):
                        journal.schedule_retry(
                            run_id, task.id, max_attempts=policy.max_attempts,
                            delay_seconds=policy.delay_seconds, error_type=type(exc).__name__,
                        )
                        # The failure and retry decision are durable before we
                        # wait. No SQL transaction is held; the run lock remains
                        # owned. A process exit here leaves a failed checkpoint.
                        time.sleep(policy.delay_seconds)
                        continue
                journal.finish_run(run_id, "failed")
                return inspect_run(journal, run_id)
            journal.succeed_task(run_id, task.id, result)
            break
    if journal.get_run(run_id)["status"] != "succeeded":
        journal.finish_run(run_id, "succeeded")
    return inspect_run(journal, run_id)


def inspect_run(journal: Journal, run_id: str) -> dict:
    run = journal.get_run(run_id)
    return {"run_id": run_id, "status": run["status"], "digest": run["digest"],
            "tasks": journal.task_states(run_id)}


def run_workflow(workflow: Workflow, database: Path | str, workdir: Path | str,
                 run_id: str | None = None) -> dict:
    run_id = run_id or uuid4().hex[:16]
    _validate_run_id(run_id)
    root = Path(workdir).resolve()
    validate_workflow(workflow, root)  # Fail invalid definitions before creating any state.
    database = Path(database).resolve()
    _validate_locations(database, root)
    snapshot = json.dumps({"workflow": json.loads(canonical_json(workflow)),
                           "workdir": str(root)}, ensure_ascii=False, allow_nan=False)
    with run_lock(database, run_id), Journal(database) as journal:
        journal.initialize_run(run_id, workflow_digest(workflow), snapshot,
                               tuple(task.id for task in workflow.tasks))
        return _execute(journal, run_id, workflow, root)


def resume_run(database: Path | str, run_id: str) -> dict:
    _validate_run_id(run_id)
    database = Path(database).resolve()
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with run_lock(database, run_id), Journal(database) as journal:
        run = journal.get_run(run_id)
        workflow, root = load_run_definition(run)
        return _execute(journal, run_id, workflow, root)
