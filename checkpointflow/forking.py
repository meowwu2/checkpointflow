"""Create a new run from a cancelled source with inherited evidence and budget."""

from contextlib import ExitStack
from pathlib import Path

from .integrity import preflight_run
from .journal import Journal
from .locking import run_lock
from .model import WorkflowError
from .runner import _validate_locations, _validate_run_id, inspect_run, validate_workflow
from .snapshot import load_run_definition


class ForkPreflightError(WorkflowError):
    """Current files disagree with the successful source checkpoints."""

    def __init__(self, report: dict):
        self.report = report
        super().__init__("fork preflight rejected recorded file differences")


def fork_cancelled_run(database: Path | str, source_run_id: str, target_run_id: str) -> dict:
    """Create an explicitly linked run, preserving the source's lifetime counts.

    Both run locks are held in identifier order while validating the terminal
    source, inspecting its successful file evidence and atomically creating the
    target. The new run is prepared for a separate explicit resume operation.
    """
    _validate_run_id(source_run_id)
    _validate_run_id(target_run_id)
    if source_run_id == target_run_id:
        raise WorkflowError("fork target must have a different run id")
    database = Path(database).resolve()
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with ExitStack() as locks:
        for run_id in sorted((source_run_id, target_run_id)):
            locks.enter_context(run_lock(database, run_id))
        with Journal(database, read_only=True) as journal:
            journal.validate_schema()
            source, states = journal.read_run_snapshot(source_run_id)
        if source["status"] != "cancelled" or source["cancel_requested"]:
            raise WorkflowError("fork source must be a confirmed cancelled run")
        workflow, root = load_run_definition(source)
        _validate_locations(database, root)
        ordered = validate_workflow(workflow, root)
        if set(states) != {task.id for task in ordered}:
            raise WorkflowError("stored task checkpoints do not match the workflow")
        for task in ordered:
            state = states[task.id]
            status, attempts = state["status"], state["attempts"]
            if status not in ("pending", "succeeded", "failed"):
                raise WorkflowError("fork source has an unsettled or invalid checkpoint")
            if type(attempts) is not int or attempts < 0:
                raise WorkflowError("fork source has an invalid attempt count")
            if status in ("succeeded", "failed") and attempts == 0:
                raise WorkflowError("fork source has a terminal checkpoint without an attempt")
            if status == "succeeded":
                if state["error"] is not None:
                    raise WorkflowError("successful fork source checkpoint contains an error")
                if any(states[dependency]["status"] != "succeeded" for dependency in task.needs):
                    raise WorkflowError("successful fork source checkpoint has unfinished dependencies")
        report = preflight_run(database, source_run_id)
        if not report["ok"]:
            raise ForkPreflightError(report)
        with Journal(database) as journal:
            journal.fork_cancelled_run(source_run_id, target_run_id)
            result = inspect_run(journal, target_run_id)
        result["fork"] = {"source_run_id": source_run_id, "attempt_policy": "inherit"}
        return result
