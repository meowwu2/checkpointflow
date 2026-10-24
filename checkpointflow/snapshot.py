"""Load the pinned workflow definition shared by resume and diagnostics."""

from pathlib import Path
import json

from .model import Workflow, WorkflowError, parse_workflow, workflow_digest


def load_run_definition(run: dict) -> tuple[Workflow, Path]:
    try:
        snapshot = json.loads(run["workflow_json"])
    except (ValueError, TypeError, RecursionError) as exc:
        raise WorkflowError("stored workflow snapshot is not valid JSON") from exc
    if not isinstance(snapshot, dict) or set(snapshot) != {"workflow", "workdir"}:
        raise WorkflowError("stored snapshot must contain workflow and workdir")
    directory = snapshot["workdir"]
    if not isinstance(directory, str) or not directory or "\0" in directory:
        raise WorkflowError("stored work directory must be a nonempty path string")
    workflow = parse_workflow(snapshot["workflow"])
    if workflow_digest(workflow) != run["digest"]:
        raise WorkflowError("stored workflow does not match its fingerprint")
    root = Path(directory)
    if not root.is_absolute():
        raise WorkflowError("stored work directory must be absolute")
    try:
        return workflow, root.resolve()
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve stored work directory: {exc}") from exc
