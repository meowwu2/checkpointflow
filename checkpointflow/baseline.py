"""Explicitly capture selected inputs into a new pinned workflow definition."""

import json
from pathlib import Path

from .fingerprints import expected_fingerprint, observe_file
from .model import Workflow, WorkflowError, canonical_json, parse_workflow
from .operations import safe_path, validate_operation
from .planner import plan
from .supersession import validate_supersession_paths


def capture_inputs(
    workflow: Workflow, workdir: Path | str, task_ids: tuple[str, ...], *,
    replace_expected: bool = False,
) -> Workflow:
    """Return an independent definition after every selected capture succeeds.

    Only explicitly selected hash_file contents are observed. Existing expected
    values must match unless replacement was explicitly requested. The source
    object and files are never changed, and no tasks, journals or locks are
    created. Observations are per file, not a cross-file snapshot or execution
    history; the resulting expected assertions are checked again on execution.
    """
    if type(replace_expected) is not bool:
        raise WorkflowError("replace_expected must be a boolean")
    if (not isinstance(task_ids, tuple) or not task_ids
            or any(not isinstance(task_id, str) or not task_id for task_id in task_ids)):
        raise WorkflowError("baseline task_ids must be a nonempty tuple of task identities")
    if len(set(task_ids)) != len(task_ids):
        raise WorkflowError("baseline task identities must be unique")
    # Canonicalization deep-copies mutable params and applies the public model
    # schema. Selection, the whole DAG and all operations validate before I/O.
    data = json.loads(canonical_json(workflow))
    frozen = parse_workflow(data)
    ordered = plan(frozen)
    tasks = {task.id: task for task in ordered}
    for task_id in task_ids:
        if task_id not in tasks:
            raise WorkflowError(f"unknown baseline task: {task_id!r}")
        if tasks[task_id].op != "hash_file":
            raise WorkflowError(f"baseline task {task_id!r} must use hash_file")
    try:
        root = Path(workdir).resolve()
        for task in ordered:
            validate_operation(task, root)
        validate_supersession_paths(ordered, root)
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot validate baseline paths: {exc}") from exc
    captured = {}
    for task_id in sorted(task_ids):
        task = tasks[task_id]
        try:
            target = safe_path(root, task.params["path"])
            observed = observe_file(target)
        except (OSError, RuntimeError) as exc:
            raise WorkflowError(f"cannot capture baseline for task {task_id!r}: {exc}") from exc
        if observed is None:
            raise WorkflowError(f"baseline task {task_id!r} requires a regular file")
        observed = expected_fingerprint(observed)
        if ("expected" in task.params and not replace_expected
                and observed != expected_fingerprint(task.params["expected"])):
            raise WorkflowError(
                f"baseline for task {task_id!r} differs from existing expected; "
                "explicit replacement is required"
            )
        captured[task_id] = observed
    for task in data["tasks"]:
        if task["id"] in captured:
            task["params"]["expected"] = captured[task["id"]]
    return parse_workflow(data)
