"""Export one committed run record without inspecting or changing its artifacts."""

import json
from pathlib import Path

from .journal import Journal
from .model import WorkflowError, canonical_json
from .snapshot import load_run_definition


def export_run(database: Path | str, run_id: str) -> dict:
    """Return a versioned JSON record of one consistent journal snapshot.

    This is a diagnostic export, not an importable backup or an assertion that
    outputs still exist. Incomplete and failed runs retain their stored states.
    """
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        journal.validate_schema()
        run, states, events = journal.read_run_record(run_id)
    workflow, _ = load_run_definition(run, resolve_workdir=False)
    if set(states) != {task.id for task in workflow.tasks}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    # The loader validates this snapshot without resolving its work directory.
    # Preserve the original string, including its saved separators and aliases.
    saved_workdir = json.loads(run["workflow_json"])["workdir"]
    return {
        "format": "checkpointflow.run-export",
        "format_version": 1,
        "run": {
            "id": run["id"],
            "status": run["status"],
            "digest": run["digest"],
            "workflow": json.loads(canonical_json(workflow)),
            "workdir": saved_workdir,
        },
        "tasks": {task_id: states[task_id] for task_id in sorted(states)},
        "events": events,
    }
