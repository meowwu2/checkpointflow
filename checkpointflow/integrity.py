"""Read-only diagnostics for artifacts recorded by successful output tasks."""

from hashlib import sha256
from pathlib import Path, PurePosixPath
import os
import re
import stat

from .journal import Journal
from .model import WorkflowError
from .operations import safe_path
from .planner import plan
from .snapshot import load_run_definition


_STATUSES = ("ok", "missing", "modified", "invalid", "unreadable", "not_file")
_OUTPUT_OPERATIONS = {"write_json", "collect"}


def _expected_output(result: object, root: Path) -> tuple[str, dict, Path]:
    if not isinstance(result, dict):
        raise WorkflowError("successful output result must contain artifact metadata")
    path = result.get("path")
    size = result.get("bytes")
    digest = result.get("sha256")
    if not isinstance(path, str) or not path:
        raise WorkflowError("recorded artifact path must be a relative path string")
    if PurePosixPath(path).as_posix() != path or ".." in PurePosixPath(path).parts:
        raise WorkflowError("recorded artifact path must be normalized without parent traversal")
    if type(size) is not int or size < 0:
        raise WorkflowError("recorded artifact bytes must be a nonnegative integer")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise WorkflowError("recorded artifact sha256 must contain 64 lowercase hex digits")
    target = safe_path(root, path)
    return path, {"bytes": size, "sha256": digest}, target


def _file_identity(metadata: os.stat_result) -> tuple:
    return metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns


def _observe(target: Path) -> dict | None:
    """Hash a regular file using bounded reads, rejecting observable concurrent edits.

    A None result identifies a nonregular target without opening it (notably FIFO).
    This remains a point-in-time diagnostic, not a filesystem transaction.
    """
    before_path = target.stat()
    if not stat.S_ISREG(before_path.st_mode):
        return None
    with target.open("rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or _file_identity(before) != _file_identity(before_path):
            raise OSError("artifact changed while opening it; check again")
        remaining = before.st_size
        digest = sha256()
        while remaining:
            chunk = stream.read(min(1024 * 1024, remaining))
            if not chunk:
                raise OSError("artifact changed during verification; check again")
            digest.update(chunk)
            remaining -= len(chunk)
        if stream.read(1) or _file_identity(os.fstat(stream.fileno())) != _file_identity(before):
            raise OSError("artifact changed during verification; check again")
    if _file_identity(target.stat()) != _file_identity(before):
        raise OSError("artifact changed during verification; check again")
    return {"bytes": before.st_size, "sha256": digest.hexdigest()}


def _check_output(task_id: str, result: object, root: Path) -> dict:
    recorded = result.get("path") if isinstance(result, dict) else None
    entry = {"task_id": task_id, "path": recorded if isinstance(recorded, str) else None,
             "status": "invalid", "expected": None, "observed": None}
    try:
        path, expected, target = _expected_output(result, root)
    except (WorkflowError, OSError, RuntimeError, ValueError) as exc:
        entry["error"] = str(exc)
        return entry
    entry.update(path=path, expected=expected)
    try:
        observed = _observe(target)
    except FileNotFoundError:
        entry["status"] = "missing"
    except (OSError, RuntimeError, ValueError) as exc:
        entry.update(status="unreadable", error=str(exc))
    else:
        if observed is None:
            entry["status"] = "not_file"
        else:
            entry.update(observed=observed, status="ok" if observed == expected else "modified")
    return entry


def check_run(database: Path | str, run_id: str) -> dict:
    """Report output integrity without executing tasks or modifying checkpoints."""
    if not Path(database).is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        run, states = journal.read_run_snapshot(run_id)
    workflow, root = load_run_definition(run)
    plan(workflow)  # Validate dependencies without preflighting current task paths.
    if set(states) != {task.id for task in workflow.tasks}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    artifacts = []
    skipped = []
    for task in sorted(workflow.tasks, key=lambda item: item.id):
        if task.op not in _OUTPUT_OPERATIONS:
            skipped.append({"task_id": task.id, "reason": "not_output"})
        elif states[task.id]["status"] != "succeeded":
            skipped.append({"task_id": task.id, "reason": "not_succeeded"})
        else:
            artifacts.append(_check_output(task.id, states[task.id]["result"], root))
    summary = {"checked": len(artifacts), **{status: 0 for status in _STATUSES}}
    for artifact in artifacts:
        summary[artifact["status"]] += 1
    return {"run_id": run_id, "status": run["status"], "digest": run["digest"],
            "ok": summary["checked"] == summary["ok"], "artifacts": artifacts,
            "skipped": skipped, "summary": summary}
