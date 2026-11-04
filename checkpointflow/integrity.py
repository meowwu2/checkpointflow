"""Read-only diagnostics for files observed by successful tasks."""

from hashlib import sha256
from pathlib import Path, PurePosixPath
import os
import re
import stat

from .journal import Journal
from .model import Task, WorkflowError
from .operations import safe_path
from .planner import plan
from .snapshot import load_run_definition


_STATUSES = ("ok", "missing", "modified", "invalid", "unreadable", "not_file")
_OUTPUT_OPERATIONS = {"write_json", "collect"}


def _recorded_fingerprint(result: object, *, input_file: bool = False) -> tuple[str, dict]:
    label = "input" if input_file else "artifact"
    if not isinstance(result, dict):
        if input_file:
            raise WorkflowError("successful hash_file result must contain input metadata")
        raise WorkflowError("successful output result must contain artifact metadata")
    path = result.get("path")
    size = result.get("bytes")
    digest = result.get("sha256")
    if not isinstance(path, str) or not path:
        raise WorkflowError(f"recorded {label} path must be a relative path string")
    if PurePosixPath(path).as_posix() != path or ".." in PurePosixPath(path).parts:
        raise WorkflowError(f"recorded {label} path must be normalized without parent traversal")
    if type(size) is not int or size < 0:
        raise WorkflowError(f"recorded {label} bytes must be a nonnegative integer")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise WorkflowError(f"recorded {label} sha256 must contain 64 lowercase hex digits")
    return path, {"bytes": size, "sha256": digest}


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
        path, expected = _recorded_fingerprint(result)
        target = safe_path(root, path)
    except (WorkflowError, OSError, RuntimeError, ValueError) as exc:
        entry["error"] = str(exc)
        return entry
    entry.update(path=path, expected=expected)
    return _compare_file(entry, target)


def _compare_file(entry: dict, target: Path) -> dict:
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
            entry.update(observed=observed, status="ok" if observed == entry["expected"] else "modified")
    return entry


def _read_integrity_snapshot(database: Path | str, run_id: str) -> tuple[dict, dict, list[Task], Path]:
    if not Path(database).is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        run, states = journal.read_run_snapshot(run_id)
    workflow, root = load_run_definition(run)
    plan(workflow)  # Validate dependencies without preflighting current task paths.
    if set(states) != {task.id for task in workflow.tasks}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    return run, states, sorted(workflow.tasks, key=lambda task: task.id), root


def _summarize(entries: list[dict], statuses: tuple[str, ...]) -> dict:
    summary = {"checked": len(entries), **{status: 0 for status in statuses}}
    for entry in entries:
        summary[entry["status"]] += 1
    return summary


def check_run(database: Path | str, run_id: str) -> dict:
    """Report output integrity without executing tasks or modifying checkpoints."""
    run, states, tasks, root = _read_integrity_snapshot(database, run_id)
    artifacts = []
    skipped = []
    for task in tasks:
        if task.op not in _OUTPUT_OPERATIONS:
            skipped.append({"task_id": task.id, "reason": "not_output"})
        elif states[task.id]["status"] != "succeeded":
            skipped.append({"task_id": task.id, "reason": "not_succeeded"})
        else:
            artifacts.append(_check_output(task.id, states[task.id]["result"], root))
    summary = _summarize(artifacts, _STATUSES)
    return {"run_id": run_id, "status": run["status"], "digest": run["digest"],
            "ok": summary["checked"] == summary["ok"], "artifacts": artifacts,
            "skipped": skipped, "summary": summary}


def _check_input(entry: dict, result: object, root: Path) -> dict:
    recorded = result.get("path") if isinstance(result, dict) else None
    entry.update(path=recorded if isinstance(recorded, str) else None, resolved_path=None,
                 status="invalid", expected=None, observed=None)
    try:
        recorded, expected = _recorded_fingerprint(result, input_file=True)
        recorded_path = Path(recorded)
        if (recorded == "." or "\0" in recorded or recorded_path.anchor
                or recorded_path.as_posix() != recorded):
            raise WorkflowError("recorded input path must be a normalized relative file path")
        entry["expected"] = expected
        target = safe_path(root, entry["declared_path"])
        resolved = target.relative_to(root).as_posix()
    except OSError as exc:
        entry.update(status="unreadable", error=str(exc))
        return entry
    except (ValueError, RuntimeError) as exc:
        entry["error"] = str(exc)
        return entry
    entry["resolved_path"] = resolved
    if resolved != recorded:
        entry["status"] = "retargeted"
        return entry
    return _compare_file(entry, target)


def preflight_run(database: Path | str, run_id: str) -> dict:
    """Compare recorded outputs and input fingerprints with current files."""
    run, states, tasks, root = _read_integrity_snapshot(database, run_id)
    dependents = {task.id: [] for task in tasks if task.op == "hash_file"}
    for task in tasks:
        for dependency in task.needs:
            if dependency in dependents:
                dependents[dependency].append({"task_id": task.id, "status": states[task.id]["status"]})

    artifacts = []
    inputs = []
    unobserved_inputs = []
    for task in tasks:
        state = states[task.id]
        if task.op == "hash_file":
            declared = task.params.get("path")
            entry = {"task_id": task.id, "declared_path": declared if isinstance(declared, str) else None,
                     "dependents": dependents[task.id]}
            if state["status"] == "succeeded":
                inputs.append(_check_input(entry, state["result"], root))
            else:
                unobserved_inputs.append({**entry, "status": state["status"]})
        elif task.op in _OUTPUT_OPERATIONS and state["status"] == "succeeded":
            artifacts.append(_check_output(task.id, state["result"], root))

    summary = _summarize(artifacts + inputs, (*_STATUSES, "retargeted"))
    summary["unobserved_inputs"] = len(unobserved_inputs)
    return {"run_id": run_id, "status": run["status"], "digest": run["digest"],
            "ok": summary["checked"] == summary["ok"], "artifacts": artifacts,
            "inputs": inputs, "unobserved_inputs": unobserved_inputs, "summary": summary}
