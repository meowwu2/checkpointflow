"""Small, explicit operations whose effects are confined to a workspace."""

from hashlib import sha256
from pathlib import Path, PureWindowsPath
from typing import Any
import json
import os
import stat
import tempfile

from .model import Task, WorkflowError
from .retry import RetryableOperationError


def safe_path(root: Path, value: object) -> Path:
    if not isinstance(value, str) or not value or "\0" in value:
        raise WorkflowError("operation path must be a nonempty relative string")
    relative = Path(value)
    if relative.is_absolute() or PureWindowsPath(value).drive:
        raise WorkflowError("operation path must be relative to the work directory")
    candidate = (root / relative).resolve()
    if not candidate.is_relative_to(root.resolve()) or candidate == root.resolve():
        raise WorkflowError("operation path escapes the work directory")
    return candidate


def validate_operation(task: Task, root: Path) -> None:
    fields = {
        "write_json": ({"path", "data"}, {"on_conflict"}),
        "hash_file": ({"path"}, set()),
        "collect": ({"path"}, {"on_conflict"}),
        "fail_once": (set(), set()),
    }
    if not isinstance(task.op, str) or task.op not in fields:
        raise WorkflowError(f"task {task.id!r}: unsupported operation {task.op!r}")
    if not isinstance(task.params, dict):
        raise WorkflowError(f"task {task.id!r}: operation params must be a JSON object")
    required, optional = fields[task.op]
    if not required <= set(task.params) or not set(task.params) <= required | optional:
        raise WorkflowError(
            f"task {task.id!r}: {task.op} requires {sorted(required)}"
            f" and allows optional fields {sorted(optional)}"
        )
    if "on_conflict" in task.params:
        policy = task.params["on_conflict"]
        if not isinstance(policy, str) or policy not in {"replace", "error"}:
            raise WorkflowError(
                f"task {task.id!r}: on_conflict must be 'replace' or 'error'"
            )
    if "path" in task.params:
        safe_path(root, task.params["path"])
    if task.op == "write_json":
        _json_content(task.params["data"])


def _json_content(data: Any) -> bytes:
    try:
        return (json.dumps(data, ensure_ascii=False, allow_nan=False, sort_keys=True,
                           indent=2) + "\n").encode("utf-8")
    except (TypeError, ValueError, UnicodeError, RecursionError) as error:
        raise WorkflowError(f"operation data must be serializable UTF-8 JSON: {error}") from error


def _matches_content(target: Path, content: bytes) -> bool | None:
    """Return None for an absent target, comparing existing files with bounded reads.

    This assumes the work directory is not concurrently modified by other programs,
    as do the path checks and publication itself. It is not a filesystem transaction.
    """
    try:
        metadata = target.stat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(metadata.st_mode):
        raise WorkflowError(f"output target must be a regular file: {target.name!r}")
    if metadata.st_size != len(content):
        return False
    with target.open("rb") as stream:
        offset = 0
        while offset < len(content):
            chunk = stream.read(min(1024 * 1024, len(content) - offset))
            if not chunk or chunk != content[offset:offset + len(chunk)]:
                return False
            offset += len(chunk)
        return True


def _write_json(root: Path, path: str, data: Any, on_conflict: str) -> dict:
    target = safe_path(root, path)
    content = _json_content(data)
    result = {"path": target.relative_to(root).as_posix(), "bytes": len(content),
              "sha256": sha256(content).hexdigest()}
    same_content = _matches_content(target, content)
    if same_content:
        return result
    if same_content is False and on_conflict == "error":
        raise WorkflowError(f"output conflict at {path!r}: existing content differs")
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=".checkpoint-", dir=target.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return result


def execute_operation(task: Task, root: Path, attempt: int, inputs: dict) -> dict:
    validate_operation(task, root)
    if task.op == "write_json":
        return _write_json(root, task.params["path"], task.params["data"],
                           task.params.get("on_conflict", "replace"))
    if task.op == "collect":
        return _write_json(root, task.params["path"], inputs,
                           task.params.get("on_conflict", "replace"))
    if task.op == "hash_file":
        source = safe_path(root, task.params["path"])
        digest = sha256()
        size = 0
        with source.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                size += len(chunk)
        return {"path": source.relative_to(root).as_posix(), "bytes": size,
                "sha256": digest.hexdigest()}
    if attempt == 1:
        raise RetryableOperationError("intentional first-attempt failure; resume this run to retry")
    return {"attempt": attempt, "recovered": True}
