"""Small, explicit operations whose effects are confined to a workspace."""

from hashlib import sha256
from pathlib import Path, PureWindowsPath
from typing import Any
import json
import os
import tempfile

from .model import Task, WorkflowError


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
        "write_json": {"path", "data"},
        "hash_file": {"path"},
        "collect": {"path"},
        "fail_once": set(),
    }
    if task.op not in fields:
        raise WorkflowError(f"task {task.id!r}: unsupported operation {task.op!r}")
    if set(task.params) != fields[task.op]:
        raise WorkflowError(
            f"task {task.id!r}: {task.op} requires exactly {sorted(fields[task.op])}"
        )
    if "path" in task.params:
        safe_path(root, task.params["path"])


def _write_json(root: Path, path: str, data: Any) -> dict:
    target = safe_path(root, path)
    content = (json.dumps(data, ensure_ascii=False, allow_nan=False, sort_keys=True,
                          indent=2) + "\n").encode("utf-8")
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
    return {"path": target.relative_to(root).as_posix(), "bytes": len(content),
            "sha256": sha256(content).hexdigest()}


def execute_operation(task: Task, root: Path, attempt: int, inputs: dict) -> dict:
    validate_operation(task, root)
    if task.op == "write_json":
        return _write_json(root, task.params["path"], task.params["data"])
    if task.op == "collect":
        return _write_json(root, task.params["path"], inputs)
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
        raise RuntimeError("intentional first-attempt failure; resume this run to retry")
    return {"attempt": attempt, "recovered": True}
