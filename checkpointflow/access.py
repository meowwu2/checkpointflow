"""Reject unordered file accesses that cannot safely execute concurrently."""

from dataclasses import dataclass
from pathlib import Path, PureWindowsPath
import unicodedata

from .model import Task, WorkflowError
from .operations import safe_path, validate_operation


@dataclass(frozen=True)
class _Access:
    task_id: str
    path: Path
    key: tuple[str, ...]
    writes: bool
    identity: tuple[int, int] | None


def _validate_portable_components(task: Task) -> None:
    if task.op not in ("write_json", "collect", "hash_file") or not isinstance(task.params, dict):
        return
    value = task.params.get("path")
    if not isinstance(value, str):
        return  # The existing operation validator reports missing/invalid paths.
    relative = Path(value)
    if relative.is_absolute() or PureWindowsPath(value).drive:
        return  # Preserve the existing relative-path rejection.
    for component in relative.parts:
        if component in (".", ".."):
            continue  # Normal traversal is resolved and constrained by safe_path.
        if component.endswith((".", " ")) or ":" in component:
            raise WorkflowError(
                f"task {task.id!r}: parallel file path has an ambiguous component {component!r}; "
                "component names may not end with a dot/space or contain a colon"
            )


def validate_parallel_access(ordered: tuple[Task, ...], root: Path) -> None:
    """Validate the built-ins' unordered read/write paths without creating files.

    ``ordered`` is an already validated topological plan. Dependency-ordered
    accesses never execute together, even when the dependency is transitive.
    Existing aliases are resolved before comparison. Portable comparison keys
    normalize Unicode and case, conservatively rejecting case-distinct POSIX
    writers as well. Ambiguous native names are rejected before resolution.
    Unavailable/zero inode
    identities are not treated as proof that unrelated paths refer to one file.
    This does not coordinate other programs changing the workspace concurrently.
    """
    root = Path(root).resolve()
    ancestors: dict[str, set[str]] = {}
    accesses = []
    for task in ordered:
        if task.id in ancestors or any(dependency not in ancestors for dependency in task.needs):
            raise WorkflowError("parallel access validation requires a unique topological task plan")
        predecessors = set(task.needs)
        for dependency in task.needs:
            predecessors.update(ancestors[dependency])
        ancestors[task.id] = predecessors
        _validate_portable_components(task)
        # Validate every operation, including operations with no file access;
        # a future operation must declare a policy before concurrent execution.
        validate_operation(task, root)
        if task.op == "fail_once":
            continue
        if task.op not in ("write_json", "collect", "hash_file"):
            raise WorkflowError(f"task {task.id!r}: no parallel file access policy for {task.op!r}")
        path = safe_path(root, task.params["path"])
        try:
            metadata = path.stat()
        except FileNotFoundError:
            identity = None
        else:
            identity = ((metadata.st_dev, metadata.st_ino)
                        if metadata.st_dev and metadata.st_ino else None)
        key = tuple(unicodedata.normalize("NFC", component.casefold())
                    for component in path.relative_to(root).parts)
        accesses.append(_Access(task.id, path, key, task.op != "hash_file", identity))

    for position, left in enumerate(accesses):
        for right in accesses[position + 1:]:
            if not (left.writes or right.writes):
                continue
            if left.task_id in ancestors[right.task_id] or right.task_id in ancestors[left.task_id]:
                continue
            shared_length = min(len(left.key), len(right.key))
            overlap = left.key[:shared_length] == right.key[:shared_length]
            alias = left.identity is not None and left.identity == right.identity
            if overlap or alias:
                left_path = left.path.relative_to(root).as_posix()
                right_path = right.path.relative_to(root).as_posix()
                raise WorkflowError(
                    f"parallel file access conflict between tasks {left.task_id!r} ({left_path!r}) "
                    f"and {right.task_id!r} ({right_path!r}); add a dependency or use separate paths"
                )
