"""Validate explicit ordered producers permitted to supersede input evidence."""

from pathlib import Path

from .model import Task, WorkflowError


OUTPUT_OPERATIONS = frozenset({"write_json", "collect"})


def supersession_targets(tasks: tuple[Task, ...] | list[Task]) -> dict[str, str]:
    """Check references and transitive dependency order without filesystem I/O.

    Called after ordinary model/DAG validation. No annotation means no changed
    dependency semantics. An annotation permits evidence substitution only;
    it never adds an edge, executes work or changes a saved successful result.
    """
    by_id = {task.id: task for task in tasks}
    targets = {}
    for reader in tasks:
        if "superseded_by" not in reader.params:
            continue
        producer_id = reader.params["superseded_by"]
        if reader.op != "hash_file":
            raise WorkflowError(f"task {reader.id!r}: superseded_by is only supported by hash_file")
        if not isinstance(producer_id, str) or not producer_id or producer_id not in by_id:
            raise WorkflowError(f"task {reader.id!r}: superseded_by must name an existing output task")
        producer = by_id[producer_id]
        if producer.op not in OUTPUT_OPERATIONS:
            raise WorkflowError(f"task {reader.id!r}: superseding task must use write_json or collect")
        pending, visited = list(producer.needs), set()
        while pending:
            current = pending.pop()
            if current in visited:
                continue
            visited.add(current)
            pending.extend(by_id[current].needs)
        if reader.id not in visited:
            raise WorkflowError(f"task {reader.id!r}: superseding output must depend on the input transitively")
        targets[reader.id] = producer_id
    return targets


def validate_supersession_paths(tasks: tuple[Task, ...], root: Path) -> None:
    """Validate current declared paths after ordinary operation validation."""
    from .operations import safe_path  # Keep dependency-only planning free of file operations.
    by_id = {task.id: task for task in tasks}
    for reader_id, producer_id in supersession_targets(tasks).items():
        try:
            reader_path = safe_path(root, by_id[reader_id].params.get("path")).relative_to(root).as_posix()
            producer_path = safe_path(root, by_id[producer_id].params.get("path")).relative_to(root).as_posix()
        except (OSError, RuntimeError) as exc:
            raise WorkflowError(f"cannot resolve supersession paths: {exc}") from exc
        if reader_path != producer_path:
            raise WorkflowError(f"task {reader_id!r}: superseding output must resolve to the same input path")
