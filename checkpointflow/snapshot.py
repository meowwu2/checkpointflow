"""Load the pinned workflow definition shared by resume and diagnostics."""

from pathlib import Path, PurePosixPath, PureWindowsPath
import json

from .model import Workflow, WorkflowError, parse_workflow, workflow_digest


def _stored_definition(run: dict) -> tuple[Workflow, str]:
    """Validate the pinned workflow identity separately from a filesystem root."""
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
    return workflow, directory


def load_run_definition(run: dict, *, resolve_workdir: bool = True) -> tuple[Workflow, Path]:
    """Validate pinned identity, optionally avoiding workdir filesystem access.

    Execution and artifact checks resolve the recorded directory by default.
    A log-only consumer can retain the lexical path without resolving links
    or requiring the directory to remain accessible.
    """
    workflow, directory = _stored_definition(run)
    root = Path(directory)
    if not root.is_absolute():
        raise WorkflowError("stored work directory must be absolute")
    if not resolve_workdir:
        return workflow, root
    try:
        return workflow, root.resolve()
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve stored work directory: {exc}") from exc


def load_mapped_definition(run: dict, workdir: Path | str) -> tuple[Workflow, str, Path]:
    """Select an explicit target without touching the recorded root.

    The recorded root remains an absolute POSIX/Windows label, not a path to
    resolve on this host. Execution still uses load_run_definition unchanged.
    """
    workflow, recorded = _stored_definition(run)
    if not (PurePosixPath(recorded).is_absolute() or PureWindowsPath(recorded).is_absolute()):
        raise WorkflowError("stored work directory must be absolute")
    return workflow, recorded, resolve_mapped_workdir(workdir)


def resolve_mapped_workdir(workdir: Path | str) -> Path:
    """Resolve an explicitly selected existing candidate without any saved root IO."""
    if (not isinstance(workdir, (str, Path))
            or isinstance(workdir, str) and (not workdir or "\0" in workdir)):
        raise WorkflowError("mapped work directory must be a nonempty path")
    try:
        target = Path(workdir).resolve(strict=True)
        if not target.is_dir():
            raise WorkflowError("mapped work directory must be an existing directory")
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve mapped work directory: {exc}") from exc
    return target
