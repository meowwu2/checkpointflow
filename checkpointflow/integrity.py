"""Read-only diagnostics for files observed by successful tasks."""

from pathlib import Path, PurePosixPath
import re

from .fingerprints import expected_fingerprint, observe_file as _observe
from .journal import Journal
from .model import Task, WorkflowError
from .operations import safe_path
from .planner import plan
from .snapshot import load_mapped_definition, load_run_definition
from .supersession import supersession_targets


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
        if "declared_expected" in entry:
            baseline = expected_fingerprint(entry["declared_expected"])
            entry["declared_expected"] = baseline
            if expected != baseline:
                raise WorkflowError("recorded input fingerprint differs from declared expected")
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


def _check_declared_input(entry: dict, value: object, root: Path) -> dict:
    """Check a definition's baseline without claiming a successful task read."""
    entry.update(source="definition", path=None, resolved_path=None,
                 status="invalid", expected=None, observed=None)
    try:
        entry["expected"] = expected_fingerprint(value)
        target = safe_path(root, entry["declared_path"])
        entry["resolved_path"] = target.relative_to(root).as_posix()
    except OSError as exc:
        entry.update(status="unreadable", error=str(exc))
        return entry
    except (ValueError, RuntimeError) as exc:
        entry["error"] = str(exc)
        return entry
    return _compare_file(entry, target)


def _apply_supersession(entry: dict, reader: Task, producer: Task, states: dict,
                        artifact: dict | None, root: Path) -> None:
    """Substitute verified current evidence while retaining the old fingerprint."""
    proof = {"task_id": producer.id, "status": "not_succeeded"}
    entry["supersession"] = proof
    if states[producer.id]["status"] != "succeeded":
        return  # Ordinary historical input evidence still decides admission.
    proof["status"] = "unverified"
    if entry["status"] not in ("ok", "modified"):
        proof["reason"] = "historical_input_not_verified"
        return  # Never mask malformed, retargeted or inaccessible input records.
    try:
        for task_id in (reader.id, producer.id):
            attempts = states[task_id]["attempts"]
            if type(attempts) is not int or attempts < 1:
                raise WorkflowError("supersession requires recorded successful attempts")
        path, expected = _recorded_fingerprint(states[producer.id]["result"])
        proof.update(path=path, expected=expected)
        if path != entry["path"]:
            raise WorkflowError("superseding output historical path differs from input")
        current = safe_path(root, producer.params.get("path")).relative_to(root).as_posix()
        if current != path:
            raise WorkflowError("superseding output declared path was retargeted")
        if artifact is None or artifact["status"] != "ok":
            raise WorkflowError("superseding output is not currently verified")
        if entry["observed"] != expected:
            raise WorkflowError("input observation differs from superseding output fingerprint")
    except (ValueError, OSError, RuntimeError) as exc:
        proof["reason"] = str(exc)
        entry["error"] = f"cannot verify supersession: {exc}"
        if entry["status"] == "ok":
            entry["status"] = "invalid"
        return
    proof["status"] = "verified"
    entry["status"] = "superseded"


def preflight_run(database: Path | str, run_id: str) -> dict:
    """Compare recorded outputs and input fingerprints with current files."""
    run, states, tasks, root = _read_integrity_snapshot(database, run_id)
    return _preflight_report(run, states, tasks, root)


def preflight_mapped_run(database: Path | str, run_id: str, workdir: Path | str) -> dict:
    """Preview file evidence in an explicit root without changing any run.

    The saved root is not resolved or read. This does not create an identity,
    copy files, apply a mapping or authorize resume in the candidate directory.
    """
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        run, states = journal.read_run_snapshot(run_id)
    workflow, recorded, root = load_mapped_definition(run, workdir)
    plan(workflow)
    if set(states) != {task.id for task in workflow.tasks}:
        raise WorkflowError("stored task checkpoints do not match the workflow")
    try:
        resolved_database = database.resolve()
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve journal path: {exc}") from exc
    if resolved_database.is_relative_to(root) or root.is_relative_to(resolved_database):
        raise WorkflowError("journal and mapped work directory must have separate paths")
    report = _preflight_report(run, states, sorted(workflow.tasks, key=lambda task: task.id), root)
    report["mapping"] = {"mode": "preview", "recorded_workdir": recorded, "target_workdir": str(root)}
    return report


def _preflight_report(run: dict, states: dict, tasks: list[Task], root: Path) -> dict:
    """Compare one captured checkpoint set with one selected filesystem root."""
    dependents = {task.id: [] for task in tasks if task.op == "hash_file"}
    for task in tasks:
        for dependency in task.needs:
            if dependency in dependents:
                dependents[dependency].append({"task_id": task.id, "status": states[task.id]["status"]})

    artifacts = []
    inputs = []
    unobserved_inputs = []
    declared_inputs = []
    has_declarations = False
    for task in tasks:
        state = states[task.id]
        if task.op == "hash_file":
            declared = task.params.get("path")
            entry = {"task_id": task.id, "declared_path": declared if isinstance(declared, str) else None,
                     "dependents": dependents[task.id]}
            has_expected = "expected" in task.params
            has_declarations |= has_expected
            if state["status"] == "succeeded":
                if has_expected:
                    entry["declared_expected"] = task.params["expected"]
                inputs.append(_check_input(entry, state["result"], root))
            else:
                unobserved_inputs.append({**entry, "status": state["status"]})
                if has_expected:
                    declared_inputs.append(_check_declared_input(
                        {**entry, "task_status": state["status"]}, task.params["expected"], root,
                    ))
        elif task.op in _OUTPUT_OPERATIONS and state["status"] == "succeeded":
            artifacts.append(_check_output(task.id, state["result"], root))

    targets = supersession_targets(tasks)
    if targets:
        by_id = {task.id: task for task in tasks}
        output_checks = {entry["task_id"]: entry for entry in artifacts}
        for entry in inputs:
            if entry["task_id"] in targets:
                producer_id = targets[entry["task_id"]]
                _apply_supersession(entry, by_id[entry["task_id"]], by_id[producer_id],
                                    states, output_checks.get(producer_id), root)
    statuses = (*_STATUSES, "retargeted") + (("superseded",) if targets else ())
    summary = _summarize(artifacts + inputs + declared_inputs, statuses)
    summary["unobserved_inputs"] = len(unobserved_inputs)
    report = {"run_id": run["id"], "status": run["status"], "digest": run["digest"],
              "ok": summary["checked"] == summary["ok"] + summary.get("superseded", 0), "artifacts": artifacts,
              "inputs": inputs, "unobserved_inputs": unobserved_inputs, "summary": summary}
    if has_declarations:
        report["declared_inputs"] = declared_inputs
        summary["declared_inputs"] = len(declared_inputs)
    return report
