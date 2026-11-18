"""Inventory recorded file evidence without accessing the saved work directory."""

from pathlib import Path, PurePosixPath, PureWindowsPath
import sqlite3

from .fingerprints import expected_fingerprint
from .integrity import _recorded_fingerprint
from .journal import Journal, JournalError, _decode_json
from .model import WorkflowError
from .planner import plan
from .snapshot import _stored_definition
from .supersession import OUTPUT_OPERATIONS, supersession_targets


_FILE_OPERATIONS = OUTPUT_OPERATIONS | {"hash_file"}
_MAX_TASKS = 1000
_MAX_RESULT_BYTES = 16384


def _selection(value: tuple[str, ...] | None) -> tuple[str, ...] | None:
    if value is None:
        return None
    if (not isinstance(value, tuple) or not 1 <= len(value) <= _MAX_TASKS
            or any(not isinstance(task_id, str) or not task_id or "\0" in task_id for task_id in value)
            or len(set(value)) != len(value)):
        raise WorkflowError("manifest task_ids must be a tuple of 1-1000 unique nonempty task ids")
    return tuple(sorted(value))


def _declared_path(value: object) -> str:
    # A declaration is a label, never resolved or joined to a host path here.
    if not isinstance(value, str) or not value or "\0" in value:
        raise WorkflowError("manifest file task must declare a nonempty path string")
    return value


def _historical_file(result: object, *, input_file: bool) -> tuple[str, dict]:
    path, fingerprint = _recorded_fingerprint(result, input_file=input_file)
    if path == "." or "\0" in path or PurePosixPath(path).is_absolute():
        raise WorkflowError("manifest recorded path must be a normalized relative POSIX file label")
    return path, fingerprint


def _capture(journal: Journal, run_id: str, selected: tuple[str, ...] | None) -> dict:
    connection = journal._db()
    if connection.in_transaction:
        raise JournalError("Cannot build manifest during an active transaction")
    try:
        connection.execute("BEGIN")
        try:
            journal.validate_schema()
            encoding = connection.execute("PRAGMA encoding").fetchone()[0]
            storage_budget = _MAX_RESULT_BYTES * (2 if encoding.upper().startswith("UTF-16") else 1)
            run = journal.get_run(run_id)
            workflow, root_label = _stored_definition(run)
            if not (PurePosixPath(root_label).is_absolute() or PureWindowsPath(root_label).is_absolute()):
                raise WorkflowError("manifest stored work directory must be absolute")
            tasks = {task.id: task for task in plan(workflow)}
            relations = supersession_targets(workflow.tasks)
            states = {row["task_id"]: dict(row) for row in connection.execute(
                "SELECT task_id,status,attempts FROM tasks WHERE run_id=?", (run_id,))}
            if set(states) != set(tasks):
                raise WorkflowError("stored task checkpoints do not match the workflow")
            if run["status"] not in ("running", "succeeded", "failed", "cancelled"):
                raise WorkflowError("invalid stored run status")
            for task_id, state in states.items():
                if (state["status"] not in ("pending", "running", "succeeded", "failed")
                        or type(state["attempts"]) is not int or state["attempts"] < 0
                        or state["status"] != "pending" and state["attempts"] == 0):
                    raise WorkflowError("invalid manifest checkpoint status or attempts")
                if state["status"] == "succeeded" and any(
                        states[dep]["status"] != "succeeded" for dep in tasks[task_id].needs):
                    raise WorkflowError("successful manifest checkpoint has unfinished dependencies")
            if run["status"] == "succeeded" and (run["cancel_requested"] or any(
                    state["status"] != "succeeded" for state in states.values())):
                raise WorkflowError("succeeded manifest run has unfinished checkpoints")
            if run["status"] == "cancelled" and (run["cancel_requested"] or any(
                    state["status"] == "running" for state in states.values())):
                raise WorkflowError("cancelled manifest run has unsettled checkpoints")
            file_ids = {task_id for task_id, task in tasks.items() if task.op in _FILE_OPERATIONS}
            chosen = tuple(sorted(file_ids)) if selected is None else selected
            if len(chosen) > _MAX_TASKS:
                raise WorkflowError("manifest selects more than 1000 file tasks; select an explicit subset")
            if not set(chosen) <= file_ids:
                raise WorkflowError("manifest selection must name existing hash_file/write_json/collect tasks")
            files, inputs, outputs, declared_relations = {}, [], [], []
            for task_id in chosen:
                task, state = tasks[task_id], states[task_id]
                declared = _declared_path(task.params.get("path"))
                baseline = (expected_fingerprint(task.params["expected"])
                            if task.op == "hash_file" and "expected" in task.params else None)
                reference = {"task_id": task_id, "op": task.op, "attempts": state["attempts"],
                             "declared_path": declared}
                if task_id in relations:
                    producer = relations[task_id]
                    declared_relations.append({"task_id": task_id, "producer_task_id": producer,
                        "producer_selected": producer in chosen, "producer_status": states[producer]["status"],
                        "status": "declared_unverified"})
                if state["status"] != "succeeded":
                    entry = {**reference, "task_status": state["status"]}
                    if task.op == "hash_file":
                        inputs.append({**entry, "declared_expected": baseline})
                    else:
                        outputs.append(entry)
                    continue
                # Only selected successes enter Python; errors, events and other results do not.
                row = connection.execute(
                    "SELECT typeof(result_json) AS kind, length(CAST(result_json AS BLOB)) AS size, "
                    "CASE WHEN typeof(result_json)='text' AND length(CAST(result_json AS BLOB))<=? "
                    "THEN result_json END AS result_json FROM tasks WHERE run_id=? AND task_id=?",
                    (storage_budget, run_id, task_id)).fetchone()
                if row["kind"] != "text" or row["size"] > storage_budget:
                    raise JournalError("manifest successful result must be text JSON of at most 16384 UTF-8 bytes")
                try:
                    utf8_size = len(row["result_json"].encode("utf-8"))
                except UnicodeError as exc:
                    raise JournalError("manifest successful result is not valid UTF-8 text") from exc
                if utf8_size > _MAX_RESULT_BYTES:
                    raise JournalError("manifest successful result exceeds 16384 UTF-8 bytes")
                result = _decode_json(row["result_json"], unique_keys=True)
                path, fingerprint = _historical_file(result, input_file=task.op == "hash_file")
                if baseline is not None:
                    if fingerprint != baseline:
                        raise WorkflowError("manifest recorded input differs from its declared expected")
                    reference["declared_expected"] = baseline
                versions = files.setdefault(path, {})
                key = fingerprint["bytes"], fingerprint["sha256"]
                versions.setdefault(key, {"fingerprint": fingerprint, "references": []})["references"].append(reference)
            entries = [{"path": path, "versions": [versions[key] for key in sorted(versions)],
                        "multiple_versions": len(versions) > 1} for path, versions in sorted(files.items())]
            report = {
                "format": "checkpointflow.file-manifest", "format_version": 1,
                "run": {"id": run["id"], "status": run["status"], "cancel_requested": run["cancel_requested"],
                        "digest": run["digest"], "workdir": root_label},
                "scope": {"mode": "recorded_metadata", "path_format": "posix-relative-label",
                          "files_checked": False, "self_contained_backup": False},
                "selection": {"task_ids": list(chosen), "complete_file_tasks": set(chosen) == file_ids},
                "files": entries, "unobserved_inputs": inputs, "unobserved_outputs": outputs,
                "supersessions": declared_relations,
                "summary": {"selected_tasks": len(chosen), "excluded_file_tasks": len(file_ids - set(chosen)),
                    "files": len(entries), "recorded_references": sum(
                        len(v["references"]) for entry in entries for v in entry["versions"]),
                    "multiple_version_paths": sum(entry["multiple_versions"] for entry in entries),
                    "unobserved_inputs": len(inputs), "unobserved_outputs": len(outputs)},
            }
            connection.commit()
            return report
        except BaseException:
            connection.rollback()
            raise
    except sqlite3.Error as exc:
        raise JournalError(f"Cannot build file manifest: {exc}") from exc


def build_manifest(database: Path | str, run_id: str, *, task_ids: tuple[str, ...] | None = None) -> dict:
    """Inventory one committed run's recorded file metadata, never current files.

    Select at most 1000 known file tasks; each selected successful result is
    limited to 16 KiB UTF-8 JSON. This does not bound the pinned definition,
    declarations, task metadata or all SQL work. Historical path labels are
    not host-validated copy destinations. A valid inventory always succeeds;
    multiple historical versions and unobserved files require caller review.
    """
    selected = _selection(task_ids)
    if not isinstance(run_id, str) or not run_id or "\0" in run_id:
        raise WorkflowError("manifest run_id must be a nonempty string")
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        return _capture(journal, run_id, selected)
