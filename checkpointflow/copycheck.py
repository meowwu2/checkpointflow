"""Read-only reconciliation against a saved copy report, never ownership proof."""

import json
import os
from pathlib import Path, PurePosixPath, PureWindowsPath
import stat
import unicodedata

from .copying import _root_guard
from .filecheck import _host_label
from .fingerprints import _file_identity, expected_fingerprint
from .integrity import _compare_file
from .model import WorkflowError, _reject_constant, _unique_object
from .operations import safe_path
from .snapshot import resolve_mapped_workdir


_MAX_REPORT_BYTES = 8 * 1024 * 1024
_MAX_FILES = 1000
_MAX_LABEL_BYTES = 4096
_PHASES = {"not_started", "prepare", "staging", "verify_staging", "publishing", "verify_published", "published"}


def load_copy_report(path: Path | str) -> dict:
    """Load at most 8 MiB of stable regular UTF-8 JSON (optional BOM)."""
    path = Path(path)
    before = path.stat()
    if not stat.S_ISREG(before.st_mode) or before.st_size > _MAX_REPORT_BYTES:
        raise WorkflowError("copy report must be a regular file of at most 8 MiB")
    with path.open("rb") as stream:
        opened = os.fstat(stream.fileno())
        if _file_identity(opened) != _file_identity(before) or not stat.S_ISREG(opened.st_mode):
            raise WorkflowError("copy report changed while opening it")
        raw = stream.read(_MAX_REPORT_BYTES + 1)
        if len(raw) > _MAX_REPORT_BYTES or _file_identity(os.fstat(stream.fileno())) != _file_identity(opened):
            raise WorkflowError("copy report changed or exceeds 8 MiB")
    if _file_identity(path.stat()) != _file_identity(opened):
        raise WorkflowError("copy report changed after reading it")
    return json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique_object, parse_constant=_reject_constant)


def _text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value or "\0" in value:
        raise WorkflowError(f"{label} must be a nonempty path label")
    try:
        if len(value.encode("utf-8")) > _MAX_LABEL_BYTES:
            raise WorkflowError(f"{label} exceeds 4096 UTF-8 bytes")
    except UnicodeError as exc:
        raise WorkflowError(f"{label} must be valid UTF-8") from exc
    return value


def _label(value: object) -> str:
    value = _text(value, "copy file path")
    path = PurePosixPath(value)
    if path.is_absolute() or path.as_posix() != value or value == "." or ".." in path.parts:
        raise WorkflowError("copy file path must be a normalized relative POSIX label")
    _host_label(value)
    return value


def _record(document: object) -> tuple[dict, list[dict]]:
    if isinstance(document, dict) and "copy" in document:
        if (set(document) != {"error", "type", "copy"} or not isinstance(document["error"], str)
                or document["type"] not in ("FileCopyError", "FileCopyInterrupted")):
            raise WorkflowError("invalid copy error envelope")
        document = document["copy"]
    if (not isinstance(document, dict) or document.get("format") != "checkpointflow.selected-file-copy"
            or type(document.get("format_version")) is not int or document["format_version"] != 1):
        raise WorkflowError("check-copy requires a selected-file-copy version 1 report")
    output = _text(document.get("output"), "reported output")
    old_root = PureWindowsPath(output) if PureWindowsPath(output).is_absolute() else PurePosixPath(output)
    if not old_root.is_absolute() or ".." in old_root.parts:
        raise WorkflowError("reported output must be an absolute label without parent traversal")
    files = document.get("files")
    if not isinstance(files, list) or not 1 <= len(files) <= _MAX_FILES:
        raise WorkflowError("copy report must contain 1-1000 selected files")
    for field in ("ok", "data_complete"):
        if type(document.get(field)) is not bool:
            raise WorkflowError(f"copy report {field} must be boolean")
    if document.get("output_created") is not None and type(document.get("output_created")) is not bool:
        raise WorkflowError("copy report output_created must be boolean or null")
    if "output_created" not in document or document.get("phase") not in ("source_check", "reserve_output", "copying", "complete"):
        raise WorkflowError("invalid copy report control state")
    entries, labels = [], []
    for value in files:
        if not isinstance(value, dict):
            raise WorkflowError("copy report file entry must be an object")
        label = _label(value.get("path"))
        fingerprint = expected_fingerprint(value.get("expected"))
        if ("published" not in value or value["published"] is not None and type(value["published"]) is not bool
                or type(value.get("verified")) is not bool or not isinstance(value.get("phase"), str)
                or value["phase"] not in _PHASES
                or value["verified"] and (value["published"] is not True or value["phase"] != "published")):
            raise WorkflowError("invalid copy report file progress")
        phase, published, verified = value["phase"], value["published"], value["verified"]
        coherent = ((published is True and verified) if phase == "published" else
                    (published is True and not verified) if phase == "verify_published" else
                    ((published is None or published is False) and not verified) if phase == "publishing" else
                    (published is False and not verified))
        if not coherent:
            raise WorkflowError("copy report file phase conflicts with publication progress")
        if "staging_path" not in value:
            raise WorkflowError("copy report file must declare staging_path or null")
        stage = value["staging_path"]
        if stage is not None:
            stage = _text(stage, "reported staging path")
            lexical = type(old_root)(stage)
            if not lexical.is_absolute() or ".." in lexical.parts:
                raise WorkflowError("reported staging path must be absolute without traversal")
            try:
                relative = lexical.relative_to(old_root).as_posix()
            except ValueError as exc:
                raise WorkflowError("reported staging path is outside reported output") from exc
            stage = _label(relative)
            part = PurePosixPath(stage)
            if (part.parent != PurePosixPath(label).parent or not part.name.startswith(".checkpoint-copy-")
                    or not part.name.endswith(".tmp") or len(part.name) <= len(".checkpoint-copy-.tmp")):
                raise WorkflowError("reported stage must be a copy temporary beside its target")
            labels.append(stage)
        labels.append(label)
        entries.append({"path": label, "expected": fingerprint, "reported": {
            "published": value["published"], "verified": value["verified"], "phase": value["phase"], "staging_path": stage}})
    if sum(len(label.encode("utf-8")) for label in labels) > 2 * 1024 * 1024:
        raise WorkflowError("copy report selected labels exceed 2 MiB")
    keys = sorted(tuple(unicodedata.normalize("NFC", part.casefold()) for part in PurePosixPath(p).parts) for p in labels)
    if any(right[:len(left)] == left for left, right in zip(keys, keys[1:])):
        raise WorkflowError("copy report has duplicate, aliased or overlapping paths")
    if document["data_complete"] != all(e["reported"]["published"] is True and e["reported"]["verified"] for e in entries):
        raise WorkflowError("copy report data_complete conflicts with file progress")
    if document["ok"] and (document["phase"] != "complete" or not document["data_complete"]):
        raise WorkflowError("successful copy report must have complete file progress")
    recorded = {"output": output, "output_created": document["output_created"], "phase": document["phase"],
                "ok": document["ok"], "data_complete": document["data_complete"]}
    return recorded, entries


def _link(metadata) -> bool:
    # Windows junctions/reparse points may be directories without S_ISLNK.
    return stat.S_ISLNK(metadata.st_mode) or bool(getattr(metadata, "st_file_attributes", 0) & 0x400)


def _unlinked_path(root: Path, label: str) -> Path | None:
    path = root
    for part in PurePosixPath(label).parts:
        path = path / part
        if _link(path.lstat()):
            return None
    resolved = safe_path(root, label)
    if resolved.relative_to(root).as_posix() != label:
        raise WorkflowError("copy path resolves to a different relative label")
    return resolved


def _inspect(root: Path, label: str, expected: dict, identity: tuple) -> dict:
    entry = {"path": label, "expected": dict(expected), "observed": None, "status": "invalid"}
    try:
        _root_guard(root, identity)
        target = _unlinked_path(root, label)
        if target is None:
            entry["status"] = "link"
        else:
            _compare_file(entry, target)
        _root_guard(root, identity)
    except FileNotFoundError:
        entry["status"] = "missing"
    except (WorkflowError, ValueError) as exc:
        entry.update(status="invalid", error=str(exc))
    except (OSError, RuntimeError) as exc:
        entry.update(status="unreadable", error=str(exc))
    return entry


def _inventory(root: Path, known: set[str], limit: int, identity: tuple) -> dict:
    result = {"limit": limit, "scanned_entries": 0, "complete": True, "unlisted": [], "errors": []}
    pending = [root]
    while pending:
        directory = pending.pop()
        label = directory.relative_to(root).as_posix()
        try:
            _root_guard(root, identity)
            if directory != root and _unlinked_path(root, label) is None:
                raise WorkflowError("inventory directory became a link")
            with os.scandir(directory) as stream:
                for entry in stream:
                    if result["scanned_entries"] == limit:
                        result["complete"] = False
                        return result
                    result["scanned_entries"] += 1
                    relative = (directory / entry.name).relative_to(root).as_posix()
                    metadata = entry.stat(follow_symlinks=False)
                    kind = ("link" if _link(metadata) else "directory" if stat.S_ISDIR(metadata.st_mode)
                            else "file" if stat.S_ISREG(metadata.st_mode) else "other")
                    if relative not in known:
                        result["unlisted"].append({"path": relative, "kind": kind})
                    if kind == "directory":
                        pending.append(directory / entry.name)
        except (OSError, RuntimeError, ValueError) as exc:
            result["complete"] = False
            result["errors"].append({"path": label, "error": str(exc)})
    return result


def check_copy(report: dict, workdir: Path | str, *, max_entries: int = 1000) -> dict:
    """Compare declared target/stage bytes; enumerate metadata without following links.

    The report is a reference, not authenticated log evidence or ownership.
    Nothing is written, resumed or removed. Callers stop all writers first;
    individual observations and enumeration are not an atomic tree snapshot.
    """
    if type(max_entries) is not int or not 1 <= max_entries <= 10000:
        raise WorkflowError("check-copy max_entries must be an integer from 1 to 10000")
    recorded, files = _record(report)  # Validate every referenced label before root IO.
    root = resolve_mapped_workdir(workdir)
    metadata = root.lstat()
    identity = metadata.st_dev, metadata.st_ino
    _root_guard(root, identity)
    known = set()
    for entry in files:
        entry["target"] = _inspect(root, entry["path"], entry["expected"], identity)
        stage = entry["reported"]["staging_path"]
        entry["staging"] = None if stage is None else _inspect(root, stage, entry["expected"], identity)
        for label in (entry["path"], stage):
            if label is not None:
                path = PurePosixPath(label)
                known.add(label)
                known.update(p.as_posix() for p in path.parents if p != PurePosixPath("."))
    inventory = _inventory(root, known, max_entries, identity)
    root_error = None
    try:
        _root_guard(root, identity)
    except (OSError, RuntimeError, ValueError) as exc:
        root_error = str(exc)
    targets_match = all(f["target"]["status"] == "ok" for f in files)
    stages_accounted = all(f["staging"] is None or f["staging"]["status"] in ("ok", "missing") for f in files)
    summary = {"selected_files": len(files), "matching_targets": sum(f["target"]["status"] == "ok" for f in files),
               "reported_stages": sum(f["staging"] is not None for f in files),
               "publication_uncertain": sum(f["reported"]["published"] is None for f in files),
               "unlisted_entries": len(inventory["unlisted"])}
    return {"format": "checkpointflow.copy-check", "format_version": 1, "workdir": str(root), "reported": recorded,
            "scope": {"mode": "saved_report_reference", "ownership_authenticated": False, "execution_admission": False,
                      "resumable": False, "atomic_snapshot": False, "unlisted_content_read": False},
            "files": files, "inventory": inventory, "summary": summary, "root_error": root_error,
            "selected_bytes_match": targets_match,
            "ok": targets_match and stages_accounted and inventory["complete"] and root_error is None}
