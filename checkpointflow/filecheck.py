"""Verify explicitly chosen checkpoint file versions as a copying reference."""

import os
from pathlib import Path, PureWindowsPath

from .integrity import _compare_file
from .manifest import _selection, build_manifest
from .model import WorkflowError
from .operations import _ordinary_windows_component, safe_path
from .snapshot import resolve_mapped_workdir


_STATUSES = ("ok", "missing", "modified", "not_file", "unreadable", "invalid", "retargeted")


def _host_label(label: str) -> None:
    path = Path(label)
    if path.anchor or PureWindowsPath(label).drive or path.as_posix() != label:
        raise WorkflowError("selected historical path is not a relative POSIX label on this host")
    if os.name == "nt" and any(not _ordinary_windows_component(part) for part in path.parts):
        raise WorkflowError("selected historical path has an ambiguous or unsupported Windows component")


def verify_files(database: Path | str, run_id: str, workdir: Path | str, *,
                 task_ids: tuple[str, ...]) -> dict:
    """Observe one explicitly chosen historical fingerprint per relative path.

    The inventory comes from one committed log snapshot, then each selected
    candidate file is observed separately. This is not execution admission,
    complete backup verification or a cross-file atomic snapshot. Declarations
    and supersession relations are not applied as substitute file evidence.
    """
    chosen = _selection(task_ids)
    if chosen is None:
        raise WorkflowError("verify-files requires an explicit nonempty task selection")
    try:
        database = Path(database).resolve()
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve selected-file journal: {exc}") from exc
    inventory = build_manifest(database, run_id, task_ids=chosen)
    if inventory["unobserved_inputs"] or inventory["unobserved_outputs"]:
        raise WorkflowError("verify-files selected tasks must have successful recorded file evidence")
    for entry in inventory["files"]:
        if entry["multiple_versions"]:
            raise WorkflowError("verify-files selection requests different historical versions of the same path")
        _host_label(entry["path"])
    root = resolve_mapped_workdir(workdir)
    if database.is_relative_to(root) or root.is_relative_to(database):
        raise WorkflowError("journal and selected-file work directory must have separate paths")
    files = []
    for recorded in inventory["files"]:
        version = recorded["versions"][0]
        entry = {"path": recorded["path"], "expected": version["fingerprint"],
                 "references": version["references"], "resolved_path": None,
                 "observed": None, "status": "invalid"}
        try:
            target = safe_path(root, entry["path"])
            resolved = target.relative_to(root).as_posix()
        except (OSError, RuntimeError) as exc:
            entry.update(status="unreadable", error=str(exc))
        except ValueError as exc:
            entry["error"] = str(exc)
        else:
            entry["resolved_path"] = resolved
            if resolved != entry["path"]:
                entry["status"] = "retargeted"
            else:
                _compare_file(entry, target)
        files.append(entry)
    summary = {"checked": len(files), **{status: 0 for status in _STATUSES}}
    for entry in files:
        summary[entry["status"]] += 1
    return {
        "format": "checkpointflow.selected-file-check", "format_version": 1,
        "run": inventory["run"], "workdir": str(root), "selection": inventory["selection"],
        "scope": {"mode": "selected_checkpoint_versions", "execution_admission": False,
                  "self_contained_backup": False, "declared_paths_checked": False},
        "supersessions": inventory["supersessions"], "files": files, "summary": summary,
        "ok": summary["checked"] == summary["ok"],
    }
