"""Copy selected checkpoint versions into a new tree without overwriting paths."""

from hashlib import sha256
import os
from pathlib import Path
import stat
import tempfile
import unicodedata

from .backup import _protect_journal_paths, _publish
from .filecheck import _host_label, verify_files
from .fingerprints import _file_identity, observe_file
from .model import WorkflowError
from .operations import safe_path


class FileCopyError(WorkflowError):
    """A source check or copy failed; report describes retained output progress."""
    def __init__(self, message: str, report: dict):
        self.report = report
        super().__init__(message)


class FileCopyInterrupted(KeyboardInterrupt):
    """Control interruption after reservation may have left a partial new tree."""
    def __init__(self, report: dict):
        self.report = report
        super().__init__("selected file copy interrupted")


def _destination(database: Path, output: Path | str) -> Path:
    if (not isinstance(output, (str, Path))
            or isinstance(output, str) and (not output or "\0" in output)):
        raise WorkflowError("copy output must name a new directory")
    raw = Path(output).absolute()
    _host_label(raw.name)
    if os.path.lexists(raw):
        raise WorkflowError("copy output already exists")
    try:
        parent = raw.parent.resolve(strict=True)
        if not parent.is_dir():
            raise WorkflowError("copy output parent must be an existing directory")
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve copy output parent: {exc}") from exc
    destination = parent / raw.name
    for path in (raw, destination):
        _protect_journal_paths(path, database)
        name = unicodedata.normalize("NFC", path.name.casefold())
        base = unicodedata.normalize("NFC", database.name.casefold())
        if path.parent == database.parent and (name in {base, base + "-wal", base + "-shm", base + "-journal"}
                or name.startswith(base + ".") and name.endswith(".lock")):
            raise WorkflowError("copy output conflicts with a reserved journal path")
    if os.path.lexists(destination):
        raise WorkflowError("copy output already exists")
    return destination


def _root_guard(root: Path, identity: tuple[int, int]) -> None:
    current = root.lstat()
    if (not stat.S_ISDIR(current.st_mode) or not all(identity)
            or (current.st_dev, current.st_ino) != identity or root.resolve(strict=True) != root):
        raise WorkflowError("copy output directory changed or has no usable identity")


def _relative(root: Path, label: str) -> Path:
    path = safe_path(root, label)
    if path.relative_to(root).as_posix() != label:
        raise WorkflowError("selected copy path was retargeted")
    return path


def _copy_stream(source: Path, destination, expected: dict) -> None:
    before_path = source.stat()
    if not stat.S_ISREG(before_path.st_mode) or before_path.st_size != expected["bytes"]:
        raise WorkflowError("copy source is not a regular file of the recorded size")
    digest = sha256()
    with source.open("rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or _file_identity(before) != _file_identity(before_path):
            raise WorkflowError("copy source changed while opening it")
        remaining = before.st_size
        while remaining:
            chunk = stream.read(min(1024 * 1024, remaining))
            if not chunk:
                raise WorkflowError("copy source changed during reading")
            if destination.write(chunk) != len(chunk):
                raise OSError("short write while staging selected file")
            digest.update(chunk)
            remaining -= len(chunk)
        if stream.read(1) or _file_identity(os.fstat(stream.fileno())) != _file_identity(before):
            raise WorkflowError("copy source changed during reading")
    if _file_identity(source.stat()) != _file_identity(before):
        raise WorkflowError("copy source changed after reading")
    if digest.hexdigest() != expected["sha256"]:
        raise WorkflowError("copied source bytes differ from the selected checkpoint version")
    destination.flush()
    os.fsync(destination.fileno())


def _cleanup_published_stage(root: Path, stage: Path, identity: tuple) -> str | None:
    # Never remove a directory or a substituted file. An uncertain stage stays visible.
    try:
        current = stage.lstat()
    except FileNotFoundError:
        return None  # Windows rename consumed it.
    except OSError as exc:
        return f"cannot inspect owned staging file: {exc}"
    try:
        if (not stat.S_ISREG(current.st_mode) or not all(identity[:2])
                or _file_identity(current) != identity or stage.resolve(strict=True) != stage
                or not stage.is_relative_to(root) or root.resolve(strict=True) != root):
            return "staging file identity changed; retained it"
        stage.unlink()
    except OSError as exc:
        return f"could not remove owned staging file: {exc}"
    except RuntimeError as exc:
        return f"cannot resolve owned staging file: {exc}"
    return None


def _progress(report: dict) -> None:
    files = report["files"]
    report["summary"] = {"selected_files": len(files),
        "published": sum(f["published"] is True for f in files),
        "publication_uncertain": sum(f["published"] is None for f in files),
        "not_published": sum(f["published"] is False for f in files),
        "verified": sum(f["verified"] for f in files)}
    report["data_complete"] = bool(files) and all(f["published"] is True and f["verified"] for f in files)


def copy_files(database: Path | str, run_id: str, workdir: Path | str, output: Path | str, *,
               task_ids: tuple[str, ...]) -> dict:
    """Copy only explicit successful versions; keep a partial tree on failure.

    Each file is streamed, hashed, fsynced, independently checked in staging,
    and published without replacement. This is not an atomic directory copy,
    execution admission, an importable backup or an ACL/mtime-preserving copy.
    The caller prevents other programs changing source/output directories.
    """
    try:
        database = Path(database).resolve()
    except (OSError, RuntimeError) as exc:
        raise WorkflowError(f"cannot resolve copy journal: {exc}") from exc
    destination = _destination(database, output)
    checked = verify_files(database, run_id, workdir, task_ids=task_ids)
    source_root = Path(checked["workdir"])
    if (destination.is_relative_to(source_root) or source_root.is_relative_to(destination)
            or database.is_relative_to(destination) or destination.is_relative_to(database)):
        raise WorkflowError("copy source, output and journal must have separate paths")
    keys = sorted(tuple(unicodedata.normalize("NFC", part.casefold())
                        for part in Path(f["path"]).parts) for f in checked["files"])
    if any(right[:len(left)] == left for left, right in zip(keys, keys[1:])):
        raise WorkflowError("copy selection has colliding destination path labels")
    report = {"format": "checkpointflow.selected-file-copy", "format_version": 1,
        "run": checked["run"], "selection": checked["selection"], "source_root": str(source_root),
        "output": str(destination), "output_created": False, "phase": "source_check", "ok": False,
        "scope": {"atomic_batch": False, "execution_admission": False, "self_contained_backup": False},
        "source_check": checked, "warnings": [],
        "files": [{"path": f["path"], "expected": f["expected"], "references": f["references"],
                   "phase": "not_started", "staging_path": None, "published": False, "verified": False} for f in checked["files"]]}
    _progress(report)
    if not checked["ok"]:
        raise FileCopyError("copy source verification rejected selected files", report)
    report["phase"] = "reserve_output"
    try:
        destination.mkdir()
    except FileExistsError as exc:
        raise WorkflowError("copy output was occupied before reservation") from exc
    except KeyboardInterrupt as exc:
        report["output_created"] = None
        raise FileCopyInterrupted(report) from exc
    except OSError as exc:
        report["output_created"] = None
        raise FileCopyError(f"cannot reserve copy output: {exc}", report) from exc
    report["output_created"] = True
    try:
        root_stat = destination.lstat()
        root_identity = root_stat.st_dev, root_stat.st_ino
        for entry in report["files"]:
            report["phase"] = "copying"
            entry["phase"] = "prepare"
            _root_guard(destination, root_identity)
            target = _relative(destination, entry["path"])
            target.parent.mkdir(parents=True, exist_ok=True)
            _root_guard(destination, root_identity)
            target = _relative(destination, entry["path"])
            source = _relative(source_root, entry["path"])
            entry["phase"] = "staging"
            descriptor, name = tempfile.mkstemp(prefix=".checkpoint-copy-", suffix=".tmp", dir=target.parent)
            stage = Path(name)
            entry["staging_path"] = str(stage)
            try:
                stream = os.fdopen(descriptor, "wb")
            except BaseException:
                try:
                    os.close(descriptor)
                except OSError:
                    pass  # The wrapper may already have consumed/closed it; preserve the original control error.
                raise
            with stream:
                created = os.fstat(stream.fileno())
                if not stat.S_ISREG(created.st_mode) or not created.st_dev or not created.st_ino:
                    raise WorkflowError("staging file has no usable identity")
                _copy_stream(source, stream, entry["expected"])
            entry["phase"] = "verify_staging"
            metadata = stage.lstat()
            stage_identity = _file_identity(metadata)
            if (not stat.S_ISREG(metadata.st_mode)
                    or (metadata.st_dev, metadata.st_ino) != (created.st_dev, created.st_ino)
                    or observe_file(stage) != entry["expected"]
                    or _file_identity(stage.lstat()) != stage_identity):
                raise WorkflowError("staged copy differs from the selected checkpoint version or identity")
            _root_guard(destination, root_identity)
            target = _relative(destination, entry["path"])
            if _file_identity(stage.lstat()) != stage_identity or stage.resolve(strict=True) != stage:
                raise WorkflowError("staging file changed before publication")
            entry.update(phase="publishing", published=None)
            try:
                _publish(stage, target)
            except FileExistsError:
                entry["published"] = False
                raise
            entry.update(phase="verify_published", published=True)
            _root_guard(destination, root_identity)
            target = _relative(destination, entry["path"])
            if (_file_identity(target.lstat()) != stage_identity or observe_file(target) != entry["expected"]
                    or _file_identity(target.lstat()) != stage_identity):
                raise WorkflowError("published copy changed before final verification")
            entry.update(phase="published", verified=True)
            warning = _cleanup_published_stage(destination, stage, stage_identity)
            if warning:
                report["warnings"].append({"path": entry["path"], "message": warning,
                                           "staging_path": str(stage)})
            else:
                entry["staging_path"] = None
        report.update(phase="complete", ok=True)
        _progress(report)
        return report
    except KeyboardInterrupt as exc:
        _progress(report)
        raise FileCopyInterrupted(report) from exc
    except Exception as exc:
        _progress(report)
        raise FileCopyError(f"selected file copy failed: {exc}", report) from exc
