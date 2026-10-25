"""Publish a standalone SQLite journal backup without overwriting any path."""

from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from .journal import Journal, JournalError
from .model import WorkflowError
from .snapshot import load_run_definition


def _absolute(path: Path | str) -> Path:
    return Path(os.path.abspath(path))


def _resolve(path: Path, *, strict: bool = False) -> Path:
    try:
        return path.resolve(strict=strict)
    except RuntimeError as exc:
        raise WorkflowError(f"cannot resolve backup path: {exc}") from exc


def _protect_journal_paths(destination: Path, source: Path) -> None:
    reserved = {source, *(source.with_name(source.name + suffix)
                          for suffix in ("-wal", "-shm", "-journal"))}
    is_lock = (destination.parent == source.parent
               and destination.name.startswith(source.name + ".")
               and destination.name.endswith(".lock"))
    if destination in reserved or is_lock:
        raise WorkflowError("backup destination conflicts with the source journal or its auxiliary files")


def _destination(source: Path, value: Path | str) -> tuple[Path, Path]:
    raw = Path(value).absolute()
    lexical = _absolute(raw)
    _protect_journal_paths(lexical, source)
    # Check the directory entry before resolve: a dangling symlink is occupied too.
    if os.path.lexists(raw):
        raise WorkflowError(f"backup destination already exists: {raw}")
    parent = _resolve(raw.parent, strict=True)
    if not parent.is_dir():
        raise WorkflowError("backup destination parent must be an existing directory")
    resolved = parent / raw.name
    _protect_journal_paths(resolved, source)
    if os.path.lexists(resolved):
        raise WorkflowError(f"backup destination already exists: {resolved}")
    return lexical, resolved


def _protect_workdirs(raw_destination: Path, destination: Path, runs: list[dict]) -> None:
    for run in runs:
        _, resolved_root = load_run_definition(run)
        # Preserve both the saved absolute directory and its current symlink alias.
        saved_root = _absolute(json.loads(run["workflow_json"])["workdir"])
        if any(candidate.is_relative_to(root)
               for candidate in (raw_destination, destination)
               for root in (saved_root, resolved_root)):
            raise WorkflowError(f"backup destination must be outside recorded workdir for run {run['id']!r}")


def _validate_copy(staged: Path, raw_destination: Path, destination: Path) -> None:
    with Journal(staged, read_only=True) as journal:
        journal.validate_schema()
        _protect_workdirs(raw_destination, destination, journal.list_runs())
    connection = sqlite3.connect(staged.as_uri() + "?mode=ro", uri=True, isolation_level=None)
    try:
        if connection.execute("PRAGMA journal_mode").fetchone()[0] != "delete":
            raise JournalError("backup is not a standalone rollback-mode database")
        rows = connection.execute("PRAGMA quick_check").fetchall()
        if rows != [("ok",)]:
            raise JournalError(f"backup SQLite consistency check failed: {rows!r}")
        if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise JournalError("backup contains inconsistent foreign key references")
    finally:
        connection.close()


def _publish(staged: Path, destination: Path) -> None:
    # Windows rename refuses an occupied destination. POSIX rename would overwrite.
    if os.name == "nt":
        os.rename(staged, destination)
    else:
        os.link(staged, destination)


def backup_journal(source: Path | str, destination: Path | str) -> dict:
    """Back up the whole journal; output artifacts and workdirs remain separate."""
    source = _resolve(Path(source))
    if not source.is_file():
        raise WorkflowError(f"journal does not exist: {source}")
    raw_destination, destination = _destination(source, destination)
    staged = None
    published = False
    cleanup_errors = []
    failure = None
    try:
        with Journal(source, read_only=True) as journal:
            journal.validate_schema()
            _protect_workdirs(raw_destination, destination, journal.list_runs())
            descriptor, name = tempfile.mkstemp(prefix=".checkpoint-backup-", suffix=".sqlite",
                                                dir=destination.parent)
            staged = Path(name)
            os.close(descriptor)
            journal.backup_to(staged)
        _validate_copy(staged, raw_destination, destination)
        digest = sha256()
        size = 0
        with staged.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                digest.update(chunk)
                size += len(chunk)
        with staged.open("r+b") as stream:
            stream.flush()
            os.fsync(stream.fileno())
        result = {"source": str(source), "destination": str(destination),
                  "bytes": size, "sha256": digest.hexdigest()}
        _publish(staged, destination)
        published = True
    except Exception as exc:
        failure = exc
    finally:
        if staged is not None:
            for path in (staged, *(staged.with_name(staged.name + suffix)
                                   for suffix in ("-wal", "-shm", "-journal"))):
                try:
                    path.unlink()
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    cleanup_errors.append(f"could not remove staging file {path.name!r}: {exc}")
    if failure is not None:
        if cleanup_errors:
            raise JournalError(f"backup failed: {failure}; " + "; ".join(cleanup_errors)) from failure
        if isinstance(failure, sqlite3.Error):
            raise JournalError(f"cannot validate backup: {failure}") from failure
        raise failure
    if published and cleanup_errors:
        result["warnings"] = cleanup_errors
    return result
