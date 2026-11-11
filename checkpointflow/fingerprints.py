"""Declared fingerprints and bounded observations of regular files."""

from hashlib import sha256
from pathlib import Path
import os
import re
import stat

from .model import WorkflowError


def expected_fingerprint(value: object) -> dict:
    """Validate an explicit byte-count/SHA256 contract without observing files."""
    if not isinstance(value, dict) or set(value) != {"bytes", "sha256"}:
        raise WorkflowError("hash_file expected must contain exactly bytes and sha256")
    size, digest = value["bytes"], value["sha256"]
    if type(size) is not int or size < 0:
        raise WorkflowError("hash_file expected.bytes must be a nonnegative integer")
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise WorkflowError("hash_file expected.sha256 must contain 64 lowercase hex digits")
    return {"bytes": size, "sha256": digest}


def _file_identity(metadata: os.stat_result) -> tuple:
    return metadata.st_dev, metadata.st_ino, metadata.st_size, metadata.st_mtime_ns


def observe_file(target: Path) -> dict | None:
    """Hash a regular file using bounded reads, rejecting observable concurrent edits.

    A None result identifies a nonregular target without opening it (notably FIFO).
    This remains a point-in-time diagnostic, not a filesystem transaction.
    """
    before_path = target.stat()
    if not stat.S_ISREG(before_path.st_mode):
        return None
    with target.open("rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or _file_identity(before) != _file_identity(before_path):
            raise OSError("artifact changed while opening it; check again")
        remaining = before.st_size
        digest = sha256()
        while remaining:
            chunk = stream.read(min(1024 * 1024, remaining))
            if not chunk:
                raise OSError("artifact changed during verification; check again")
            digest.update(chunk)
            remaining -= len(chunk)
        if stream.read(1) or _file_identity(os.fstat(stream.fileno())) != _file_identity(before):
            raise OSError("artifact changed during verification; check again")
    if _file_identity(target.stat()) != _file_identity(before):
        raise OSError("artifact changed during verification; check again")
    return {"bytes": before.st_size, "sha256": digest.hexdigest()}
