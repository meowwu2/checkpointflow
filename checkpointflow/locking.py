"""Process-scoped locks released by the operating system after a crash."""

from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
import os


class RunLockedError(RuntimeError):
    """Another process is already executing this run."""


@contextmanager
def run_lock(database: Path, run_id: str):
    database = database.resolve()
    database.parent.mkdir(parents=True, exist_ok=True)
    key = sha256(run_id.encode("utf-8")).hexdigest()[:24]
    path = database.with_name(f"{database.name}.{key}.lock")
    # Keep lock files: unlinking after unlock can create two separately locked inodes.
    with path.open("a+b") as handle:
        if path.stat().st_size == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        acquired = False
        try:
            try:
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except OSError as exc:
                raise RunLockedError(f"run {run_id!r} is already locked") from exc
            yield
        finally:
            if acquired:
                handle.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
