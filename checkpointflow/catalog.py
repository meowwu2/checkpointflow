"""Discover stored run identities without loading execution data."""

from pathlib import Path

from .journal import Journal
from .model import WorkflowError


def list_runs(
    database: Path | str, *, limit: int = 100, after: str | None = None,
    status: str | None = None,
) -> dict:
    """Read one page of run metadata in binary identity order.

    Each call owns an independent read-only snapshot. Status changes and new
    identities can change later pages; this is not a fixed inventory or a
    chronological view. The row limit does not bound bytes or all SQL scans.
    Running is a stored status, not worker liveness; pending cancellation keeps
    the stored status filter and is reported separately as cancel_requested.
    """
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        return journal.read_run_page(limit=limit, after=after, status=status)
