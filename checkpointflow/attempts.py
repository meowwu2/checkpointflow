"""Report recorded task attempts without inferring uncommitted execution state."""

from datetime import datetime, timezone
from pathlib import Path

from .journal import Journal, JournalError
from .model import WorkflowError


def _attempt_number(payload: object, label: str) -> int:
    if not isinstance(payload, dict):
        raise JournalError(f"{label} must contain an attempt number")
    value = payload.get("attempt")
    if type(value) is not int or value < 1:
        raise JournalError(f"{label} attempt must be a positive integer")
    return value


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        raise JournalError("Attempt timestamps must be text")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            return None
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def report_attempts(
    database: Path | str, run_id: str, task_id: str, *, limit: int = 100,
    after: int = 0, through: int | None = None,
) -> dict:
    """Return one task's attempts as recorded within a fixed event prefix.

    Carry ``page.next_after`` and the same ``page.through`` into subsequent
    requests. Durations are differences between saved wall-clock timestamps,
    not operation CPU time. An unfinished record does not prove worker liveness.
    """
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        captured = journal.read_attempt_page(
            run_id, task_id, limit=limit, after=after, through=through,
        )
    attempts = []
    previous = 0
    outcomes = {
        "task_succeeded": "succeeded", "task_failed": "failed",
        "task_interrupted": "interrupted",
    }
    for pair in captured["attempts"]:
        start, end = pair["start"], pair["end"]
        number = _attempt_number(start["payload"], "Task start")
        if number <= previous:
            raise JournalError("Recorded attempt numbers must increase within the page")
        previous = number
        started = _parse_time(start["created_at"])
        elapsed = None
        issue = "invalid_timestamp" if started is None else None
        error = None
        status = "recorded_running"
        if end is not None:
            if end["kind"] not in outcomes:
                raise JournalError("Unsupported task attempt completion event")
            status = outcomes[end["kind"]]
            if status == "interrupted":
                if _attempt_number(end["payload"], "Task interruption") != number:
                    raise JournalError("Task interruption attempt does not match its start")
            elif status == "failed":
                payload = end["payload"]
                if not isinstance(payload, dict) or not isinstance(payload.get("error"), str):
                    raise JournalError("Task failure must contain a text error")
                error = payload["error"]
            finished = _parse_time(end["created_at"])
            if started is None or finished is None:
                issue = "invalid_timestamp"
            else:
                elapsed = (finished - started).total_seconds()
                if elapsed < 0:
                    elapsed, issue = None, "clock_reversed"
        attempts.append({
            "attempt": number, "status": status,
            "start_seq": start["seq"], "end_seq": None if end is None else end["seq"],
            "started_at": start["created_at"],
            "finished_at": None if end is None else end["created_at"],
            "elapsed_seconds": elapsed, "time_issue": issue, "error": error,
        })
    return {
        "run_id": captured["run_id"], "task_id": captured["task_id"],
        "attempts": attempts, "page": captured["page"],
    }
