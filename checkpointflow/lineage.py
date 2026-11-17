"""Audit stored fork ancestry and distinguish inherited budgets from local starts."""

from pathlib import Path

from .journal import Journal, JournalError
from .model import WorkflowError


_TASK_STATUSES = ("pending", "running", "succeeded", "failed")
_RUN_STATUSES = ("running", "succeeded", "failed", "cancelled")


def _validate_node(node: dict) -> None:
    run, tasks, starts = node["run"], node["tasks"], node["starts"]
    if run["status"] not in _RUN_STATUSES:
        raise JournalError("Invalid stored run status in lineage")
    if not isinstance(run["digest"], str) or not run["digest"]:
        raise JournalError("Invalid stored definition digest in lineage")
    if type(run["cancel_requested"]) is not bool:
        raise JournalError("Invalid stored cancellation flag in lineage")
    for task_id, state in tasks.items():
        if not isinstance(task_id, str) or not task_id:
            raise JournalError("Invalid stored task identity in lineage")
        if state["status"] not in _TASK_STATUSES:
            raise JournalError(f"Invalid stored status for lineage task {task_id!r}")
        if type(state["attempts"]) is not int or state["attempts"] < 0:
            raise JournalError(f"Invalid stored attempt count for lineage task {task_id!r}")
    if any(task_id not in tasks or type(count) is not int or count < 1
           for task_id, count in starts.items()):
        raise JournalError("Local task starts do not match lineage checkpoints")
    if run["status"] == "succeeded" and (
        run["cancel_requested"] or any(state["status"] != "succeeded" for state in tasks.values())
    ):
        raise JournalError("Succeeded lineage run has unfinished tasks or cancellation")
    if run["status"] == "cancelled" and (
        run["cancel_requested"] or any(state["status"] == "running" for state in tasks.values())
    ):
        raise JournalError("Cancelled lineage run has unsettled tasks or cancellation")
    if node["fork"] is not None:
        payload = node["fork"]["payload"]
        if set(payload["inherited_attempts"]) != set(tasks):
            raise JournalError("Fork inherited task identities do not match lineage checkpoints")


def _validate_link(child: dict, source: dict) -> None:
    """Check only links whose two endpoints are in the captured ancestry."""
    payload = child["fork"]["payload"]
    if payload["source_run_id"] != source["run"]["id"]:
        raise JournalError("Fork source identity does not match lineage")
    if source["run"]["status"] != "cancelled" or source["run"]["cancel_requested"]:
        raise JournalError("Fork source in lineage is not confirmed cancelled")
    if child["run"]["digest"] != source["run"]["digest"]:
        raise JournalError("Fork definition digest differs from its source")
    source_attempts = {task_id: state["attempts"]
                       for task_id, state in source["tasks"].items()}
    if payload["inherited_attempts"] != source_attempts:
        raise JournalError("Fork inherited budget differs from its source checkpoints")
    source_successes = {task_id for task_id, state in source["tasks"].items()
                        if state["status"] == "succeeded"}
    if set(payload["reused_tasks"]) != source_successes:
        raise JournalError("Fork reused tasks differ from its source successes")


def lineage_run(
    database: Path | str, run_id: str, *, limit: int = 20, task_id: str | None = None,
    verify_starts: bool = False,
) -> dict:
    """Audit at most ``limit`` runs from the requested identity toward its root.

    A task's saved lifetime counter must equal its recorded inherited counter
    plus the count of local task-start events. The count does not authenticate
    event payloads, task results or files. Explicit verify_starts additionally
    checks each returned task's local start labels after its inherited budget.
    Structural provenance errors raise
    JournalError; counter/reused-checkpoint disagreements are returned as
    inconsistent evidence without inventing missing execution events.

    All returned nodes and their immediate child identities share one read-only
    database snapshot. The node limit does not bound task counts, bytes or SQL
    work: child discovery streams all fork records. A truncated report does not
    validate ancestors beyond its boundary, and later calls use new snapshots.
    No definition, result, artifact, execution lock or writable journal is read.
    """
    if type(verify_starts) is not bool:
        raise WorkflowError("lineage verify_starts must be a boolean")
    if task_id is not None and (not isinstance(task_id, str) or not task_id):
        raise WorkflowError("lineage task id must be a nonempty string")
    database = Path(database)
    if not database.is_file():
        raise WorkflowError(f"journal does not exist: {database}")
    with Journal(database, read_only=True) as journal:
        captured = journal.read_lineage_snapshot(run_id, limit=limit, verify_starts=verify_starts)
    nodes = captured["nodes"]
    for node in nodes:
        _validate_node(node)
        if task_id is not None and task_id not in node["tasks"]:
            raise JournalError(f"Unknown task {task_id!r} in lineage run {node['run']['id']!r}")
    for child, source in zip(nodes, nodes[1:]):
        _validate_link(child, source)

    runs = []
    for node in nodes:
        run, tasks, starts, fork = node["run"], node["tasks"], node["starts"], node["fork"]
        inherited = {} if fork is None else fork["payload"]["inherited_attempts"]
        reused = set() if fork is None else set(fork["payload"]["reused_tasks"])
        inconsistent = 0
        selected_task = None
        for current_id, state in tasks.items():
            local = starts.get(current_id, 0)
            prior = inherited.get(current_id, 0)
            consistent = (state["attempts"] == prior + local
                          and (current_id not in reused or state["status"] == "succeeded")
                          and (state["status"] == "pending" or state["attempts"] > 0))
            inconsistent += not consistent
            if current_id == task_id:
                selected_task = {
                    "task_id": current_id, "status": state["status"],
                    "attempts": state["attempts"], "inherited_attempts": prior,
                    "local_starts": local, "reused": current_id in reused,
                    "consistent": consistent,
                }
                if verify_starts:
                    audit = node["start_audit"].get(current_id, {"checked": 0, "invalid": 0, "first_issue": None})
                    selected_task["start_audit"] = audit
                    selected_task["consistent"] = consistent and audit["invalid"] == 0
        runs.append({
            "run_id": run["id"], "status": run["status"], "digest": run["digest"],
            "source_run_id": None if fork is None else fork["payload"]["source_run_id"],
            "child_run_id": node["child_run_id"],
            "fork_seq": None if fork is None else fork["seq"], "task_count": len(tasks),
            "budget": {"attempts": sum(state["attempts"] for state in tasks.values()),
                       "inherited_attempts": sum(inherited.values()),
                       "local_starts": sum(starts.values()),
                       "inconsistent_tasks": inconsistent},
            "task": selected_task, "consistent": inconsistent == 0,
        })
        if fork is not None and fork["payload"]["format_version"] == 2:
            runs[-1]["mapping"] = fork["payload"]["mapping"]
        if verify_starts:
            audits = node["start_audit"].values()
            first = min((audit["first_issue"] for audit in audits if audit["first_issue"] is not None),
                        key=lambda issue: issue["seq"], default=None)
            runs[-1]["start_audit"] = {
                "checked": sum(audit["checked"] for audit in audits),
                "invalid": sum(audit["invalid"] for audit in audits),
                "inconsistent_tasks": sum(audit["invalid"] > 0 for audit in audits),
                "first_issue": first,
            }
            runs[-1]["consistent"] = inconsistent == 0 and first is None
    report = {
        "run_id": captured["run_id"], "ok": all(run["consistent"] for run in runs),
        "runs": runs,
        "ancestry": {"limit": captured["limit"], "complete": captured["complete"],
                     "next_source_run_id": captured["next_source_run_id"]},
    }
    if verify_starts:
        report["verify_starts"] = True
    return report
