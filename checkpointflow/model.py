"""Validated workflow definitions and their stable content identity."""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
from pathlib import Path
import re
from typing import Any


class WorkflowError(ValueError):
    """A workflow cannot be loaded, validated, or planned."""


@dataclass(frozen=True)
class BackoffPolicy:
    """An explicit exponential factor and maximum retry delay."""

    factor: float
    max_delay_seconds: float


@dataclass(frozen=True)
class RetryPolicy:
    """An opt-in lifetime attempt cap and bounded delay between attempts."""

    max_attempts: int = 1
    delay_seconds: float = 0.0
    backoff: BackoffPolicy | None = None


@dataclass(frozen=True)
class Task:
    id: str
    op: str
    needs: tuple[str, ...] = ()
    params: dict[str, Any] = field(default_factory=dict)
    retry: RetryPolicy | None = None


@dataclass(frozen=True)
class Workflow:
    name: str
    tasks: tuple[Task, ...]
    version: int = 1


_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")


def _check_keys(value: dict[Any, Any], allowed: set[str], location: str) -> None:
    unknown = [key for key in value if key not in allowed]
    if unknown:
        keys = ", ".join(sorted(repr(key) for key in unknown))
        raise WorkflowError(f"{location}: unknown field(s): {keys}")


def _identifier(value: object, location: str) -> str:
    if not isinstance(value, str) or _IDENTIFIER.fullmatch(value) is None:
        raise WorkflowError(
            f"{location}: expected an identifier of 1–64 characters, starting "
            "with a letter and containing only letters, digits, '_' or '-'"
        )
    return value


def _json_value(value: object, location: str, ancestors: set[int]) -> Any:
    """Validate and copy JSON data without allowing NaN or container cycles."""
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise WorkflowError(f"{location}: JSON numbers must be finite")
        return value
    if not isinstance(value, (list, dict)):
        raise WorkflowError(
            f"{location}: expected a JSON value, got {type(value).__name__}"
        )
    identity = id(value)
    if identity in ancestors:
        raise WorkflowError(f"{location}: JSON data cannot contain a container cycle")
    ancestors.add(identity)
    try:
        if isinstance(value, list):
            return [
                _json_value(item, f"{location}[{index}]", ancestors)
                for index, item in enumerate(value)
            ]
        copied = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise WorkflowError(f"{location}: JSON object keys must be strings")
            copied[key] = _json_value(item, f"{location}[{key!r}]", ancestors)
        return copied
    finally:
        ancestors.remove(identity)


def _parse_retry(value: object, location: str) -> RetryPolicy:
    if not isinstance(value, dict):
        raise WorkflowError(f"{location}: expected a retry policy object")
    _check_keys(value, {"max_attempts", "delay_seconds", "backoff"}, location)
    max_attempts = value.get("max_attempts")
    if type(max_attempts) is not int or not 1 <= max_attempts <= 100:
        raise WorkflowError(f"{location}.max_attempts: expected an integer from 1 to 100")
    delay = value.get("delay_seconds", 0.0)
    if (
        type(delay) not in (int, float)
        or not 0 <= delay <= 60
        or not math.isfinite(delay)
    ):
        raise WorkflowError(f"{location}.delay_seconds: expected a finite number from 0 to 60")
    backoff = None
    if "backoff" in value:
        raw_backoff = value["backoff"]
        backoff_location = f"{location}.backoff"
        if not isinstance(raw_backoff, dict):
            raise WorkflowError(f"{backoff_location}: expected a backoff policy object")
        _check_keys(raw_backoff, {"factor", "max_delay_seconds"}, backoff_location)
        factor = raw_backoff.get("factor")
        if type(factor) not in (int, float) or not 2 <= factor <= 10 or not math.isfinite(factor):
            raise WorkflowError(f"{backoff_location}.factor: expected a finite number from 2 to 10")
        maximum = raw_backoff.get("max_delay_seconds")
        if (type(maximum) not in (int, float) or not 0 <= maximum <= 60
                or not math.isfinite(maximum)):
            raise WorkflowError(f"{backoff_location}.max_delay_seconds: expected a finite number from 0 to 60")
        if maximum < delay:
            raise WorkflowError(f"{backoff_location}.max_delay_seconds: must be at least delay_seconds")
        backoff = BackoffPolicy(float(factor), float(maximum) if maximum else 0.0)
    # Zero has one representation, including integer and negative floating zero.
    return RetryPolicy(max_attempts, float(delay) if delay else 0.0, backoff)


def parse_workflow(data: object) -> Workflow:
    """Parse the version 1 JSON schema and validate all task references.

    Task declaration order and the order of dependency lists have no semantic
    significance. Cycle detection is performed by :func:`planner.plan`.
    """
    if not isinstance(data, dict):
        raise WorkflowError("workflow: expected a JSON object")
    _check_keys(data, {"version", "name", "tasks"}, "workflow")
    version = data.get("version", 1)
    if type(version) is not int or version != 1:
        raise WorkflowError("workflow.version: expected integer 1")
    name = data.get("name")
    if not isinstance(name, str) or not name.strip():
        raise WorkflowError("workflow.name: expected a nonempty string")
    raw_tasks = data.get("tasks")
    if not isinstance(raw_tasks, list):
        raise WorkflowError("workflow.tasks: expected an array of task objects")

    tasks: list[Task] = []
    task_ids: set[str] = set()
    for index, raw_task in enumerate(raw_tasks):
        location = f"workflow.tasks[{index}]"
        if not isinstance(raw_task, dict):
            raise WorkflowError(f"{location}: expected a task object")
        _check_keys(raw_task, {"id", "op", "needs", "params", "retry"}, location)
        task_id = _identifier(raw_task.get("id"), f"{location}.id")
        if task_id in task_ids:
            raise WorkflowError(f"{location}.id: duplicate task ID {task_id!r}")
        task_ids.add(task_id)
        op = _identifier(raw_task.get("op"), f"{location} ({task_id!r}).op")

        raw_needs = raw_task.get("needs", [])
        if not isinstance(raw_needs, list):
            raise WorkflowError(f"{location} ({task_id!r}).needs: expected an array")
        needs: list[str] = []
        for dep_index, raw_dependency in enumerate(raw_needs):
            dependency = _identifier(
                raw_dependency, f"{location} ({task_id!r}).needs[{dep_index}]"
            )
            if dependency == task_id:
                raise WorkflowError(f"task {task_id!r}: cannot depend on itself")
            if dependency in needs:
                raise WorkflowError(
                    f"task {task_id!r}: duplicate dependency {dependency!r}"
                )
            needs.append(dependency)

        params = raw_task.get("params", {})
        if not isinstance(params, dict):
            raise WorkflowError(f"task {task_id!r}.params: expected a JSON object")
        try:
            copied_params = _json_value(params, f"task {task_id!r}.params", set())
        except RecursionError as error:
            raise WorkflowError(f"task {task_id!r}.params: JSON data is too deeply nested") from error
        retry = (
            _parse_retry(raw_task["retry"], f"task {task_id!r}.retry")
            if "retry" in raw_task else None
        )
        tasks.append(Task(task_id, op, tuple(needs), copied_params, retry))

    for task in tasks:
        missing = sorted(set(task.needs) - task_ids)
        if missing:
            names = ", ".join(repr(dependency) for dependency in missing)
            raise WorkflowError(f"task {task.id!r}: unknown dependency/dependencies: {names}")
    return Workflow(name=name, tasks=tuple(tasks), version=version)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise WorkflowError(f"JSON object contains duplicate key {key!r}")
        result[key] = value
    return result


def _reject_constant(value: str) -> None:
    raise WorkflowError(f"JSON numbers must be finite; found {value}")


def load_workflow(path: Path | str) -> Workflow:
    """Load a UTF-8 JSON workflow, with file and line information on failure."""
    workflow_path = Path(path)
    try:
        with workflow_path.open(encoding="utf-8-sig") as handle:
            data = json.load(
                handle, object_pairs_hook=_unique_object, parse_constant=_reject_constant
            )
        return parse_workflow(data)
    except json.JSONDecodeError as error:
        raise WorkflowError(
            f"{workflow_path}:{error.lineno}:{error.colno}: invalid JSON: {error.msg}"
        ) from error
    except (OSError, UnicodeError) as error:
        raise WorkflowError(f"cannot read workflow {workflow_path}: {error}") from error
    except WorkflowError as error:
        raise WorkflowError(f"{workflow_path}: {error}") from error
    except RecursionError as error:
        raise WorkflowError(f"{workflow_path}: JSON data is too deeply nested") from error


def _workflow_data(workflow: Workflow) -> dict[str, Any]:
    if not isinstance(workflow, Workflow):
        raise WorkflowError("expected a Workflow instance")
    if not isinstance(workflow.tasks, tuple):
        raise WorkflowError("workflow.tasks: expected a tuple of Task instances")
    tasks = []
    for index, task in enumerate(workflow.tasks):
        if not isinstance(task, Task):
            raise WorkflowError(f"workflow.tasks[{index}]: expected a Task instance")
        if not isinstance(task.needs, tuple):
            raise WorkflowError(f"task {task.id!r}.needs: expected a tuple of task IDs")
        task_data = {"id": task.id, "op": task.op, "needs": list(task.needs), "params": task.params}
        if task.retry is not None:
            if not isinstance(task.retry, RetryPolicy):
                raise WorkflowError(f"task {task.id!r}.retry: expected a RetryPolicy instance")
            task_data["retry"] = {
                "max_attempts": task.retry.max_attempts,
                "delay_seconds": task.retry.delay_seconds,
            }
            if task.retry.backoff is not None:
                if not isinstance(task.retry.backoff, BackoffPolicy):
                    raise WorkflowError(f"task {task.id!r}.retry.backoff: expected a BackoffPolicy instance")
                task_data["retry"]["backoff"] = {
                    "factor": task.retry.backoff.factor,
                    "max_delay_seconds": task.retry.backoff.max_delay_seconds,
                }
        tasks.append(task_data)
    return {"version": workflow.version, "name": workflow.name, "tasks": tasks}


def _validated_workflow(workflow: Workflow) -> Workflow:
    """Apply the JSON schema to definitions constructed through Python as well."""
    return parse_workflow(_workflow_data(workflow))


def canonical_json(workflow: Workflow) -> str:
    """Serialize the definition independently of task, dependency, and key order."""
    validated = _validated_workflow(workflow)
    data = _workflow_data(validated)
    data["tasks"].sort(key=lambda task: task["id"])
    for task in data["tasks"]:
        task["needs"].sort()
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)


def workflow_digest(workflow: Workflow) -> str:
    """Return a SHA-256 content identifier for the workflow definition."""
    return hashlib.sha256(canonical_json(workflow).encode("utf-8")).hexdigest()
