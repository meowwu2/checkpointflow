"""Deterministic planning for dependency graphs."""

from __future__ import annotations

import heapq

from .model import Task, Workflow, WorkflowError, _validated_workflow
from .supersession import supersession_targets


def _cycle_path(tasks: dict[str, Task], remaining: set[str]) -> tuple[str, ...]:
    """Find an actual cycle, excluding tasks merely blocked behind a cycle."""
    visited: set[str] = set()
    for start in sorted(remaining):
        if start in visited:
            continue
        path = [start]
        active = {start: 0}
        stack = [iter(sorted(dep for dep in tasks[start].needs if dep in remaining))]
        while stack:
            dependency = next(stack[-1], None)
            if dependency is None:
                finished = path.pop()
                visited.add(finished)
                active.pop(finished)
                stack.pop()
            elif dependency in active:
                return tuple(path[active[dependency]:] + [dependency])
            elif dependency not in visited:
                active[dependency] = len(path)
                path.append(dependency)
                stack.append(iter(sorted(dep for dep in tasks[dependency].needs if dep in remaining)))
    return ()  # A Kahn remainder always contains a cycle after schema validation.


def plan(workflow: Workflow) -> tuple[Task, ...]:
    """Return the lexicographically first topological ordering of task IDs.

    Validation also covers manually constructed Workflow instances. A cyclic
    graph raises WorkflowError with a concrete dependency cycle.
    """
    validated = _validated_workflow(workflow)
    tasks = {task.id: task for task in validated.tasks}
    waiting = {task.id: len(task.needs) for task in validated.tasks}
    dependents: dict[str, list[str]] = {task.id: [] for task in validated.tasks}
    for task in validated.tasks:
        for dependency in task.needs:
            dependents[dependency].append(task.id)

    ready = [task_id for task_id, count in waiting.items() if count == 0]
    heapq.heapify(ready)
    ordered = []
    while ready:
        task_id = heapq.heappop(ready)
        ordered.append(tasks[task_id])
        for dependent in dependents[task_id]:
            waiting[dependent] -= 1
            if waiting[dependent] == 0:
                heapq.heappush(ready, dependent)

    if len(ordered) != len(tasks):
        remaining = {task_id for task_id, count in waiting.items() if count > 0}
        cycle = " -> ".join(_cycle_path(tasks, remaining))
        raise WorkflowError(f"dependency cycle: {cycle}")
    result = tuple(ordered)
    supersession_targets(result)
    return result
