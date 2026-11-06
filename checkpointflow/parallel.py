"""Bounded waves whose coordinator owns all claims and journal transitions."""

from dataclasses import dataclass, field
from pathlib import Path
import signal
import threading
from typing import Callable

from .journal import Journal, RunCancellationRequested
from .model import Task, WorkflowError
from .retry import is_retryable, retry_delay


@dataclass
class _Claim:
    task: Task
    attempt: int
    inputs: dict
    decision: threading.Event = field(default_factory=threading.Event)
    done: threading.Event = field(default_factory=threading.Event)
    accepted: bool = False
    processed: bool = False
    result: object = None
    error: BaseException | None = None


def _operate(claim: _Claim, root: Path, operation: Callable) -> None:
    """A failed/interrupted dispatch never enables an unknown file operation."""
    try:
        claim.decision.wait()
        if claim.accepted:
            root.mkdir(parents=True, exist_ok=True)
            claim.result = operation(claim.task, root, claim.attempt, claim.inputs)
    except BaseException as exc:
        claim.error = exc
    finally:
        # This event, rather than Thread.join's interrupted bookkeeping,
        # proves that the accepted operation has stopped touching files.
        claim.done.set()


def _defer_default_sigint(remember: Callable) -> object:
    """Protect cleanup bytecodes from repeated native main-thread interrupts.

    Custom handlers can throw from arbitrary bytecode boundaries, including
    cleanup itself, and are not silently treated as safe parallel control.
    Ignored SIGINT remains ignored. Non-main coordinators cannot receive
    Python signal callbacks and still protect explicit exceptions in drain.
    """
    if threading.current_thread() is not threading.main_thread():
        return None
    previous = signal.getsignal(signal.SIGINT)
    if previous == signal.SIG_IGN:
        return None
    if previous is not signal.default_int_handler:
        raise WorkflowError("parallel execution requires the default or ignored SIGINT handler on the main thread")

    def interrupted(signum, frame):
        remember(KeyboardInterrupt())

    signal.signal(signal.SIGINT, interrupted)
    return previous


def execute_parallel(
    journal: Journal, run_id: str, ordered: tuple[Task, ...], root: Path, jobs: int,
    *, operation: Callable, wait_for_retry: Callable, retry_now: Callable,
) -> str:
    """Run sorted ready frontiers in bounded waves under the caller's run lock.

    The calling thread alone reads/writes Journal. Workers only perform the
    already-claimed operation. No later wave starts before every accepted
    operation in the current wave has settled, including on exceptional exit.
    """
    while True:
        journal.raise_if_cancelled(run_id)
        states = journal.task_states(run_id)
        unfinished = [task for task in ordered if states[task.id]["status"] != "succeeded"]
        if not unfinished:
            return "succeeded"
        ready = sorted(
            (task for task in unfinished
             if all(states[dependency]["status"] == "succeeded" for dependency in task.needs)),
            key=lambda task: task.id,
        )
        if not ready:
            raise WorkflowError("unfinished tasks have no satisfied dependency frontier")
        wave = ready[:jobs]
        # Deadlines are checked before ANY operation in this wave starts.
        # This deliberately favors a simple failure/cancellation boundary over
        # work-conserving dispatch while another ready task is still waiting.
        for task in wave:
            policy = task.retry
            if policy is not None and states[task.id]["attempts"] >= policy.max_attempts:
                journal.exhaust_task(run_id, task.id, max_attempts=policy.max_attempts)
                return "failed"
        for task in wave:
            wait_for_retry(journal, run_id, task)

        claims: list[_Claim] = []
        fatal: BaseException | None = None
        cancellation: RunCancellationRequested | None = None
        failed = False

        def remember(exc: BaseException) -> None:
            nonlocal fatal, cancellation
            if isinstance(exc, RunCancellationRequested):
                if cancellation is None:
                    cancellation = exc
            elif fatal is None:
                fatal = exc

        def observe_cancel() -> None:
            try:
                journal.raise_if_cancelled(run_id)
            except BaseException as exc:
                remember(exc)

        def record_completed() -> None:
            nonlocal failed
            for claim in claims:
                if not claim.accepted or claim.processed or not claim.done.is_set():
                    continue
                # A write may have committed before an interruption becomes
                # visible. Never retry an ambiguous result transition here.
                claim.processed = True
                try:
                    error = claim.error
                    if error is None:
                        journal.succeed_task(run_id, claim.task.id, claim.result)
                        journal.raise_if_cancelled(run_id)
                        continue
                    if isinstance(error, RunCancellationRequested) or not isinstance(error, Exception):
                        remember(error)
                        continue
                    journal.fail_task(run_id, claim.task.id, f"{type(error).__name__}: {error}")
                    journal.raise_if_cancelled(run_id)
                    # Once stopping, preserve real outcomes without recording
                    # new retry decisions for the execution being abandoned.
                    if fatal is not None or cancellation is not None or failed:
                        continue
                    policy = claim.task.retry
                    if policy is not None:
                        if claim.attempt >= policy.max_attempts:
                            journal.exhaust_task(run_id, claim.task.id,
                                                 max_attempts=policy.max_attempts)
                        elif is_retryable(error):
                            delay = retry_delay(policy, claim.attempt)
                            journal.schedule_retry(
                                run_id, claim.task.id, max_attempts=policy.max_attempts,
                                delay_seconds=delay, error_type=type(error).__name__,
                                not_before=retry_now() + delay,
                            )
                            continue
                    failed = True
                except BaseException as exc:
                    remember(exc)

        # Install before any claim: native SIGINT then records a stop request
        # instead of throwing between unguarded cleanup loop bytecodes.
        previous_sigint = _defer_default_sigint(remember)
        try:
            for task in wave:
                record_completed()
                observe_cancel()
                if fatal is not None or cancellation is not None or failed:
                    break
                attempt = journal.start_task(run_id, task.id)
                claim = _Claim(task, attempt, {
                    dependency: states[dependency]["result"] for dependency in task.needs
                })
                claims.append(claim)
                try:
                    try:
                        worker = threading.Thread(
                            target=_operate, args=(claim, root, operation),
                            name=f"checkpointflow-{task.id}",
                        )
                        worker.start()
                    except Exception as exc:
                        problem = WorkflowError(f"cannot start parallel worker for task {task.id!r}: {exc}")
                        problem.__cause__ = exc
                        remember(problem)
                    except BaseException as exc:
                        remember(exc)
                    else:
                        claim.accepted = True
                finally:
                    # A thread can exist even if start() failed or the caller
                    # was interrupted. Until accepted, it may do no file work.
                    try:
                        claim.decision.set()
                    except BaseException as exc:
                        remember(exc)
        except BaseException as exc:
            remember(exc)
        finally:
            # Further interrupts may change how the caller exits, but cannot
            # surrender the OS run lock while an accepted operation is live.
            while True:
                try:
                    for claim in claims:
                        # set() can be interrupted after changing its flag but
                        # before notifying waiters. Retry until a full release
                        # returns, including gates for declined dispatches.
                        claim.decision.set()
                    record_completed()
                    observe_cancel()
                    pending = next((claim for claim in claims
                                    if claim.accepted and not claim.processed), None)
                    if pending is None:
                        break
                    pending.done.wait(0.05)
                except BaseException as exc:
                    remember(exc)
            if previous_sigint is not None:
                while True:
                    try:
                        signal.signal(signal.SIGINT, previous_sigint)
                        break
                    except BaseException as exc:
                        remember(exc)
        if fatal is not None:
            raise fatal
        if cancellation is not None:
            raise cancellation
        if failed:
            return "failed"
