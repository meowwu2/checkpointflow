"""Conservative failure classification and deterministic bounded retry delays."""

import errno

from .model import RetryPolicy, WorkflowError


class RetryableOperationError(RuntimeError):
    """An operation explicitly reports a transient, repeatable failure."""


_TRANSIENT_ERRNOS = frozenset({errno.EAGAIN, errno.EBUSY, errno.EINTR, errno.ETIMEDOUT})


def is_retryable(error: Exception) -> bool:
    """Retry explicit transient failures and a small allowlist of OS errors.

    Missing files, permission failures, disk exhaustion, validation/conflict
    errors and arbitrary programming exceptions require human intervention.
    This classifier is used only around an operation, never around journal
    commits or lock acquisition.
    """
    return isinstance(error, RetryableOperationError) or (
        isinstance(error, OSError) and error.errno in _TRANSIENT_ERRNOS
    )


def retry_delay(policy: RetryPolicy, failed_attempt: int) -> float:
    """Return a validated policy's delay after a lifetime failure attempt.

    Workflow validation bounds factors to 10, attempts to 100 and base delays
    to 60 seconds, so the intermediate exponent remains finite before capping.
    """
    if not isinstance(policy, RetryPolicy):
        raise WorkflowError("retry delay requires a RetryPolicy instance")
    if type(failed_attempt) is not int or not 1 <= failed_attempt <= 100:
        raise WorkflowError("failed_attempt must be an integer from 1 to 100")
    if policy.backoff is None:
        return float(policy.delay_seconds)
    return float(min(policy.backoff.max_delay_seconds,
                     policy.delay_seconds * policy.backoff.factor ** (failed_attempt - 1)))
