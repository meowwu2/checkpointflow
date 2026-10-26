"""Conservative classification of failures safe to retry automatically."""

import errno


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
