"""Retry transient failures (lost connections, timeouts, a locked file) with backoff.

Only errors that can succeed on a second try are retried. SQL errors, validation errors and
data errors fail immediately, because retrying them only hides the problem.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable

from retailflow.logging_utils import get_logger

log = get_logger("retailflow.retry")

# Matched by class name so this module does not import the database drivers.
TRANSIENT_ERRORS = {
    "OperationalError",  # snowflake.connector: network / service problems
    "InterfaceError",  # snowflake.connector: connection dropped
    "IOException",  # duckdb: database file locked by another process
    "ConnectionError",
    "TimeoutError",
}


def is_transient(exc: BaseException) -> bool:
    return any(cls.__name__ in TRANSIENT_ERRORS for cls in type(exc).__mro__)


def max_attempts() -> int:
    return max(1, int(os.environ.get("RETAILFLOW_MAX_ATTEMPTS", "3")))


def retry_delay_s() -> float:
    return float(os.environ.get("RETAILFLOW_RETRY_DELAY_S", "5"))


def with_retry[T](fn: Callable[[], T], what: str, attempts: int | None = None) -> T:
    """Call fn, retrying transient errors with exponential backoff (delay, 2x delay, ...)."""
    attempts = attempts or max_attempts()
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == attempts or not is_transient(exc):
                raise
            delay = retry_delay_s() * 2 ** (attempt - 1)
            log.warning(
                "transient_error_retrying",
                extra={
                    "operation": what,
                    "attempt": attempt,
                    "error": f"{type(exc).__name__}: {exc}"[:300],
                    "retry_in_s": delay,
                },
            )
            time.sleep(delay)
    raise AssertionError("unreachable")
