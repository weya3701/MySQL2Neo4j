"""Retries for transient failures only (lost connections, deadlocks, ...)."""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from typing import TypeVar

from neo4j.exceptions import ServiceUnavailable, SessionExpired, TransientError
from sqlalchemy.exc import DBAPIError

logger = logging.getLogger(__name__)

T = TypeVar("T")

# MySQL: can't connect, server gone away, lost connection, lock wait timeout, deadlock.
_MYSQL_TRANSIENT_CODES = {2003, 2006, 2013, 2055, 1205, 1213}


def is_transient(exc: BaseException) -> bool:
    if isinstance(exc, ServiceUnavailable | SessionExpired | TransientError):
        return True
    if isinstance(exc, ConnectionError | TimeoutError):
        return True
    if isinstance(exc, DBAPIError):
        if exc.connection_invalidated:
            return True
        args: tuple[object, ...] = tuple(getattr(exc.orig, "args", ()))
        return len(args) > 0 and args[0] in _MYSQL_TRANSIENT_CODES
    return False


def call_with_retry(
    fn: Callable[[], T],
    *,
    description: str,
    attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call ``fn``; on a transient error wait (exponential backoff with jitter) and retry.

    Any other error is raised at once, as is the last transient one.
    """
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt >= attempts or not is_transient(exc):
                raise
            delay = min(max_delay, base_delay * 2 ** (attempt - 1)) * random.uniform(0.5, 1.0)
            logger.warning(
                "%s failed (attempt %d/%d): %s; retrying in %.1fs",
                description,
                attempt,
                attempts,
                exc,
                delay,
            )
            sleep(delay)
    raise AssertionError("unreachable")
