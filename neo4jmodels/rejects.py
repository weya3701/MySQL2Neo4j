"""Rows that Neo4j refuses (bad values), set aside so the rest of the page is written.

Rejected rows go to ``logs/<config>.rejects.jsonl``, one JSON object per line::

    {"time": ..., "task": "nodes[0] 客戶", "error_code": ..., "error": ..., "row": {...}}
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import threading
from pathlib import Path
from typing import IO, Any

from neo4j.exceptions import ClientError

logger = logging.getLogger(__name__)

# Server errors caused by the values of a row, not by the statement or the connection.
ROW_ERROR_CODES = frozenset(
    {
        "Neo.ClientError.Statement.TypeError",
        "Neo.ClientError.Statement.ArgumentError",
        "Neo.ClientError.Schema.ConstraintValidationFailed",
    }
)


def is_row_error(exc: BaseException) -> bool:
    """True when the error may come from the data of some rows of the batch.

    Covers Neo4j type errors (lists with nulls, mixed lists, maps...), unique
    constraint violations, and values the driver cannot send (integers beyond
    64 bits, unsupported types).
    """
    if isinstance(exc, ClientError):
        return exc.code in ROW_ERROR_CODES
    return isinstance(exc, TypeError | ValueError | OverflowError)


def describe_error(exc: BaseException) -> tuple[str, str]:
    if isinstance(exc, ClientError):
        return exc.code or type(exc).__name__, exc.message or str(exc)
    return type(exc).__name__, str(exc)


class RejectLimitExceeded(Exception):
    pass


class RejectLog:
    def __init__(self, path: Path | None, append: bool = False, max_rejects: int | None = None) -> None:
        self.path = path
        self.max_rejects = max_rejects
        self.count = 0
        self._file: IO[str] | None = None
        self._lock = threading.Lock()
        if path is not None and not append and path.exists():
            path.unlink()

    def write(self, task: str, row: dict[str, Any], exc: BaseException) -> None:
        with self._lock:
            self._write(task, row, exc)

    def _write(self, task: str, row: dict[str, Any], exc: BaseException) -> None:
        code, message = describe_error(exc)
        self.count += 1
        logger.warning("%s: row rejected (%s): %s", task, code, message)
        if self.path is not None:
            if self._file is None:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                self._file = self.path.open("a", encoding="utf-8")
            record = {
                "time": dt.datetime.now().isoformat(timespec="seconds"),
                "task": task,
                "error_code": code,
                "error": message,
                "row": row,
            }
            self._file.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
            self._file.flush()
        if self.max_rejects is not None and self.count > self.max_rejects:
            raise RejectLimitExceeded(
                f"more than {self.max_rejects} rejected row(s); see {self.path or 'the log'}"
            )

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None
