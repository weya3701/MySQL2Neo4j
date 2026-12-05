"""Watermarks of incremental sync, kept between runs in ``state/<config>.sync.json``.

A watermark is the highest value of a group's ``incremental.column`` that
has been imported. The next run reads the rows from ``watermark - lookback``
on. The key of a group describes its query (env, model, conditions,
column), so changing any of them starts over with a full read.
"""

from __future__ import annotations

import datetime as dt
import logging
import threading
from pathlib import Path
from typing import Any

from neo4jmodels import jsonfile
from neo4jmodels.errors import ConfigError

logger = logging.getLogger(__name__)


class WatermarkStore:
    def __init__(self, path: Path | None = None, persist: bool = True) -> None:
        self.path = path
        self.persist = persist and path is not None
        self.groups: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()
        if path is not None and path.exists():
            try:
                data = jsonfile.read(path)
            except ValueError as exc:
                raise ConfigError(f"cannot read sync state {path}: {exc}") from None
            self.groups = data.get("groups", {})

    def get(self, key: str) -> Any:
        with self._lock:
            return self.groups.get(key, {}).get("watermark")

    def advance(self, key: str, watermark: Any, tasks: list[str]) -> None:
        with self._lock:
            self.groups[key] = {
                "watermark": watermark,
                "tasks": tasks,
                "updated": dt.datetime.now().isoformat(timespec="seconds"),
            }
            if self.persist:
                assert self.path is not None
                jsonfile.write(self.path, {"groups": self.groups})


def lower_bound(watermark: Any, lookback: float) -> Any:
    """``watermark - lookback`` in the column's own type."""
    if watermark is None or not lookback:
        return watermark
    if isinstance(watermark, dt.datetime | dt.date):
        return watermark - dt.timedelta(seconds=lookback)
    if isinstance(watermark, bool):
        raise ConfigError("incremental.column must not be a boolean column")
    if isinstance(watermark, int | float):
        return watermark - lookback
    try:
        return watermark - type(watermark)(str(lookback))
    except (TypeError, ValueError, ArithmeticError):
        raise ConfigError(
            f"incremental.lookback needs a date/time or number column, not {type(watermark).__name__}"
        ) from None
