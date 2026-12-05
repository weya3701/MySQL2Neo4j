"""Progress file that lets an interrupted import continue (``--resume``)."""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import threading
from decimal import Decimal
from pathlib import Path
from typing import Any

from neo4jmodels.errors import ConfigError

logger = logging.getLogger(__name__)


def _encode(value: Any) -> Any:
    if isinstance(value, dt.datetime):
        return {"__datetime__": value.isoformat()}
    if isinstance(value, dt.date):
        return {"__date__": value.isoformat()}
    if isinstance(value, Decimal):
        return {"__decimal__": str(value)}
    if isinstance(value, bytes):
        return {"__bytes__": value.hex()}
    raise TypeError(f"cannot store cursor of type {type(value).__name__}")


def _decode(obj: dict[str, Any]) -> Any:
    if "__datetime__" in obj:
        return dt.datetime.fromisoformat(obj["__datetime__"])
    if "__date__" in obj:
        return dt.date.fromisoformat(obj["__date__"])
    if "__decimal__" in obj:
        return Decimal(obj["__decimal__"])
    if "__bytes__" in obj:
        return bytes.fromhex(obj["__bytes__"])
    return obj


class Checkpoint:
    """``{"config_hash": ..., "groups": {group_id: {"cursor": ..., "done": bool, ...}}}``."""

    def __init__(self, path: Path | None, config_hash: str) -> None:
        self.path = path
        self.config_hash = config_hash
        self.groups: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()

    @classmethod
    def open(cls, path: Path | None, config_hash: str, resume: bool) -> Checkpoint:
        checkpoint = cls(path, config_hash)
        if path is None or not path.exists():
            if resume:
                logger.info("No checkpoint to resume from; starting from the beginning")
            return checkpoint
        if not resume:
            logger.info("Ignoring existing checkpoint %s (pass --resume to continue it)", path)
            return checkpoint
        data = json.loads(path.read_text(encoding="utf-8"), object_hook=_decode)
        if data.get("config_hash") != config_hash:
            raise ConfigError(
                f"checkpoint {path} was written for a different version of the config; "
                "delete it or run without --resume"
            )
        checkpoint.groups = data.get("groups", {})
        logger.info("Resuming from checkpoint %s", path)
        return checkpoint

    def get(self, group_id: str) -> dict[str, Any]:
        with self._lock:
            return dict(self.groups.get(group_id, {}))

    def update(self, group_id: str, **state: Any) -> None:
        """Record a group's progress; safe to call from several threads."""
        with self._lock:
            self.groups.setdefault(group_id, {}).update(state)
            self._save()

    def save(self) -> None:
        with self._lock:
            self._save()

    def _save(self) -> None:
        if self.path is None:
            return
        data = {"config_hash": self.config_hash, "groups": self.groups}
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(data, default=_encode, ensure_ascii=False, indent=2), "utf-8")
        os.replace(tmp, self.path)

    def clear(self) -> None:
        if self.path is not None and self.path.exists():
            self.path.unlink()
