"""Progress file that lets an interrupted import continue (``--resume``)."""

from __future__ import annotations

import logging
import threading
from pathlib import Path
from typing import Any

from neo4jmodels import jsonfile
from neo4jmodels.errors import ConfigError

logger = logging.getLogger(__name__)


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
        data = jsonfile.read(path)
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
        jsonfile.write(self.path, {"config_hash": self.config_hash, "groups": self.groups})

    def clear(self) -> None:
        if self.path is not None and self.path.exists():
            self.path.unlink()
