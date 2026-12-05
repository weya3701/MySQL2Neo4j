"""JSON files for state kept between runs (checkpoints, watermarks), written atomically."""

from __future__ import annotations

import datetime as dt
import json
import os
from decimal import Decimal
from pathlib import Path
from typing import Any


def encode(value: Any) -> Any:
    if isinstance(value, dt.datetime):
        return {"__datetime__": value.isoformat()}
    if isinstance(value, dt.date):
        return {"__date__": value.isoformat()}
    if isinstance(value, Decimal):
        return {"__decimal__": str(value)}
    if isinstance(value, bytes):
        return {"__bytes__": value.hex()}
    raise TypeError(f"cannot store a value of type {type(value).__name__}")


def decode(obj: dict[str, Any]) -> Any:
    if "__datetime__" in obj:
        return dt.datetime.fromisoformat(obj["__datetime__"])
    if "__date__" in obj:
        return dt.date.fromisoformat(obj["__date__"])
    if "__decimal__" in obj:
        return Decimal(obj["__decimal__"])
    if "__bytes__" in obj:
        return bytes.fromhex(obj["__bytes__"])
    return obj


def read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"), object_hook=decode)


def write(path: Path, data: Any) -> None:
    """Write through a temporary file so a crash never leaves a half-written file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, default=encode, ensure_ascii=False, indent=2), "utf-8")
    os.replace(tmp, path)
