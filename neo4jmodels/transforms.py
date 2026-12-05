"""Row clean-up steps (``df_action_map``) and value conversion for Neo4j."""

from __future__ import annotations

import datetime as dt
import enum
import json
import math
import uuid
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal
from typing import Any

from neo4jmodels.config import DfActions
from neo4jmodels.errors import ConfigError

Row = dict[str, Any]

#: Reserved field carrying a row's primary key through the actions (removed afterwards).
PK_FIELD = "__m2n_pk__"


def _require_columns(rows: list[Row], columns: Iterable[str], action: str) -> None:
    if not rows:
        return
    missing = [c for c in columns if c not in rows[0]]
    if missing:
        raise ConfigError(
            f"df_action_map.{action} names unknown field(s) {missing}; available: {sorted(rows[0])}"
        )


def is_empty(value: Any) -> bool:
    return value is None or (isinstance(value, float) and math.isnan(value))


def dedup_key(row: Row, subset: list[str]) -> tuple[Any, ...]:
    return tuple(_hashable(row[c]) for c in subset)


def deduplicates(rows: list[Row], subset: list[str], latest: Mapping[Any, Any] | None = None) -> list[Row]:
    """Drop duplicate rows on ``subset``, keeping the last one (input order kept).

    ``latest`` maps a key to the primary key of its last row in the whole
    source (see ``Planner.index_duplicates``): rows superseded by a later row
    on another page are dropped too. Rows unknown to ``latest`` (added since
    it was built) are kept.
    """
    _require_columns(rows, subset, "deduplicates")
    if latest is not None:
        rows = [r for r in rows if not _superseded(latest.get(dedup_key(r, subset)), r[PK_FIELD])]
    last: dict[tuple[Any, ...], int] = {}
    for index, row in enumerate(rows):
        last[dedup_key(row, subset)] = index
    return [rows[i] for i in sorted(last.values())]


def _superseded(latest_pk: Any, pk: Any) -> bool:
    return latest_pk is not None and bool(latest_pk > pk)


def remove_empty_rows(rows: list[Row], fields: list[str]) -> list[Row]:
    _require_columns(rows, fields, "remove_empty_rows")
    return [row for row in rows if not any(is_empty(row[f]) for f in fields)]


def filter_column(rows: list[Row], columns: list[str]) -> list[Row]:
    """Keep only ``columns``; names that do not exist are ignored."""
    keep = [*columns, PK_FIELD]
    return [{c: row[c] for c in keep if c in row} for row in rows]


_ACTIONS: dict[str, Callable[[list[Row], list[str]], list[Row]]] = {
    "remove_empty_rows": remove_empty_rows,
    "filter_column": filter_column,
}


def apply_actions(
    rows: list[Row],
    actions: DfActions,
    *,
    latest: Mapping[Any, Any] | None = None,
    stop_before: str | None = None,
) -> list[Row]:
    """Run the actions in YAML order; ``latest`` is passed to ``deduplicates``."""
    for name in actions.order:
        if name == stop_before:
            break
        if name == "deduplicates":
            rows = deduplicates(rows, actions.deduplicates, latest)
        else:
            rows = _ACTIONS[name](rows, getattr(actions, name))
    return rows


def _hashable(value: Any) -> Any:
    if isinstance(value, dict | list):
        return json.dumps(value, sort_keys=True, default=str)
    return value


def to_neo4j_value(value: Any) -> Any:
    """Convert a database value to a type Neo4j can store as a property."""
    if value is None or isinstance(value, bool | int | str | bytes):
        return value
    if isinstance(value, float):
        return None if math.isnan(value) else value
    if isinstance(value, Decimal):
        return None if value.is_nan() else float(value)
    if isinstance(value, dt.datetime | dt.date | dt.time | dt.timedelta):
        return value
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, enum.Enum):
        return to_neo4j_value(value.value)
    if isinstance(value, list | tuple | set):
        return [to_neo4j_value(v) for v in value]
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)


def to_neo4j_row(row: Row) -> Row:
    return {key: to_neo4j_value(value) for key, value in row.items()}
