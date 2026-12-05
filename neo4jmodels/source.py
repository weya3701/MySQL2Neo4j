"""Reads rows from SQL tables page by page."""

from __future__ import annotations

import importlib
import logging
import threading
from collections.abc import Callable, Sequence
from typing import Any

from sqlalchemy import Engine, Select, and_, create_engine, func, inspect, or_, select
from sqlalchemy.exc import NoInspectionAvailable
from sqlalchemy.orm import Mapper
from sqlalchemy.sql.elements import ColumnElement

from neo4jmodels.config import Condition
from neo4jmodels.env import SQLEnv
from neo4jmodels.errors import ConfigError

logger = logging.getLogger(__name__)

Row = dict[str, Any]

_OPERATIONS: dict[str, Callable[[Any, Any], ColumnElement[bool]]] = {
    "eq": lambda col, v: col == v,
    "ne": lambda col, v: col != v,
    "lt": lambda col, v: col < v,
    "gt": lambda col, v: col > v,
    "lte": lambda col, v: col <= v,
    "gte": lambda col, v: col >= v,
    "in": lambda col, v: col.in_(v),
}


class SourceRegistry:
    """Keeps one engine per SQL environment for the whole run."""

    def __init__(
        self,
        envs: dict[str, SQLEnv],
        engine_factory: Callable[..., Engine] = create_engine,
        pool_size: int = 2,
    ):
        self._envs = envs
        self._engines: dict[str, Engine] = {}
        self._engine_factory = engine_factory
        self._pool_size = pool_size
        self._lock = threading.Lock()

    def env(self, name: str) -> SQLEnv:
        try:
            return self._envs[name]
        except KeyError:
            raise ConfigError(f"unknown SQL environment {name!r}") from None

    def engine(self, name: str) -> Engine:
        with self._lock:
            if name not in self._engines:
                url = self.env(name).url()
                kwargs: dict[str, Any] = {"pool_pre_ping": True}
                if not url.startswith("sqlite"):
                    kwargs.update(pool_size=self._pool_size, max_overflow=2, pool_recycle=3600)
                self._engines[name] = self._engine_factory(url, **kwargs)
            return self._engines[name]

    def model(self, env_name: str, model_name: str) -> type[Any]:
        module_name = self.env(env_name).data_base_model
        try:
            module = importlib.import_module(module_name)
        except ImportError as exc:
            raise ConfigError(f"cannot import SQL model module {module_name!r}: {exc}") from exc
        model = getattr(module, model_name, None)
        if model is None:
            raise ConfigError(f"{module_name} has no model {model_name!r}")
        try:
            inspect(model)
        except NoInspectionAvailable:
            raise ConfigError(f"{module_name}.{model_name} is not a SQLAlchemy mapped class") from None
        return model

    def dispose(self) -> None:
        for engine in self._engines.values():
            engine.dispose()
        self._engines.clear()


def build_where(model: type[Any], conditions: Sequence[Condition], mode: str) -> ColumnElement[bool] | None:
    mapper: Mapper[Any] = inspect(model)
    clauses = []
    for cond in conditions:
        if cond.attr not in mapper.column_attrs:
            raise ConfigError(f"model_conditions: {model.__name__} has no column attribute {cond.attr!r}")
        clauses.append(_OPERATIONS[cond.operation](getattr(model, cond.attr), cond.resolved_value()))
    if not clauses:
        return None
    return or_(*clauses) if mode == "or" else and_(*clauses)


def _column(model: type[Any], attr: str, what: str) -> Any:
    mapper: Mapper[Any] = inspect(model)
    if attr not in mapper.column_attrs:
        raise ConfigError(f"{what}: {model.__name__} has no column attribute {attr!r}")
    return getattr(model, attr)


def primary_key_attrs(model: type[Any]) -> list[str]:
    """Attribute names of the primary key columns (the order rows are read in)."""
    mapper: Mapper[Any] = inspect(model)
    return [mapper.get_property_by_column(col).key for col in mapper.primary_key]


def window_where(
    model: type[Any], attr: str, where: ColumnElement[bool] | None, low: Any, high: Any
) -> ColumnElement[bool]:
    """``where AND low <= attr <= high``; without ``low``, also the rows where ``attr`` is NULL."""
    column = _column(model, attr, "incremental.column")
    window = or_(column <= high, column.is_(None)) if low is None else and_(column >= low, column <= high)
    return window if where is None else and_(where, window)


def max_value(engine: Engine, model: type[Any], attr: str, where: ColumnElement[bool] | None) -> Any:
    stmt = select(func.max(_column(model, attr, "incremental.column")))
    if where is not None:
        stmt = stmt.where(where)
    with engine.connect() as conn:
        return conn.execute(stmt).scalar()


class TableReader:
    """Reads a mapped table in primary-key order.

    With a single-column primary key it uses keyset pagination
    (``WHERE pk > :last ORDER BY pk LIMIT n``), which is stable and does not
    slow down on deep pages; the cursor is the last key read. With a composite
    key it falls back to ``ORDER BY pk... OFFSET``; the cursor is the offset.
    """

    def __init__(
        self,
        engine: Engine,
        model: type[Any],
        columns: Sequence[str] | None,
        where: ColumnElement[bool] | None,
        batch_size: int,
        start_offset: int = 0,
    ) -> None:
        mapper: Mapper[Any] = inspect(model)
        pk_attrs = primary_key_attrs(model)
        available = list(mapper.column_attrs.keys())
        wanted = available if columns is None else list(columns)
        unknown = [c for c in wanted if c not in available]
        if unknown:
            raise ConfigError(
                f"{model.__name__} has no column attribute(s) {unknown}; available: {available}"
            )
        self.columns = list(dict.fromkeys([*wanted, *pk_attrs]))
        self.engine = engine
        self.model = model
        self.where = where
        self.batch_size = batch_size
        self.start_offset = start_offset
        self.pk_attrs = pk_attrs
        self.keyset = len(pk_attrs) == 1

    def _base(self) -> Select[Any]:
        stmt = select(*(getattr(self.model, c).label(c) for c in self.columns))
        if self.where is not None:
            stmt = stmt.where(self.where)
        return stmt.order_by(*(getattr(self.model, c) for c in self.pk_attrs))

    def statement(self, cursor: Any) -> Select[Any]:
        stmt = self._base()
        if self.keyset:
            if cursor is None:
                stmt = stmt.offset(self.start_offset)
            else:
                stmt = stmt.where(getattr(self.model, self.pk_attrs[0]) > cursor)
        else:
            stmt = stmt.offset(self.start_offset if cursor is None else cursor)
        return stmt.limit(self.batch_size)

    def fetch(self, cursor: Any) -> tuple[list[Row], Any]:
        """Return the page after ``cursor`` (``None``: the first page) and the next cursor."""
        with self.engine.connect() as conn:
            rows = [dict(r) for r in conn.execute(self.statement(cursor)).mappings()]
        if not rows:
            return rows, cursor
        if self.keyset:
            return rows, rows[-1][self.pk_attrs[0]]
        start = self.start_offset if cursor is None else cursor
        return rows, start + len(rows)
