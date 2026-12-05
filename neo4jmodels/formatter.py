"""Turns a source row into the properties written to Neo4j."""

from __future__ import annotations

import importlib
from typing import Any, Protocol

from neo4jmodels.base.models import Model
from neo4jmodels.config import SourceSpec
from neo4jmodels.errors import ConfigError

Row = dict[str, Any]


class Formatter(Protocol):
    #: Source attributes the formatter reads, or ``None`` for every column.
    source_columns: list[str] | None

    def __call__(self, row: Row) -> Row: ...


class IdentityFormatter:
    source_columns: list[str] | None = None

    def __call__(self, row: Row) -> Row:
        return dict(row)


class MappingFormatter:
    """From ``formatter_conf.attrs``: ``{source_attr: output_name}``."""

    def __init__(self, attrs: dict[str, str]) -> None:
        self.attrs = dict(attrs)
        self.source_columns: list[str] | None = list(attrs)

    def __call__(self, row: Row) -> Row:
        return {out: row.get(src) for src, out in self.attrs.items()}


class ModelFormatter:
    """From a :class:`neo4jmodels.base.Model` subclass (``formatter_model``)."""

    def __init__(self, model: type[Model]) -> None:
        self.model = model
        self.source_columns: list[str] | None = model.source_attributes()

    def __call__(self, row: Row) -> Row:
        return self.model(**row).convert()


def build_formatter(spec: SourceSpec, formatter_base_model: str = "") -> Formatter:
    if spec.formatter_conf is not None:
        return MappingFormatter(spec.formatter_conf.attrs)
    if not spec.formatter_model:
        return IdentityFormatter()
    if not formatter_base_model:
        raise ConfigError(
            f"formatter_model {spec.formatter_model!r} is set but environment "
            f"{spec.env!r} has no formatter_base_model"
        )
    try:
        module = importlib.import_module(formatter_base_model)
    except ImportError as exc:
        raise ConfigError(f"cannot import formatter module {formatter_base_model!r}: {exc}") from exc
    model = getattr(module, spec.formatter_model, None)
    if not (isinstance(model, type) and issubclass(model, Model)):
        raise ConfigError(
            f"{formatter_base_model}.{spec.formatter_model} is not a neo4jmodels.base.Model subclass"
        )
    return ModelFormatter(model)
