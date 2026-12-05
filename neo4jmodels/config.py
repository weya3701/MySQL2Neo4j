"""Schema of the YAML import configuration, validated before anything runs."""

from __future__ import annotations

import datetime as dt
import json
import operator
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationError,
    field_validator,
    model_validator,
)

import yaml
from neo4jmodels.env import DEFAULT_SQL_ENV
from neo4jmodels.errors import ConfigError

Operation = Literal["eq", "ne", "lt", "gt", "lte", "gte", "in"]
ValueType = Literal["str", "int", "float", "DateTime"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Condition(_Strict):
    """One filter on the source table.

    ``value_type: DateTime`` means "``value`` days ago, at 00:00", e.g.
    ``{attr: created_at, operation: gte, value: 7, value_type: DateTime}``
    keeps the rows of the last seven days.
    """

    attr: str
    operation: Operation = "eq"
    value: Any = None
    value_type: ValueType | None = None

    @model_validator(mode="after")
    def _check(self) -> Condition:
        if self.operation == "in" and not isinstance(self.value, list):
            raise ValueError("operation 'in' needs a list value")
        if self.value_type == "DateTime" and not isinstance(self.value, int | float):
            raise ValueError("value_type DateTime needs a number of days as value")
        return self

    def matches(self, row: Mapping[str, Any]) -> bool:
        """Evaluate the condition on a source row in Python (used by ``delete_when``)."""
        actual = row.get(self.attr)
        expected = self.resolved_value()
        if self.operation == "in":
            return actual in expected
        if actual is None or expected is None:
            return _COMPARE[self.operation] in (operator.eq, operator.ne) and bool(
                _COMPARE[self.operation](actual, expected)
            )
        try:
            return bool(_COMPARE[self.operation](actual, expected))
        except TypeError:
            return False

    def resolved_value(self, today: dt.date | None = None) -> Any:
        if self.value_type == "DateTime":
            day = (today or dt.date.today()) - dt.timedelta(days=self.value)
            return dt.datetime.combine(day, dt.time.min)
        convert = {"str": str, "int": int, "float": float}.get(self.value_type or "")
        if convert is None or self.value is None:
            return self.value
        if isinstance(self.value, list):
            return [convert(v) for v in self.value]
        return convert(self.value)


_COMPARE: dict[str, Callable[[Any, Any], Any]] = {
    "eq": operator.eq,
    "ne": operator.ne,
    "lt": operator.lt,
    "gt": operator.gt,
    "lte": operator.le,
    "gte": operator.ge,
}


class Incremental(_Strict):
    """Read only the rows changed since the last run.

    ``column`` is an attribute that grows when a row changes (an update
    timestamp, or a version number). ``lookback`` widens each window
    backwards (seconds for date/time columns, units for numbers) to catch
    rows committed late with an earlier value.
    """

    column: str
    lookback: float = Field(default=0, ge=0)


class FormatterConf(_Strict):
    """``attrs`` maps a source attribute name to the output property name."""

    model_name: str = "Formatter"
    attrs: dict[str, str] = Field(min_length=1)


class DfActions(_Strict):
    """Row clean-up steps, applied in the order they appear in the YAML."""

    deduplicates: list[str] = []
    remove_empty_rows: list[str] = []
    filter_column: list[str] = []
    _order: tuple[str, ...] = PrivateAttr(default=())

    @model_validator(mode="wrap")
    @classmethod
    def _remember_order(cls, data: Any, handler: Any) -> DfActions:
        model: DfActions = handler(data)
        if isinstance(data, dict):
            model._order = tuple(k for k in data if data[k])
        return model

    @property
    def order(self) -> tuple[str, ...]:
        return self._order


class SourceSpec(_Strict):
    env: str = DEFAULT_SQL_ENV
    model_name: str
    formatter_model: str = ""
    formatter_conf: FormatterConf | None = None
    df_action_map: DfActions = DfActions()
    mode: Literal["and", "or"] = "and"
    model_conditions: list[Condition] = []
    map_create_mode: Literal["merge", "create"] = "merge"
    incremental: Incremental | None = None
    #: A source row matching all these conditions is deleted from the graph.
    delete_when: list[Condition] = []
    #: This config owns the label/type: ``--sync-deletes`` removes what the source no longer has.
    hard_deletes: bool = False

    @model_validator(mode="after")
    def _check_sync(self) -> SourceSpec:
        if self.map_create_mode == "create":
            for name in ("incremental", "delete_when", "hard_deletes"):
                if getattr(self, name):
                    raise ValueError(
                        f"{name} needs map_create_mode: merge (created items have no key to update or delete)"
                    )
        return self

    def source_key(self) -> tuple[str, ...]:
        """Specs with the same key read the same rows and share one query."""
        conds = json.dumps([c.model_dump(mode="json") for c in self.model_conditions], sort_keys=True)
        inc = json.dumps(self.incremental.model_dump() if self.incremental else None, sort_keys=True)
        return (self.env, self.model_name, self.mode, conds, inc)


class NodeSpec(SourceSpec):
    """``merge_label + merge_keys`` is ``[label, property, ...]``."""

    merge_label: list[str] = []
    merge_keys: list[str]
    node_label: list[str] = []

    @model_validator(mode="after")
    def _check_keys(self) -> NodeSpec:
        if len(self.merge_label + self.merge_keys) < 2:
            raise ValueError("merge_label + merge_keys needs a label and at least one property")
        return self

    @property
    def label(self) -> str:
        return (self.merge_label + self.merge_keys)[0]

    @property
    def key_properties(self) -> list[str]:
        return (self.merge_label + self.merge_keys)[1:]

    @property
    def extra_labels(self) -> list[str]:
        return [lb for lb in dict.fromkeys(self.node_label) if lb != self.label]


class RelationSpec(SourceSpec):
    """``start_key``/``end_key`` name the row fields holding the end nodes' key values;
    ``start_node_key``/``end_node_key`` are ``[label, property, ...]`` of those nodes."""

    relation_name: str
    start_key: list[str]
    end_key: list[str]
    start_node_key: list[str] = Field(min_length=2)
    end_node_key: list[str] = Field(min_length=2)

    @field_validator("start_key", "end_key", mode="before")
    @classmethod
    def _as_list(cls, value: Any) -> Any:
        return [value] if isinstance(value, str) else value

    @model_validator(mode="after")
    def _check_keys(self) -> RelationSpec:
        for side in ("start", "end"):
            keys = getattr(self, f"{side}_key")
            node_key = getattr(self, f"{side}_node_key")
            if len(keys) != len(node_key) - 1:
                raise ValueError(
                    f"{side}_key has {len(keys)} field(s) but {side}_node_key "
                    f"has {len(node_key) - 1} propert(ies)"
                )
        return self


class ImportConfig(_Strict):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    description: str = ""
    service_version: str | float | None = Field(default=None, alias="serviceVersion")
    offset: int = Field(default=0, ge=0)
    limit: int = Field(default=10000, gt=0)
    schema_mode: Literal["index", "constraint", "none"] = "index"
    nodes: list[NodeSpec] = []
    relations: list[RelationSpec] = []

    @model_validator(mode="after")
    def _check_hard_deletes(self) -> ImportConfig:
        """Every spec writing a label/type swept by ``hard_deletes`` must take part in the sweep,
        with the same key: the sweep deletes what none of them read."""
        targets: dict[Any, list[tuple[str, SourceSpec, Any]]] = {}
        for i, node in enumerate(self.nodes):
            targets.setdefault(("label", node.label), []).append(
                (f"nodes[{i}]", node, tuple(node.key_properties))
            )
        for i, rel in enumerate(self.relations):
            targets.setdefault(("type", rel.relation_name), []).append(
                (f"relations[{i}]", rel, (tuple(rel.start_node_key), tuple(rel.end_node_key)))
            )
        for (kind, name), specs in targets.items():
            if not any(spec.hard_deletes for _, spec, _ in specs):
                continue
            where = ", ".join(loc for loc, _, _ in specs)
            if not all(spec.hard_deletes for _, spec, _ in specs):
                raise ValueError(
                    f"{kind} {name!r} ({where}): set hard_deletes on all specs writing it or none"
                )
            if len({key for _, _, key in specs}) > 1:
                raise ValueError(f"{kind} {name!r} ({where}): hard_deletes needs the same key in every spec")
        return self


def _format_errors(exc: ValidationError) -> str:
    lines = []
    for err in exc.errors():
        loc = ".".join(str(p) for p in err["loc"])
        lines.append(f"  {loc}: {err['msg']}")
    return "\n".join(lines)


def parse_config(data: Any, source: str = "<config>") -> ImportConfig:
    if not isinstance(data, dict):
        raise ConfigError(f"{source}: the top level must be a mapping")
    try:
        return ImportConfig.model_validate(data)
    except ValidationError as exc:
        raise ConfigError(f"{source} is invalid:\n{_format_errors(exc)}") from None


def load_config(path: str | Path) -> ImportConfig:
    path = Path(path)
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ConfigError(f"cannot read {path}: {exc}") from None
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path} is not valid YAML: {exc}") from None
    return parse_config(data, str(path))
