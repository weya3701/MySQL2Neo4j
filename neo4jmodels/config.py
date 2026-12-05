"""Schema of the YAML import configuration, validated before anything runs."""

from __future__ import annotations

import datetime as dt
import json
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

    def source_key(self) -> tuple[str, str, str, str]:
        """Specs with the same key read the same rows and share one query."""
        conds = json.dumps([c.model_dump(mode="json") for c in self.model_conditions], sort_keys=True)
        return (self.env, self.model_name, self.mode, conds)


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
