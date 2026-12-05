import datetime as dt
import math
import uuid
from decimal import Decimal

import pytest

from neo4jmodels.config import DfActions
from neo4jmodels.errors import ConfigError
from neo4jmodels.transforms import (
    apply_actions,
    deduplicates,
    filter_column,
    remove_empty_rows,
    to_neo4j_row,
    to_neo4j_value,
)

ROWS = [
    {"id": "A", "v": 1},
    {"id": "B", "v": None},
    {"id": "A", "v": 3},
    {"id": "C", "v": float("nan")},
]


def test_deduplicates_keeps_last_in_original_order():
    assert deduplicates(ROWS, ["id"]) == [
        {"id": "B", "v": None},
        {"id": "A", "v": 3},
        {"id": "C", "v": ROWS[3]["v"]},
    ]


def test_remove_empty_rows_treats_none_and_nan_as_empty():
    assert remove_empty_rows(ROWS, ["v"]) == [{"id": "A", "v": 1}, {"id": "A", "v": 3}]


def test_filter_column_ignores_unknown_columns():
    assert filter_column(ROWS[:1], ["id", "nope"]) == [{"id": "A"}]


def test_unknown_field_is_a_config_error():
    with pytest.raises(ConfigError, match="deduplicates"):
        deduplicates(ROWS, ["nope"])
    assert deduplicates([], ["nope"]) == []


def test_apply_actions_in_given_order():
    rows = [{"k": 1, "v": 1}, {"k": 1, "v": None}]
    dedupe_first = DfActions.model_validate({"deduplicates": ["k"], "remove_empty_rows": ["v"]})
    remove_first = DfActions.model_validate({"remove_empty_rows": ["v"], "deduplicates": ["k"]})
    assert apply_actions(rows, dedupe_first) == []
    assert apply_actions(rows, remove_first) == [{"k": 1, "v": 1}]


def test_to_neo4j_value():
    assert to_neo4j_value(Decimal("1.50")) == 1.5
    assert to_neo4j_value(float("nan")) is None
    assert to_neo4j_value(Decimal("NaN")) is None
    assert to_neo4j_value(dt.date(2024, 1, 2)) == dt.date(2024, 1, 2)
    u = uuid.uuid4()
    assert to_neo4j_value(u) == str(u)
    assert to_neo4j_value({"a": "中"}) == '{"a": "中"}'
    assert to_neo4j_value((1, Decimal("2"))) == [1, 2.0]
    assert to_neo4j_row({"x": Decimal("1")}) == {"x": 1.0}
    assert not math.isnan(to_neo4j_value(1.0))
