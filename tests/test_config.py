import datetime as dt
from pathlib import Path

import pytest

from neo4jmodels.config import Condition, load_config, parse_config
from neo4jmodels.errors import ConfigError

ROOT = Path(__file__).resolve().parent.parent


def test_demo_yaml_is_valid():
    config = load_config(ROOT / "yaml" / "demo.yaml")
    assert config.limit == 5000
    node = config.nodes[0]
    assert node.label == "客戶"
    assert node.key_properties == ["完整姓名"]
    assert node.extra_labels == []
    assert node.df_action_map.order == ("deduplicates", "remove_empty_rows")
    rel = config.relations[0]
    assert rel.start_key == ["完整姓名"] and rel.end_key == ["姓名"]


def test_unknown_key_is_rejected_with_location():
    with pytest.raises(ConfigError, match=r"nodes\.0\.merge_kyes"):
        parse_config({"nodes": [{"model_name": "M", "merge_keys": ["L", "k"], "merge_kyes": []}]})


@pytest.mark.parametrize(
    "spec, message",
    [
        ({"model_name": "M", "merge_keys": ["L"]}, "at least one property"),
        ({"model_name": "M", "merge_keys": ["L", "k"], "mode": "xor"}, "mode"),
        (
            {
                "model_name": "M",
                "merge_keys": ["L", "k"],
                "model_conditions": [{"attr": "a", "operation": "like"}],
            },
            "operation",
        ),
        ({"model_name": "M", "merge_keys": ["L", "k"], "map_create_mode": "upsert"}, "map_create_mode"),
    ],
)
def test_invalid_node_specs(spec, message):
    with pytest.raises(ConfigError, match=message):
        parse_config({"nodes": [spec]})


def test_relation_key_count_must_match():
    rel = {
        "model_name": "M",
        "relation_name": "R",
        "start_key": "a",
        "end_key": ["b", "c"],
        "start_node_key": ["A", "a"],
        "end_node_key": ["B", "b"],
    }
    with pytest.raises(ConfigError, match="end_key has 2"):
        parse_config({"relations": [rel]})


def test_limit_must_be_positive_and_top_level_mapping():
    with pytest.raises(ConfigError, match="limit"):
        parse_config({"limit": 0})
    with pytest.raises(ConfigError, match="mapping"):
        parse_config([1, 2])


def test_bad_yaml_and_missing_file(tmp_path):
    bad = tmp_path / "bad.yaml"
    bad.write_text("nodes: [", encoding="utf-8")
    with pytest.raises(ConfigError, match="not valid YAML"):
        load_config(bad)
    with pytest.raises(ConfigError, match="cannot read"):
        load_config(tmp_path / "missing.yaml")


def test_condition_values():
    today = dt.date(2024, 3, 10)
    cond = Condition(attr="created_at", operation="gte", value=7, value_type="DateTime")
    assert cond.resolved_value(today) == dt.datetime(2024, 3, 3, 0, 0)
    assert Condition(attr="a", value="5", value_type="int").resolved_value() == 5
    assert Condition(attr="a", operation="in", value=[1, 2], value_type="str").resolved_value() == ["1", "2"]
    assert Condition(attr="a", value=5).resolved_value() == 5
    with pytest.raises(ValueError):
        Condition(attr="a", operation="in", value=1)
    with pytest.raises(ValueError):
        Condition(attr="a", value="x", value_type="DateTime")


def test_df_action_order_follows_yaml():
    spec = parse_config(
        {
            "nodes": [
                {
                    "model_name": "M",
                    "merge_keys": ["L", "k"],
                    "df_action_map": {"remove_empty_rows": ["k"], "deduplicates": ["k"]},
                }
            ]
        }
    ).nodes[0]
    assert spec.df_action_map.order == ("remove_empty_rows", "deduplicates")


def test_source_key_groups_identical_sources():
    config = parse_config(
        {
            "nodes": [
                {"model_name": "M", "merge_keys": ["A", "a"]},
                {"model_name": "M", "merge_keys": ["B", "b"]},
                {
                    "model_name": "M",
                    "merge_keys": ["C", "c"],
                    "model_conditions": [{"attr": "x", "value": 1}],
                },
            ]
        }
    )
    keys = [n.source_key() for n in config.nodes]
    assert keys[0] == keys[1] != keys[2]
