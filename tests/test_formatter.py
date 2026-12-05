import pytest

from neo4jmodels.config import parse_config
from neo4jmodels.errors import ConfigError
from neo4jmodels.formatter import IdentityFormatter, MappingFormatter, ModelFormatter, build_formatter


def _spec(**extra):
    return parse_config({"nodes": [{"model_name": "DemoUser", "merge_keys": ["L", "k"], **extra}]}).nodes[0]


def test_formatter_conf_maps_attributes():
    f = build_formatter(_spec(formatter_conf={"attrs": {"fullname": "完整姓名"}}))
    assert isinstance(f, MappingFormatter)
    assert f.source_columns == ["fullname"]
    assert f({"fullname": "王", "id": 1}) == {"完整姓名": "王"}


def test_formatter_model_from_module():
    f = build_formatter(_spec(formatter_model="CustomerModel"), "examples.formatters")
    assert isinstance(f, ModelFormatter)
    assert f.source_columns == ["fullname", "age", "idcode"]
    assert f({"fullname": "王", "age": "3", "idcode": " C1 "}) == {
        "完整姓名": "王",
        "年齡": 3,
        "客戶編碼": "C1",
    }


def test_no_formatter_passes_rows_through():
    f = build_formatter(_spec())
    assert isinstance(f, IdentityFormatter) and f.source_columns is None
    assert f({"a": 1}) == {"a": 1}


@pytest.mark.parametrize(
    "base, name, message",
    [
        ("", "CustomerModel", "no formatter_base_model"),
        ("no.such.module", "CustomerModel", "cannot import"),
        ("examples.formatters", "Missing", "not a neo4jmodels.base.Model"),
        ("examples.sql_models", "DemoUser", "not a neo4jmodels.base.Model"),
    ],
)
def test_formatter_errors_are_reported(base, name, message):
    with pytest.raises(ConfigError, match=message):
        build_formatter(_spec(formatter_model=name), base)
