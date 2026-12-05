from neo4jmodels.base import Field, Model


class Customer(Model):
    fullname = Field("完整姓名")
    age = Field("年齡", column_type=int)


class VipCustomer(Customer):
    level = Field("等級", default_value=lambda: "gold")


def test_convert_maps_fields_and_types():
    assert Customer(fullname="王", age="30").convert() == {"完整姓名": "王", "年齡": 30}


def test_missing_attribute_uses_default_and_none_is_kept():
    assert Customer(age=None).convert() == {"完整姓名": "", "年齡": None}


def test_fields_are_inherited_and_callable_default_is_evaluated_each_time():
    calls = []

    class Stamped(Model):
        at = Field("at", default_value=lambda: calls.append(1) or len(calls))

    assert Stamped().convert() == {"at": 1}
    assert Stamped().convert() == {"at": 2}
    assert VipCustomer(fullname="王", age=1).convert() == {"完整姓名": "王", "年齡": 1, "等級": "gold"}
    assert VipCustomer.source_attributes() == ["fullname", "age", "level"]


def test_setattr_is_per_instance():
    a, b = Customer(), Customer()
    a.fullname = "甲"
    assert a.fullname == "甲"
    assert "fullname" not in b
    assert set(Customer.__fields__) == {"fullname", "age"}


def test_model_without_fields_converts_to_empty_dict():
    class Empty(Model):
        pass

    assert Empty(x=1).convert() == {}


def test_callback_and_to_json_alias():
    class Upper(Model):
        name = Field("name", callback_func=str.upper)

    assert Upper(name="ab").to_json() == {"name": "AB"}


def test_dynamic_model_with_type():
    cls = type("Dyn", (Model,), {"a": Field("A")})
    assert cls(a=1).convert() == {"A": 1}
