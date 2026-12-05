"""Example formatter models (``formatter_base_model=examples.formatters``).

Select one in the YAML with ``formatter_model: CustomerModel`` instead of
``formatter_conf``. Each attribute is a source attribute of the SQL model;
``Field(name)`` gives the Neo4j property name.
"""

from neo4jmodels.base import Field, Model


class CustomerModel(Model):
    fullname = Field("完整姓名")
    age = Field("年齡", column_type=int)
    idcode = Field("客戶編碼", callback_func=lambda v: v.strip() if isinstance(v, str) else v)


class CustomerOtherModel(Model):
    name = Field("姓名")
    idcode = Field("客戶編碼")
