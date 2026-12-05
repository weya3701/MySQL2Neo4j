"""Formatters for the integration tests: some rows get values Neo4j refuses."""

from neo4jmodels.base import Field, Model


class BadValues(Model):
    idcode = Field("編碼")
    # A list containing null: refused by the server (Neo.ClientError.Statement.TypeError).
    name = Field("名", callback_func=lambda v: [v, None] if v == "美麗" else v)
    # An integer beyond 64 bits: refused by the driver (OverflowError).
    age = Field("年齡", callback_func=lambda v: 2**70 if v == 33 else v)
