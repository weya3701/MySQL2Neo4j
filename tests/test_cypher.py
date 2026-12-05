import pytest

from neo4jmodels import cypher


def test_escape():
    assert cypher.escape("客戶-其他資訊") == "`客戶-其他資訊`"
    assert cypher.escape("a`b") == "`a``b`"
    with pytest.raises(ValueError):
        cypher.escape(" ")


def test_merge_nodes_query():
    q = cypher.merge_nodes_query("客戶", ["完整姓名", "id`x"], ["VIP"])
    assert "MERGE (n:`客戶` {`完整姓名`: row.key[0], `id``x`: row.key[1]})" in q
    assert "SET n += row.props" in q
    assert "SET n:`VIP`" in q


def test_create_nodes_query():
    q = cypher.create_nodes_query(["A", "B c"])
    assert "CREATE (n:`A`:`B c`)" in q and "SET n = row.props" in q


@pytest.mark.parametrize("mode, verb", [("merge", "MERGE"), ("create", "CREATE")])
def test_relationships_query(mode, verb):
    q = cypher.relationships_query("客戶-其他資訊", "客戶", ["完整姓名"], "其他", ["姓名"], mode)
    assert "MATCH (a:`客戶` {`完整姓名`: row.start[0]})" in q
    assert "MATCH (b:`其他` {`姓名`: row.end[0]})" in q
    assert f"{verb} (a)-[r:`客戶-其他資訊`]->(b)" in q
    assert "count(DISTINCT row.i) AS matched" in q


def test_schema_queries():
    assert cypher.schema_query("index", "客戶", ["完整姓名"]) == (
        "CREATE INDEX `m2n_index_客戶_完整姓名` IF NOT EXISTS FOR (n:`客戶`) ON (n.`完整姓名`)"
    )
    assert cypher.schema_query("constraint", "L", ["a", "b"]) == (
        "CREATE CONSTRAINT `m2n_constraint_L_a_b` IF NOT EXISTS FOR (n:`L`) REQUIRE (n.`a`, n.`b`) IS UNIQUE"
    )
    assert cypher.schema_query("constraint", "L", ["a"]).endswith("REQUIRE n.`a` IS UNIQUE")
