"""End-to-end tests against real MySQL and Neo4j.

Run with ``M2N_IT=1 pytest -m integration`` after ``docker compose up -d`` (or
the CI services). Connection settings can be overridden with the ``IT_*``
variables below. The tests drop and recreate ``demo_user`` and empty Neo4j.
"""

from __future__ import annotations

import os
import shutil

import pytest
from neo4j import GraphDatabase
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from examples.sql_models import Base, DemoUser
from neo4jmodels import cli
from neo4jmodels.env import load_sql_env
from tests.conftest import DEMO_ROWS
from tests.test_config import ROOT

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(os.environ.get("M2N_IT") != "1", reason="set M2N_IT=1 to run integration tests"),
]

MYSQL = {
    "host": os.environ.get("IT_MYSQL_HOST", "127.0.0.1:3306"),
    "dbaccount": os.environ.get("IT_MYSQL_USER", "etl"),
    "dbpasswd": os.environ.get("IT_MYSQL_PASSWORD", "p@ss:w/rd"),
    "db": os.environ.get("IT_MYSQL_DB", "demo"),
    "data_base_model": "examples.sql_models",
}
NEO4J = {
    "neo_conn": os.environ.get("IT_NEO4J_URI", "bolt://127.0.0.1:7687"),
    "neo_account": os.environ.get("IT_NEO4J_USER", "neo4j"),
    "neo_token": os.environ.get("IT_NEO4J_PASSWORD", "testpassword"),
}


@pytest.fixture
def mysql():
    engine = create_engine(load_sql_env("ETLSQL", MYSQL).url())
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all(DemoUser(fullname=f, age=a, idcode=i, name=n) for f, a, i, n in DEMO_ROWS)
        session.commit()
    yield engine
    engine.dispose()


@pytest.fixture
def neo4j():
    driver = GraphDatabase.driver(NEO4J["neo_conn"], auth=(NEO4J["neo_account"], NEO4J["neo_token"]))
    with driver.session() as s:
        s.run("MATCH (n) DETACH DELETE n").consume()
        for record in s.run("SHOW CONSTRAINTS YIELD name WHERE name STARTS WITH 'm2n_' RETURN name"):
            s.run(f"DROP CONSTRAINT `{record['name']}`").consume()
        for record in s.run("SHOW INDEXES YIELD name WHERE name STARTS WITH 'm2n_' RETURN name"):
            s.run(f"DROP INDEX `{record['name']}`").consume()
    yield driver
    driver.close()


@pytest.fixture
def workdir(tmp_path, monkeypatch):
    saved = dict(os.environ)
    os.environ.update(MYSQL | NEO4J)
    monkeypatch.chdir(tmp_path)
    shutil.copy(ROOT / "yaml" / "demo.yaml", tmp_path / "demo.yaml")
    yield tmp_path
    os.environ.clear()
    os.environ.update(saved)


def _query(driver, cypher):
    with driver.session() as s:
        return [r.data() for r in s.run(cypher)]


def test_demo_import(mysql, neo4j, workdir):
    assert cli.main(["demo.yaml", "--batch-size", "2"]) == cli.EXIT_OK

    customers = _query(neo4j, "MATCH (c:客戶) RETURN c.完整姓名 AS n, c.年齡 AS age ORDER BY n")
    assert customers == [
        {"n": "李美麗", "age": 25},
        {"n": "林志強", "age": None},
        {"n": "王小明", "age": 30},
        {"n": "陳大文", "age": 42},
    ]
    rels = _query(
        neo4j,
        "MATCH (a:客戶)-[r:`客戶-其他資訊`]->(b:客戶其他資訊) RETURN a.完整姓名 AS a, b.姓名 AS b ORDER BY a",
    )
    assert [(r["a"], r["b"]) for r in rels] == [("李美麗", "美麗"), ("王小明", "小明"), ("陳大文", "大文")]
    indexes = _query(neo4j, "SHOW INDEXES YIELD name WHERE name STARTS WITH 'm2n_' RETURN name ORDER BY name")
    assert [i["name"] for i in indexes] == ["m2n_index_客戶_完整姓名", "m2n_index_客戶其他資訊_姓名"]

    # Merge is idempotent: a second run changes nothing.
    assert cli.main(["demo.yaml"]) == cli.EXIT_OK
    counts = (
        _query(neo4j, "MATCH (n) RETURN count(n) AS n")[0]["n"],
        _query(neo4j, "MATCH ()-[r]->() RETURN count(r) AS n")[0]["n"],
    )
    assert counts == (8, 3)


def test_relations_with_missing_nodes_are_reported(mysql, neo4j, workdir):
    assert cli.main(["demo.yaml", "--only", "relations"]) == cli.EXIT_OK
    assert _query(neo4j, "MATCH ()-[r]->() RETURN count(r) AS n")[0]["n"] == 0
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "start or end node not found" in log
    assert "unmatched=4" in log


def test_constraint_mode_and_create_mode(mysql, neo4j, workdir):
    conf = (workdir / "demo.yaml").read_text(encoding="utf-8")
    (workdir / "c.yaml").write_text(conf.replace("schema_mode: index", "schema_mode: constraint"), "utf-8")
    assert cli.main(["c.yaml", "--only", "nodes"]) == cli.EXIT_OK
    names = _query(
        neo4j, "SHOW CONSTRAINTS YIELD name WHERE name STARTS WITH 'm2n_' RETURN name ORDER BY name"
    )
    assert len(names) == 2

    with mysql.begin() as conn:
        conn.execute(text("UPDATE demo_user SET name = NULL"))
    created = conf.split("relations:")[0].replace(
        "merge_keys:", "map_create_mode: create\n    merge_keys:", 1
    )
    (workdir / "create.yaml").write_text(created.replace("schema_mode: index", "schema_mode: none"), "utf-8")
    with neo4j.session() as s:
        s.run("MATCH (n) DETACH DELETE n").consume()
        for r in list(s.run("SHOW CONSTRAINTS YIELD name WHERE name STARTS WITH 'm2n_' RETURN name")):
            s.run(f"DROP CONSTRAINT `{r['name']}`").consume()
    assert cli.main(["create.yaml"]) == cli.EXIT_OK
    assert _query(neo4j, "MATCH (n:客戶) RETURN count(n) AS n")[0]["n"] == 4


def test_resume_after_failure(mysql, neo4j, workdir, monkeypatch):
    from neo4jmodels import sink as sink_module

    original = sink_module.Neo4jSink.write_relationships

    def boom(self, spec, rows):
        raise RuntimeError("simulated crash")

    monkeypatch.setattr(sink_module.Neo4jSink, "write_relationships", boom)
    assert cli.main(["demo.yaml", "--batch-size", "2"]) == cli.EXIT_FAILED
    checkpoint = workdir / "logs" / "demo.checkpoint.json"
    assert checkpoint.exists()
    assert "simulated crash" in (workdir / "logs" / "demo.log").read_text(encoding="utf-8")

    monkeypatch.setattr(sink_module.Neo4jSink, "write_relationships", original)
    assert cli.main(["demo.yaml", "--batch-size", "2", "--resume"]) == cli.EXIT_OK
    assert not checkpoint.exists()
    assert _query(neo4j, "MATCH ()-[r]->() RETURN count(r) AS n")[0]["n"] == 3
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "already done (checkpoint)" in log
