"""End-to-end tests against real MySQL and Neo4j.

Run with ``M2N_IT=1 pytest -m integration`` after ``docker compose up -d`` (or
the CI services). Connection settings can be overridden with the ``IT_*``
variables below. The tests drop and recreate ``demo_user`` and empty Neo4j.
"""

from __future__ import annotations

import json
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
    "formatter_base_model": "tests.it_formatters",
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
    assert cli.main(["demo.yaml", "--only", "relations"]) == cli.EXIT_PROBLEMS
    assert _query(neo4j, "MATCH ()-[r]->() RETURN count(r) AS n")[0]["n"] == 0
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "start or end node not found" in log
    assert "unmatched=3" in log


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


BAD_VALUES_YAML = """
nodes:
  - model_name: DemoUser
    formatter_model: BadValues
    merge_keys: [壞資料測試, 編碼]
"""


def _lines(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_bad_rows_are_rejected_and_the_rest_is_written(mysql, neo4j, workdir):
    (workdir / "bad.yaml").write_text(BAD_VALUES_YAML, encoding="utf-8")
    assert cli.main(["bad.yaml"]) == cli.EXIT_PROBLEMS

    codes = _query(neo4j, "MATCH (n:壞資料測試) RETURN n.編碼 AS c ORDER BY c")
    assert [c["c"] for c in codes] == ["C001", "C003", "C005"]
    rejects = _lines(workdir / "logs" / "bad.rejects.jsonl")
    assert sorted((r["row"]["編碼"], r["error_code"]) for r in rejects) == [
        ("C002", "Neo.ClientError.Statement.TypeError"),
        ("C004", "OverflowError"),
    ]
    log = (workdir / "logs" / "bad.log").read_text(encoding="utf-8")
    assert "isolating bad rows" in log and "rejected=2" in log

    # The rejected rows show up as missing when verifying.
    assert cli.main(["bad.yaml", "--verify-only"]) == cli.EXIT_PROBLEMS
    issues = _lines(workdir / "logs" / "bad.verify.jsonl")
    assert sorted((i["kind"], i["key"][0]) for i in issues) == [("missing", "C002"), ("missing", "C004")]

    # --max-rejects stops the import.
    assert cli.main(["bad.yaml", "--max-rejects", "1"]) == cli.EXIT_FAILED


ALL_COLUMNS_YAML = """
nodes:
  - model_name: DemoUser
    merge_keys: [使用者, id]
"""


def test_verify_passes_after_import_and_finds_tampering(mysql, neo4j, workdir):
    assert cli.main(["demo.yaml", "--verify"]) == cli.EXIT_OK
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "Verification passed" in log
    assert not (workdir / "logs" / "demo.verify.jsonl").exists()

    # Every column, including a DATETIME, survives the round trip.
    (workdir / "all.yaml").write_text(ALL_COLUMNS_YAML, encoding="utf-8")
    assert cli.main(["all.yaml", "--verify"]) == cli.EXIT_OK

    with neo4j.session() as s:
        s.run("MATCH (c:客戶 {完整姓名: '王小明'}) SET c.年齡 = 99").consume()
        s.run("MATCH (:客戶 {完整姓名: '李美麗'})-[r]->() DELETE r").consume()
        s.run("CREATE (:客戶其他資訊 {姓名: '大文'})").consume()
    assert cli.main(["demo.yaml", "--verify-only"]) == cli.EXIT_PROBLEMS
    issues = _lines(workdir / "logs" / "demo.verify.jsonl")
    found = sorted((i["task"].split(" ")[0], i["kind"]) for i in issues)
    assert found == [
        ("nodes[0]", "mismatched"),
        ("nodes[1]", "duplicated"),
        ("relations[0]", "missing"),
    ]
    mismatch = next(i for i in issues if i["kind"] == "mismatched")
    assert mismatch["diff"] == {"年齡": [30, 99]}


SAME_LABEL_YAML = """
nodes:
  - model_name: DemoUser
    formatter_conf: {attrs: {idcode: 編碼, age: 年齡}}
    merge_keys: [平行測試, 編碼]
    model_conditions: [{attr: age, operation: lt, value: 35}]
  - model_name: DemoUser
    formatter_conf: {attrs: {idcode: 編碼, name: 名}}
    merge_keys: [平行測試, 編碼]
  - model_name: DemoUser
    formatter_conf: {attrs: {idcode: 編碼}}
    merge_keys: [平行測試, 編碼]
    model_conditions: [{attr: age, operation: gte, value: 35}]
"""


def test_parallel_import_and_verify(mysql, neo4j, workdir):
    with mysql.begin() as conn:
        conn.execute(
            text("INSERT INTO demo_user (full_name, age, id_code, name) VALUES (:f, :a, :i, :n)"),
            [{"f": f"使用者{i}", "a": i % 80, "i": f"P{i:05d}", "n": f"名{i}"} for i in range(3000)],
        )
    args = ["--workers", "4", "--batch-size", "250", "--verify"]
    assert cli.main(["demo.yaml", *args]) == cli.EXIT_OK
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "Verification passed" in log and "parallel lane" in log
    assert _query(neo4j, "MATCH (n:客戶) RETURN count(n) AS n")[0]["n"] == 3004

    # Three groups merge into the same label without a unique constraint:
    # they must be serialized, so no duplicate nodes appear.
    (workdir / "same.yaml").write_text(SAME_LABEL_YAML, encoding="utf-8")
    assert cli.main(["same.yaml", *args]) == cli.EXIT_OK
    dupes = _query(
        neo4j, "MATCH (n:平行測試) WITH n.編碼 AS k, count(*) AS c WHERE c > 1 RETURN count(k) AS n"
    )
    assert dupes[0]["n"] == 0


SYNC_YAML = """
nodes:
  - model_name: DemoUser
    formatter_conf: {attrs: {idcode: 編碼, fullname: 姓名}}
    merge_keys: [同步客戶, 編碼]
    incremental: {column: updated_at, lookback: 2}
    delete_when: [{attr: is_deleted, value: 1}]
    hard_deletes: true
  - model_name: DemoUser
    formatter_conf: {attrs: {name: 名}}
    merge_keys: [同步名字, 名]
    incremental: {column: updated_at, lookback: 2}
relations:
  - model_name: DemoUser
    relation_name: 叫做
    formatter_conf: {attrs: {idcode: 編碼, name: 名}}
    start_key: 編碼
    end_key: 名
    start_node_key: [同步客戶, 編碼]
    end_node_key: [同步名字, 名]
    incremental: {column: updated_at, lookback: 2}
    delete_when: [{attr: is_deleted, value: 1}]
    hard_deletes: true
"""


def _codes(neo4j):
    return [r["c"] for r in _query(neo4j, "MATCH (n:同步客戶) RETURN n.編碼 AS c ORDER BY c")]


def _named(neo4j):
    rows = _query(neo4j, "MATCH (a:同步客戶)-[:叫做]->(b) RETURN a.編碼 AS a, b.名 AS b ORDER BY a")
    return [(r["a"], r["b"]) for r in rows]


def test_incremental_sync_and_deletes(mysql, neo4j, workdir):
    from sqlalchemy import delete, insert, update

    (workdir / "sync.yaml").write_text(SYNC_YAML, encoding="utf-8")
    with mysql.begin() as conn:  # old, distinct timestamps: 2020-01-01 00:01 ... 00:06
        conn.execute(text("UPDATE demo_user SET updated_at = '2020-01-01' + INTERVAL id MINUTE"))
    assert cli.main(["sync.yaml", "--verify"]) == cli.EXIT_OK
    assert _codes(neo4j) == ["C001", "C002", "C003", "C004", "C005"]
    state = json.loads((workdir / "state" / "sync.sync.json").read_text(encoding="utf-8"))
    assert {g["watermark"]["__datetime__"] for g in state["groups"].values()} == {"2020-01-01T00:06:00"}

    # Change, soft-delete and add rows; updated_at moves to now (onupdate / default).
    with mysql.begin() as conn:
        conn.execute(update(DemoUser).where(DemoUser.idcode == "C001").values(fullname="王小明二"))
        conn.execute(update(DemoUser).where(DemoUser.idcode == "C002").values(is_deleted=True))
        conn.execute(insert(DemoUser).values(fullname="新客戶", idcode="C006", name="小新"))
    assert cli.main(["sync.yaml", "--verify"]) == cli.EXIT_OK
    log = (workdir / "logs" / "sync.log").read_text(encoding="utf-8")
    assert "incremental read updated_at from 2020-01-01 00:05:58" in log
    # Row 6 (on the watermark, within the lookback) and the three changed rows.
    assert "nodes[0] 同步客戶: read=4 filtered=0 skipped=0 written=3 deleted=1" in log
    assert _codes(neo4j) == ["C001", "C003", "C004", "C005", "C006"]
    assert _query(neo4j, "MATCH (n:同步客戶 {編碼: 'C001'}) RETURN n.姓名 AS n")[0]["n"] == "王小明二"
    assert ("C006", "小新") in _named(neo4j) and ("C002", "美麗") not in _named(neo4j)

    # Rows deleted from the table: a dry run only reports, then the sweep deletes.
    with mysql.begin() as conn:
        conn.execute(delete(DemoUser).where(DemoUser.idcode.in_(["C001", "C005"])))
    assert cli.main(["sync.yaml", "--dry-run", "--sync-deletes"]) == cli.EXIT_OK
    would = _lines(workdir / "logs" / "sync.deletes.jsonl")
    assert {r["action"] for r in would} == {"would_delete"} and len(would) == 3
    assert "C001" in _codes(neo4j)

    assert cli.main(["sync.yaml", "--sync-deletes", "--verify"]) == cli.EXIT_OK
    assert _codes(neo4j) == ["C003", "C004", "C006"]
    assert _named(neo4j) == [("C003", "大文"), ("C004", "無名"), ("C006", "小新")]
    deleted = _lines(workdir / "logs" / "sync.deletes.jsonl")
    assert sorted(str(r["key"]) for r in deleted) == sorted(
        [
            str({"start": {"編碼": "C001"}, "end": {"名": "小明"}}),
            str({"編碼": "C001"}),
            str({"編碼": "C005"}),
        ]
    )

    # A sweep that would delete most of a label is refused.
    with mysql.begin() as conn:
        conn.execute(delete(DemoUser).where(DemoUser.idcode != "C006"))
    assert cli.main(["sync.yaml", "--sync-deletes"]) == cli.EXIT_FAILED
    assert _codes(neo4j) == ["C003", "C004", "C006"]
    assert "--max-delete-ratio" in (workdir / "logs" / "sync.log").read_text(encoding="utf-8")


def test_duplicates_across_pages(mysql, neo4j, workdir):
    """yaml/demo.yaml deduplicates on 客戶編碼 but merges on 完整姓名."""
    with mysql.begin() as conn:
        conn.execute(
            text("INSERT INTO demo_user (full_name, age, id_code, name) VALUES (:f, 31, 'C001', '小明')"),
            {"f": "王小明改"},
        )
    assert cli.main(["demo.yaml", "--batch-size", "2", "--verify"]) == cli.EXIT_OK
    names = [r["n"] for r in _query(neo4j, "MATCH (c:客戶) RETURN c.完整姓名 AS n ORDER BY n")]
    assert names == ["李美麗", "林志強", "王小明改", "陳大文"]
    rels = _query(neo4j, "MATCH (a:客戶)-[r:`客戶-其他資訊`]->(b) RETURN a.完整姓名 AS a, keys(r) AS k")
    assert sorted(r["a"] for r in rels) == ["李美麗", "王小明改", "陳大文"]
    assert all(sorted(r["k"]) == ["姓名", "完整姓名"] for r in rels)  # 客戶編碼 filtered out
    log = (workdir / "logs" / "demo.log").read_text(encoding="utf-8")
    assert "deduplicating across pages: 5 distinct key(s) in 7 row(s)" in log
