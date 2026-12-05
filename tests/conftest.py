from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from examples.sql_models import Base, DemoUser
from neo4jmodels.config import NodeSpec, RelationSpec
from neo4jmodels.env import SQLEnv
from neo4jmodels.source import SourceRegistry
from neo4jmodels.verify import Found

DEMO_ROWS = [
    ("王小明", 30, "C001", "小明"),
    ("李美麗", 25, "C002", "美麗"),
    ("陳大文", 41, "C003", "大文"),
    ("陳大文", 42, "C003", "大文"),
    (None, 33, "C004", "無名"),
    ("林志強", None, "C005", None),
]


@pytest.fixture
def sqlite_env(tmp_path: Path) -> SQLEnv:
    db = tmp_path / "demo.sqlite"
    engine = create_engine(f"sqlite:///{db}")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all(DemoUser(fullname=f, age=a, idcode=i, name=n) for f, a, i, n in DEMO_ROWS)
        session.commit()
    engine.dispose()
    return SQLEnv(
        name="ETLSQL",
        dbengine="sqlite:///{db}",
        db=str(db),
        data_base_model="examples.sql_models",
        formatter_base_model="examples.formatters",
    )


class CountingRegistry(SourceRegistry):
    """Counts SELECT statements, to check that specs share queries."""

    def __init__(self, envs: dict[str, SQLEnv]) -> None:
        super().__init__(envs)
        self.selects = 0

    def engine(self, name: str) -> Any:
        new = name not in self._engines
        engine = super().engine(name)
        if new:

            @event.listens_for(engine, "before_cursor_execute")
            def _count(conn: Any, cursor: Any, statement: str, *args: Any) -> None:
                if statement.lstrip().upper().startswith("SELECT"):
                    self.selects += 1

        return engine


@pytest.fixture
def registry(sqlite_env: SQLEnv) -> CountingRegistry:
    reg = CountingRegistry({"ETLSQL": sqlite_env})
    yield reg
    reg.dispose()


class FakeSink:
    """In-memory graph with the import's semantics.

    Nodes: ``nodes[label][key] = props`` (``SET +=``). Relationships are written
    only when both end nodes exist. A batch containing a value listed in
    ``bad_values`` is refused as a whole, like Neo4j does.
    """

    def __init__(self) -> None:
        self.events: list[tuple[str, str, list[dict[str, Any]]]] = []
        self.schema: list[tuple[str, tuple[str, ...]]] = []
        self.nodes: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = {}
        self.rels: dict[str, dict[tuple[Any, Any], dict[str, Any]]] = {}
        self.fail_next: list[Exception] = []
        self.bad_values: set[Any] = set()
        self.calls = 0
        self.closed = False

    def _check(self, rows: list[dict[str, Any]]) -> None:
        self.calls += 1
        if self.fail_next:
            raise self.fail_next.pop(0)
        for row in rows:
            for value in row.values():
                if isinstance(value, str) and value in self.bad_values:
                    raise ValueError(f"bad value {value!r}")

    def ensure_schema(self, targets: Any, mode: str) -> None:
        self.schema.extend(targets)

    def write_nodes(self, spec: NodeSpec, rows: list[dict[str, Any]]) -> int:
        self._check(rows)
        self.events.append(("nodes", spec.label, rows))
        store = self.nodes.setdefault(spec.label, {})
        for r in rows:
            key = tuple(r[k] for k in spec.key_properties)
            props = store.setdefault(key, {})
            props.update(r)
            for k in [k for k, v in props.items() if v is None]:
                del props[k]
        return len(rows)

    def write_relationships(self, spec: RelationSpec, rows: list[dict[str, Any]]) -> int:
        self._check(rows)
        self.events.append(("relations", spec.relation_name, rows))
        start = self.nodes.get(spec.start_node_key[0], {})
        end = self.nodes.get(spec.end_node_key[0], {})
        store = self.rels.setdefault(spec.relation_name, {})
        matched = 0
        for r in rows:
            s, e = tuple(r[k] for k in spec.start_key), tuple(r[k] for k in spec.end_key)
            if s in start and e in end:
                matched += 1
                store.setdefault((s, e), {}).update(r)
        return matched

    def close(self) -> None:
        self.closed = True


class FakeGraph:
    """GraphReader over a FakeSink."""

    def __init__(self, sink: FakeSink) -> None:
        self.sink = sink

    def fetch_nodes(self, spec: NodeSpec, rows: list[dict[str, Any]]) -> list[Found]:
        store = self.sink.nodes.get(spec.label, {})
        result = []
        for r in rows:
            props = store.get(tuple(r[k] for k in spec.key_properties))
            result.append(Found(0 if props is None else 1, props))
        return result

    def fetch_relationships(self, spec: RelationSpec, rows: list[dict[str, Any]]) -> list[Found]:
        start = self.sink.nodes.get(spec.start_node_key[0], {})
        end = self.sink.nodes.get(spec.end_node_key[0], {})
        store = self.sink.rels.get(spec.relation_name, {})
        result = []
        for r in rows:
            s, e = tuple(r[k] for k in spec.start_key), tuple(r[k] for k in spec.end_key)
            props = store.get((s, e))
            result.append(Found(0 if props is None else 1, props, s in start, e in end))
        return result

    def count_nodes(self, label: str) -> int:
        return len(self.sink.nodes.get(label, {}))

    def count_relationships(self, rel_type: str) -> int:
        return len(self.sink.rels.get(rel_type, {}))


@pytest.fixture
def sink() -> FakeSink:
    return FakeSink()
