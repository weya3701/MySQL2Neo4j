from __future__ import annotations

import threading
import time
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session

from examples.sql_models import Base, DemoUser
from neo4jmodels.config import NodeSpec, RelationSpec
from neo4jmodels.env import SQLEnv
from neo4jmodels.sink import NodeTarget, RelTarget
from neo4jmodels.source import SourceRegistry
from neo4jmodels.verify import Problem, diff_properties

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
        self.rel_ends: dict[str, tuple[str, str]] = {}
        self.deleted: list[tuple[str, Any]] = []
        self.fail_next: list[Exception] = []
        self.bad_values: set[Any] = set()
        self.calls = 0
        self.closed = False
        # Concurrency tracking: each write sleeps ``delay`` seconds outside the lock.
        self.delay = 0.0
        self.active = 0
        self.max_active = 0
        self.active_by_label: dict[str, int] = {}
        self.max_by_label: dict[str, int] = {}
        self._lock = threading.RLock()

    def _check(self, rows: list[dict[str, Any]]) -> None:
        self.calls += 1
        if self.fail_next:
            raise self.fail_next.pop(0)
        for row in rows:
            for value in row.values():
                if isinstance(value, str) and value in self.bad_values:
                    raise ValueError(f"bad value {value!r}")

    def _enter(self, target: str) -> None:
        with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            n = self.active_by_label[target] = self.active_by_label.get(target, 0) + 1
            self.max_by_label[target] = max(self.max_by_label.get(target, 0), n)
        if self.delay:
            time.sleep(self.delay)

    def _leave(self, target: str) -> None:
        with self._lock:
            self.active -= 1
            self.active_by_label[target] -= 1

    def write_nodes(self, spec: NodeSpec, rows: list[dict[str, Any]]) -> int:
        self._enter(spec.label)
        try:
            with self._lock:
                return self._write_nodes(spec, rows)
        finally:
            self._leave(spec.label)

    def write_relationships(self, spec: RelationSpec, rows: list[dict[str, Any]]) -> int:
        self._enter(spec.relation_name)
        try:
            with self._lock:
                return self._write_relationships(spec, rows)
        finally:
            self._leave(spec.relation_name)

    def ensure_schema(self, targets: Any, mode: str) -> None:
        self.schema.extend(targets)

    def _write_nodes(self, spec: NodeSpec, rows: list[dict[str, Any]]) -> int:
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

    def _write_relationships(self, spec: RelationSpec, rows: list[dict[str, Any]]) -> int:
        self._check(rows)
        self.events.append(("relations", spec.relation_name, rows))
        start = self.nodes.get(spec.start_node_key[0], {})
        end = self.nodes.get(spec.end_node_key[0], {})
        store = self.rels.setdefault(spec.relation_name, {})
        self.rel_ends[spec.relation_name] = (spec.start_node_key[0], spec.end_node_key[0])
        matched = 0
        for r in rows:
            s, e = tuple(r[k] for k in spec.start_key), tuple(r[k] for k in spec.end_key)
            if s in start and e in end:
                matched += 1
                store.setdefault((s, e), {}).update(r)
        return matched

    def delete_nodes(self, target: NodeTarget, keys: list[list[Any]]) -> int:
        """``DETACH DELETE``: the node's relationships go too."""
        with self._lock:
            self._check([{str(i): v for i, v in enumerate(k)} for k in keys])
            store = self.nodes.get(target.label, {})
            deleted = 0
            for key in map(tuple, keys):
                if store.pop(key, None) is not None:
                    deleted += 1
                    self.deleted.append((target.label, key))
                    for rel_type, (start, end) in self.rel_ends.items():
                        rels = self.rels.get(rel_type, {})
                        for s, e in list(rels):
                            if (start == target.label and s == key) or (end == target.label and e == key):
                                del rels[(s, e)]
            return deleted

    def delete_relationships(self, target: RelTarget, pairs: list[tuple[list[Any], list[Any]]]) -> int:
        with self._lock:
            self._check([{"s": s, "e": e} for s, e in pairs])
            store = self.rels.get(target.rel_type, {})
            deleted = 0
            for s, e in pairs:
                if store.pop((tuple(s), tuple(e)), None) is not None:
                    deleted += 1
                    self.deleted.append((target.rel_type, (tuple(s), tuple(e))))
            return deleted

    def close(self) -> None:
        self.closed = True


class FakeGraph:
    """GraphReader over a FakeSink, with the semantics of the Cypher comparison."""

    def __init__(self, sink: FakeSink) -> None:
        self.sink = sink

    def check_nodes(self, spec: NodeSpec, rows: list[dict[str, Any]]) -> dict[int, Problem]:
        store = self.sink.nodes.get(spec.label, {})
        problems = {}
        for i, r in enumerate(rows):
            props = store.get(tuple(r[k] for k in spec.key_properties))
            if props is None:
                problems[i] = Problem(0)
            elif diff := diff_properties(r, props):
                problems[i] = Problem(1, diff)
        return problems

    def check_relationships(
        self, spec: RelationSpec, rows: list[dict[str, Any]], compare: bool
    ) -> dict[int, Problem]:
        start = self.sink.nodes.get(spec.start_node_key[0], {})
        end = self.sink.nodes.get(spec.end_node_key[0], {})
        store = self.sink.rels.get(spec.relation_name, {})
        problems = {}
        for i, r in enumerate(rows):
            s, e = tuple(r[k] for k in spec.start_key), tuple(r[k] for k in spec.end_key)
            props = store.get((s, e))
            has_start, has_end = s in start, e in end
            diff = diff_properties(r, props) if compare and props is not None else {}
            if not (has_start and has_end) or props is None or diff:
                problems[i] = Problem(0 if props is None else 1, diff, has_start, has_end)
        return problems

    def count_nodes(self, label: str) -> int:
        return len(self.sink.nodes.get(label, {}))

    def count_relationships(self, rel_type: str) -> int:
        return len(self.sink.rels.get(rel_type, {}))

    def node_keys(self, target: NodeTarget) -> list[list[Any]]:
        return [list(k) for k in self.sink.nodes.get(target.label, {})]

    def relationship_keys(self, target: RelTarget) -> list[tuple[list[Any], list[Any]]]:
        return [(list(s), list(e)) for s, e in self.sink.rels.get(target.rel_type, {})]


@pytest.fixture
def sink() -> FakeSink:
    return FakeSink()
