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
    """Records writes; relationships match only if both end nodes were written."""

    def __init__(self) -> None:
        self.events: list[tuple[str, str, list[dict[str, Any]]]] = []
        self.schema: list[tuple[str, tuple[str, ...]]] = []
        self.nodes: dict[str, set[tuple[Any, ...]]] = {}
        self.fail_next: list[Exception] = []
        self.closed = False

    def ensure_schema(self, targets: Any, mode: str) -> None:
        self.schema.extend(targets)

    def write_nodes(self, spec: NodeSpec, rows: list[dict[str, Any]]) -> int:
        if self.fail_next:
            raise self.fail_next.pop(0)
        self.events.append(("nodes", spec.label, rows))
        keys = self.nodes.setdefault(spec.label, set())
        keys.update(tuple(r[k] for k in spec.key_properties) for r in rows)
        return len(rows)

    def write_relationships(self, spec: RelationSpec, rows: list[dict[str, Any]]) -> int:
        self.events.append(("relations", spec.relation_name, rows))
        start = self.nodes.get(spec.start_node_key[0], set())
        end = self.nodes.get(spec.end_node_key[0], set())
        return sum(
            1
            for r in rows
            if tuple(r[k] for k in spec.start_key) in start and tuple(r[k] for k in spec.end_key) in end
        )

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def sink() -> FakeSink:
    return FakeSink()
