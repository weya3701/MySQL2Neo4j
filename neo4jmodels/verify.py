"""Checks the graph against the source after (or independently of) an import.

The source is read again exactly as the import reads it (same formatter,
``df_action_map`` and key filtering). For every row the matching node or
relationship is looked up in Neo4j and compared:

* ``missing``    – no node / relationship with that key;
* ``unmatched``  – (relationships) the start or end node does not exist;
* ``mismatched`` – it exists but a property differs from the source;
* ``duplicated`` – more than one node / relationship has that key.

Counts are of distinct keys. When the same key appears in several source rows,
only the last one is compared, since that is the one the import wrote last.
Details go to ``logs/<config>.verify.jsonl``. Nodes written with
``map_create_mode: create`` have no key and are not checked one by one.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
from collections.abc import Collection
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Protocol

from neo4j import Driver, ManagedTransaction
from neo4j.time import Duration

from neo4jmodels import cypher
from neo4jmodels.config import ImportConfig, NodeSpec, RelationSpec
from neo4jmodels.pipeline import PHASES, Phase, Planner, Task, prepare
from neo4jmodels.source import SourceRegistry

logger = logging.getLogger(__name__)

Row = dict[str, Any]
Key = tuple[Any, ...]


@dataclass
class Found:
    matches: int
    props: Row | None
    has_start: bool = True
    has_end: bool = True


class GraphReader(Protocol):
    def fetch_nodes(self, spec: NodeSpec, rows: list[Row]) -> list[Found]: ...

    def fetch_relationships(self, spec: RelationSpec, rows: list[Row]) -> list[Found]: ...

    def count_nodes(self, label: str) -> int: ...

    def count_relationships(self, rel_type: str) -> int: ...


class Neo4jGraphReader:
    def __init__(self, driver: Driver, database: str | None = None) -> None:
        self.driver = driver
        self.database = database

    def _read(self, query: str, **params: Any) -> list[Row]:
        def work(tx: ManagedTransaction) -> list[Row]:
            return [record.data() for record in tx.run(query, **params)]

        with self.driver.session(database=self.database) as session:
            return session.execute_read(work)

    def fetch_nodes(self, spec: NodeSpec, rows: list[Row]) -> list[Found]:
        query = cypher.fetch_nodes_query(spec.label, spec.key_properties)
        payload = [{"i": i, "key": [r[k] for k in spec.key_properties]} for i, r in enumerate(rows)]
        by_index = {rec["i"]: Found(rec["matches"], rec["props"]) for rec in self._read(query, rows=payload)}
        return [by_index[i] for i in range(len(rows))]

    def fetch_relationships(self, spec: RelationSpec, rows: list[Row]) -> list[Found]:
        query = cypher.fetch_relationships_query(
            spec.relation_name,
            spec.start_node_key[0],
            spec.start_node_key[1:],
            spec.end_node_key[0],
            spec.end_node_key[1:],
        )
        payload = [
            {"i": i, "start": [r[k] for k in spec.start_key], "end": [r[k] for k in spec.end_key]}
            for i, r in enumerate(rows)
        ]
        by_index = {
            rec["i"]: Found(rec["matches"], rec["props"], rec["has_start"], rec["has_end"])
            for rec in self._read(query, rows=payload)
        }
        return [by_index[i] for i in range(len(rows))]

    def count_nodes(self, label: str) -> int:
        return int(self._read(cypher.count_label_query(label))[0]["total"])

    def count_relationships(self, rel_type: str) -> int:
        return int(self._read(cypher.count_type_query(rel_type))[0]["total"])


# -- comparison ---------------------------------------------------------------


def normalize(value: Any) -> Any:
    """Bring a Neo4j value and the source value to comparable Python types."""
    if isinstance(value, Duration):
        if value.months:
            return value
        return dt.timedelta(days=value.days, seconds=value.seconds, microseconds=value.nanoseconds // 1000)
    to_native = getattr(value, "to_native", None)
    if callable(to_native):
        return to_native()
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, list | tuple):
        return [normalize(v) for v in value]
    return value


def values_equal(expected: Any, actual: Any) -> bool:
    expected, actual = normalize(expected), normalize(actual)
    if isinstance(expected, float) or isinstance(actual, float):
        if isinstance(expected, int | float) and isinstance(actual, int | float):
            return math.isclose(expected, actual, rel_tol=1e-9, abs_tol=1e-12)
        return False
    if isinstance(expected, list) and isinstance(actual, list):
        return len(expected) == len(actual) and all(map(values_equal, expected, actual))
    return bool(expected == actual)


def diff_properties(expected: Row, actual: Row | None) -> dict[str, list[Any]]:
    actual = actual or {}
    return {k: [v, actual.get(k)] for k, v in expected.items() if not values_equal(v, actual.get(k))}


def _hashable(value: Any) -> Any:
    if isinstance(value, list | dict):
        return json.dumps(value, sort_keys=True, default=str)
    return value


# -- report -------------------------------------------------------------------


@dataclass
class VerifyStats:
    name: str
    checked: int = 0
    missing: int = 0
    unmatched: int = 0
    mismatched: int = 0
    duplicated: int = 0
    graph_total: int | None = None
    note: str = ""

    @property
    def problems(self) -> int:
        return self.missing + self.unmatched + self.mismatched + self.duplicated

    def summary(self) -> str:
        status = "OK" if not self.problems else "DIFFERENT"
        text = (
            f"{self.name}: {status} checked={self.checked} missing={self.missing} "
            f"unmatched={self.unmatched} mismatched={self.mismatched} duplicated={self.duplicated}"
        )
        if self.graph_total is not None:
            text += f" graph_total={self.graph_total}"
        if self.note:
            text += f" ({self.note})"
        return text


class VerifyReport:
    def __init__(self, path: Path | None) -> None:
        self.path = path
        self._file: IO[str] | None = None
        if path is not None and path.exists():
            path.unlink()

    def write(self, record: dict[str, Any]) -> None:
        if self.path is None:
            return
        if self._file is None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._file = self.path.open("w", encoding="utf-8")
        self._file.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None


@dataclass
class _Issues:
    """Problems found so far, by distinct key. A later row with the same key replaces an earlier one."""

    by_key: dict[Key, dict[str, Any]] = field(default_factory=dict)

    def set(self, key: Key, issue: dict[str, Any] | None) -> None:
        if issue is None:
            self.by_key.pop(key, None)
        else:
            self.by_key[key] = issue


class Verifier:
    def __init__(
        self,
        config: ImportConfig,
        registry: SourceRegistry,
        graph: GraphReader,
        report: VerifyReport | None = None,
        *,
        batch_size: int | None = None,
        retry_attempts: int = 5,
        retry_delay: float = 1.0,
    ) -> None:
        self.planner = Planner(config, registry, batch_size, retry_attempts, retry_delay)
        self.graph = graph
        self.report = report or VerifyReport(None)
        self.stats: dict[str, VerifyStats] = {}

    def run(self, phases: Collection[Phase] = PHASES) -> dict[str, VerifyStats]:
        for group in self.planner.plan(phases):
            issues: dict[str, _Issues] = {t.name: _Issues() for t in group.tasks}
            for task in group.tasks:
                self.stats[task.name] = VerifyStats(task.name)
            for page, _, _ in self.planner.pages(group):
                for task in group.tasks:
                    self._check(task, page, issues[task.name])
            for task in group.tasks:
                self._finish(task, issues[task.name])
        return self.stats

    def _check(self, task: Task, page: list[Row], issues: _Issues) -> None:
        stats = self.stats[task.name]
        rows = prepare(task, page, quiet=True).rows
        spec = task.spec
        if isinstance(spec, NodeSpec) and spec.map_create_mode == "create":
            stats.note = "create mode: only the graph total is reported"
            return
        stats.checked += len(rows)
        if not rows:
            return
        if isinstance(spec, NodeSpec):
            found = self.planner.retry(lambda: self.graph.fetch_nodes(spec, rows), f"{task.name} verify")
            for row, f in zip(rows, found, strict=True):
                key = tuple(_hashable(row[k]) for k in spec.key_properties)
                issues.set(key, self._node_issue(task.name, key, row, f))
        else:
            assert isinstance(spec, RelationSpec)
            found = self.planner.retry(
                lambda: self.graph.fetch_relationships(spec, rows), f"{task.name} verify"
            )
            for row, f in zip(rows, found, strict=True):
                key = (
                    tuple(_hashable(row[k]) for k in spec.start_key),
                    tuple(_hashable(row[k]) for k in spec.end_key),
                )
                issues.set(key, self._relationship_issue(task.name, spec, key, row, f))

    @staticmethod
    def _issue(task: str, kind: str, key: Key, row: Row, **extra: Any) -> dict[str, Any]:
        return {"task": task, "kind": kind, "key": list(key), "expected": row, **extra}

    def _node_issue(self, task: str, key: Key, row: Row, found: Found) -> dict[str, Any] | None:
        if found.matches == 0:
            return self._issue(task, "missing", key, row)
        if found.matches > 1:
            return self._issue(task, "duplicated", key, row, matches=found.matches)
        diff = diff_properties(row, found.props)
        if diff:
            return self._issue(task, "mismatched", key, row, actual=found.props, diff=diff)
        return None

    def _relationship_issue(
        self, task: str, spec: RelationSpec, key: Key, row: Row, found: Found
    ) -> dict[str, Any] | None:
        if not found.has_start or not found.has_end:
            sides = [s for s, ok in (("start", found.has_start), ("end", found.has_end)) if not ok]
            return self._issue(task, "unmatched", key, row, missing_nodes=sides)
        if found.matches == 0:
            return self._issue(task, "missing", key, row)
        if spec.map_create_mode == "create":
            return None
        if found.matches > 1:
            return self._issue(task, "duplicated", key, row, matches=found.matches)
        diff = diff_properties(row, found.props)
        if diff:
            return self._issue(task, "mismatched", key, row, actual=found.props, diff=diff)
        return None

    def _finish(self, task: Task, issues: _Issues) -> None:
        stats = self.stats[task.name]
        for issue in issues.by_key.values():
            kind = issue["kind"]
            setattr(stats, kind, getattr(stats, kind) + 1)
            self.report.write(issue)
        spec = task.spec
        if isinstance(spec, NodeSpec):
            stats.graph_total = self.planner.retry(
                lambda: self.graph.count_nodes(spec.label), f"{task.name} count"
            )
        else:
            assert isinstance(spec, RelationSpec)
            stats.graph_total = self.planner.retry(
                lambda: self.graph.count_relationships(spec.relation_name), f"{task.name} count"
            )
        log = logger.info if not stats.problems else logger.warning
        log("verify %s", stats.summary())
