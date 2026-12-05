"""Checks the graph against the source after (or independently of) an import.

The source is read again exactly as the import reads it (same formatter,
``df_action_map`` and key filtering). Each page is sent to Neo4j, which looks
up every row's node or relationship, compares the properties itself and
returns only the rows with a problem:

* ``missing``    – no node / relationship with that key;
* ``unmatched``  – (relationships) the start or end node does not exist;
* ``mismatched`` – it exists but a property differs from the source;
* ``duplicated`` – more than one node / relationship has that key;
* ``undeleted``  – the row matches ``delete_when`` but is still in the graph.

Counts are of distinct keys. When the same key appears in several source rows,
only the last one is compared, since that is the one the import wrote last.
Details go to ``logs/<config>.verify.jsonl``. Nodes written with
``map_create_mode: create`` have no key and are not checked one by one.
"""

from __future__ import annotations

import datetime as dt
import functools
import json
import logging
import math
import threading
from collections.abc import Callable, Collection
from dataclasses import dataclass, field
from pathlib import Path
from typing import IO, Any, Protocol

from neo4j import Driver, ManagedTransaction
from neo4j.time import Duration

from neo4jmodels import cypher
from neo4jmodels.concurrency import Executor
from neo4jmodels.config import ImportConfig, NodeSpec, RelationSpec
from neo4jmodels.pipeline import PHASES, Group, Phase, Planner, Task, prepare
from neo4jmodels.sink import NodeTarget, Pair, RelTarget
from neo4jmodels.source import SourceRegistry

logger = logging.getLogger(__name__)

Row = dict[str, Any]
Key = tuple[Any, ...]


@dataclass
class Problem:
    """What is wrong with one source row in the graph (rows without problems are not returned)."""

    matches: int
    diff: dict[str, Any] = field(default_factory=dict)  # property -> value in the graph
    has_start: bool = True
    has_end: bool = True


class GraphReader(Protocol):
    """Compares rows with the graph; returns the problems by row index."""

    def check_nodes(self, spec: NodeSpec, rows: list[Row]) -> dict[int, Problem]: ...

    def check_relationships(
        self, spec: RelationSpec, rows: list[Row], compare: bool
    ) -> dict[int, Problem]: ...

    def count_nodes(self, label: str) -> int: ...

    def count_relationships(self, rel_type: str) -> int: ...


class KeyReader(Protocol):
    """Lists the keys of everything in the graph with a label or type (for ``--sync-deletes``).

    Values are returned as the driver gives them, so they can be sent back to delete.
    """

    def node_keys(self, target: NodeTarget) -> list[list[Any]]: ...

    def relationship_keys(self, target: RelTarget) -> list[Pair]: ...


class Neo4jGraphReader:
    def __init__(self, driver: Driver, database: str | None = None) -> None:
        self.driver = driver
        self.database = database

    def _read(self, query: str, **params: Any) -> list[Row]:
        def work(tx: ManagedTransaction) -> list[Row]:
            return [record.data() for record in tx.run(query, **params)]

        with self.driver.session(database=self.database) as session:
            return session.execute_read(work)

    def check_nodes(self, spec: NodeSpec, rows: list[Row]) -> dict[int, Problem]:
        """The comparison runs in Neo4j: only rows with a problem come back."""
        query = cypher.verify_nodes_query(spec.label, spec.key_properties)
        payload = [
            {"i": i, "key": [r[k] for k in spec.key_properties], "props": r} for i, r in enumerate(rows)
        ]
        payload = sendable(payload)
        return {
            rec["i"]: Problem(rec["matches"], _diff_map(rec["diff"]))
            for rec in self._read(query, rows=payload)
        }

    def check_relationships(self, spec: RelationSpec, rows: list[Row], compare: bool) -> dict[int, Problem]:
        query = cypher.verify_relationships_query(
            spec.relation_name,
            spec.start_node_key[0],
            spec.start_node_key[1:],
            spec.end_node_key[0],
            spec.end_node_key[1:],
        )
        payload = [
            {
                "i": i,
                "start": [r[k] for k in spec.start_key],
                "end": [r[k] for k in spec.end_key],
                "props": r,
            }
            for i, r in enumerate(rows)
        ]
        payload = sendable(payload)
        return {
            rec["i"]: Problem(rec["matches"], _diff_map(rec["diff"]), rec["has_start"], rec["has_end"])
            for rec in self._read(query, rows=payload, compare=compare)
        }

    def count_nodes(self, label: str) -> int:
        return int(self._read(cypher.count_label_query(label))[0]["total"])

    def count_relationships(self, rel_type: str) -> int:
        return int(self._read(cypher.count_type_query(rel_type))[0]["total"])

    def node_keys(self, target: NodeTarget) -> list[list[Any]]:
        query = cypher.node_keys_query(target.label, target.keys)
        return [rec["key"] for rec in self._read(query)]

    def relationship_keys(self, target: RelTarget) -> list[Pair]:
        query = cypher.relationship_keys_query(*target.query_args)
        return [(rec["start"], rec["end"]) for rec in self._read(query)]


_INT64 = (-(2**63), 2**63 - 1)


def sendable(value: Any) -> Any:
    """Make a value safe to send as a query parameter.

    Integers beyond 64 bits cannot be sent (nor stored, so such rows were
    rejected by the import); they become a string, which never equals a
    stored value, so the row is reported instead of failing the verification.
    """
    if isinstance(value, int) and not isinstance(value, bool) and not _INT64[0] <= value <= _INT64[1]:
        return f"<integer out of range: {value}>"
    if isinstance(value, list):
        return [sendable(v) for v in value]
    if isinstance(value, dict):
        return {k: sendable(v) for k, v in value.items()}
    return value


def _diff_map(pairs: list[list[Any]]) -> dict[str, Any]:
    return {name: normalize(value) for name, value in pairs}


# -- comparison (used for reports, and by in-memory graphs in tests) -----------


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


def diff_properties(expected: Row, actual: Row | None) -> dict[str, Any]:
    """Expected properties whose value differs in ``actual``, mapped to the actual value."""
    actual = actual or {}
    return {k: actual.get(k) for k, v in expected.items() if not values_equal(v, actual.get(k))}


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
    undeleted: int = 0
    graph_total: int | None = None
    note: str = ""

    @property
    def problems(self) -> int:
        return self.missing + self.unmatched + self.mismatched + self.duplicated + self.undeleted

    def summary(self) -> str:
        status = "OK" if not self.problems else "DIFFERENT"
        text = (
            f"{self.name}: {status} checked={self.checked} missing={self.missing} "
            f"unmatched={self.unmatched} mismatched={self.mismatched} duplicated={self.duplicated}"
        )
        if self.undeleted:
            text += f" undeleted={self.undeleted}"
        if self.graph_total is not None:
            text += f" graph_total={self.graph_total}"
        if self.note:
            text += f" ({self.note})"
        return text


class VerifyReport:
    def __init__(self, path: Path | None) -> None:
        self.path = path
        self._file: IO[str] | None = None
        self._lock = threading.Lock()
        if path is not None and path.exists():
            path.unlink()

    def write(self, record: dict[str, Any]) -> None:
        with self._lock:
            self._write(record)

    def _write(self, record: dict[str, Any]) -> None:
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
        workers: int = 1,
    ) -> None:
        self.planner = Planner(config, registry, batch_size, retry_attempts, retry_delay)
        self.graph = graph
        self.report = report or VerifyReport(None)
        self.workers = workers
        self.executor = Executor(1)
        self.stats: dict[str, VerifyStats] = {}
        self._issues: dict[str, _Issues] = {}

    def run(self, phases: Collection[Phase] = PHASES) -> dict[str, VerifyStats]:
        """Verification only reads, so every group and spec may run in parallel."""
        groups = self.planner.plan(phases)
        for group in groups:
            for task in group.tasks:
                self.stats[task.name] = VerifyStats(task.name)
                self._issues[task.name] = _Issues()
        self.executor = Executor(self.workers)
        try:
            self.executor.run_lanes([[g] for g in groups], self._run_group)
        finally:
            self.executor.close()
        return self.stats

    def _run_group(self, group: Group) -> None:
        self.planner.index_duplicates(group)
        task_lanes = [[t] for t in group.tasks]
        for page, _, _ in self.planner.pages(group, prefetch=self.executor.parallel):
            self.executor.check()
            self.executor.run_tasks(task_lanes, functools.partial(self._check, page=page))
        for task in group.tasks:
            self._finish(task, self._issues[task.name])

    def _fetch(self, fn: Callable[[], dict[int, Problem]], description: str) -> dict[int, Problem]:
        def guarded() -> dict[int, Problem]:
            with self.executor.slot():
                return fn()

        result: dict[int, Problem] = self.planner.retry(guarded, description)
        return result

    def _check(self, task: Task, page: list[Row]) -> None:
        stats = self.stats[task.name]
        issues = self._issues[task.name]
        prepared = prepare(task, page, quiet=True)
        spec = task.spec
        if isinstance(spec, NodeSpec) and spec.map_create_mode == "create":
            stats.note = "create mode: only the graph total is reported"
            return
        # Deleted rows hold only their key: they are checked for absence, not compared.
        rows = prepared.rows + prepared.deletes
        deleted_from = len(prepared.rows)
        stats.checked += len(rows)
        if not rows:
            return
        if isinstance(spec, NodeSpec):
            problems = self._fetch(lambda: self.graph.check_nodes(spec, rows), f"{task.name} verify")
            for i, row in enumerate(rows):
                key = tuple(_hashable(row[k]) for k in spec.key_properties)
                if i >= deleted_from:
                    issues.set(key, self._deleted_issue(task.name, key, row, problems.get(i)))
                else:
                    issues.set(key, self._node_issue(task.name, key, row, problems.get(i)))
        else:
            assert isinstance(spec, RelationSpec)
            compare = spec.map_create_mode == "merge"
            problems = self._fetch(
                lambda: self.graph.check_relationships(spec, rows, compare), f"{task.name} verify"
            )
            for i, row in enumerate(rows):
                key = (
                    tuple(_hashable(row[k]) for k in spec.start_key),
                    tuple(_hashable(row[k]) for k in spec.end_key),
                )
                if i >= deleted_from:
                    issues.set(key, self._deleted_issue(task.name, key, row, problems.get(i)))
                else:
                    issues.set(key, self._relationship_issue(task.name, spec, key, row, problems.get(i)))

    @staticmethod
    def _issue(task: str, kind: str, key: Key, row: Row, **extra: Any) -> dict[str, Any]:
        return {"task": task, "kind": kind, "key": list(key), "expected": row, **extra}

    def _mismatch(self, task: str, key: Key, row: Row, problem: Problem) -> dict[str, Any]:
        diff = {name: [row.get(name), actual] for name, actual in problem.diff.items()}
        return self._issue(task, "mismatched", key, row, diff=diff)

    def _deleted_issue(self, task: str, key: Key, row: Row, problem: Problem | None) -> dict[str, Any] | None:
        """A deleted row is fine when nothing has its key (or an end node is gone)."""
        if problem is not None and (problem.matches == 0 or not problem.has_start or not problem.has_end):
            return None
        return self._issue(task, "undeleted", key, row, matches=problem.matches if problem else 1)

    def _node_issue(self, task: str, key: Key, row: Row, problem: Problem | None) -> dict[str, Any] | None:
        if problem is None:
            return None
        if problem.matches == 0:
            return self._issue(task, "missing", key, row)
        if problem.matches > 1:
            return self._issue(task, "duplicated", key, row, matches=problem.matches)
        return self._mismatch(task, key, row, problem) if problem.diff else None

    def _relationship_issue(
        self, task: str, spec: RelationSpec, key: Key, row: Row, problem: Problem | None
    ) -> dict[str, Any] | None:
        if problem is None:
            return None
        if not problem.has_start or not problem.has_end:
            sides = [s for s, ok in (("start", problem.has_start), ("end", problem.has_end)) if not ok]
            return self._issue(task, "unmatched", key, row, missing_nodes=sides)
        if problem.matches == 0:
            return self._issue(task, "missing", key, row)
        if spec.map_create_mode == "create":
            return None
        if problem.matches > 1:
            return self._issue(task, "duplicated", key, row, matches=problem.matches)
        return self._mismatch(task, key, row, problem) if problem.diff else None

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
