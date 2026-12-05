"""Removes from the graph what the source no longer has (``--sync-deletes``).

For every label or relationship type written by specs with
``hard_deletes: true``, the source is read in full (as the import reads it:
same conditions, formatter, ``df_action_map`` and ``delete_when``) and the
keys found are compared with the keys in the graph. What is in the graph
but not in the source is deleted: nodes with ``DETACH DELETE``.

Two guards stop a sweep that looks like a mistake (a wrong connection, an
empty table, a changed condition) before it deletes anything:

* the source has no rows for the target while the graph has some;
* more than ``max_ratio`` of the target's graph items would be deleted.

Each deleted (or, in a dry run, deletable) key is written to
``logs/<config>.deletes.jsonl``. Relationship types are swept before labels.
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Callable, Collection, Iterable
from dataclasses import dataclass
from typing import Any

from neo4jmodels.config import ImportConfig, NodeSpec, RelationSpec
from neo4jmodels.pipeline import PHASES, Phase, Planner, Task, prepare
from neo4jmodels.sink import NodeTarget, Pair, RelTarget, Sink
from neo4jmodels.source import SourceRegistry
from neo4jmodels.transforms import _hashable
from neo4jmodels.verify import KeyReader, VerifyReport, normalize

logger = logging.getLogger(__name__)

Target = NodeTarget | RelTarget
HashKey = tuple[Any, ...]


def _hash_values(values: Iterable[Any]) -> HashKey:
    return tuple(_hashable(normalize(v)) for v in values)


def _hash_pair(pair: Pair) -> HashKey:
    return (_hash_values(pair[0]), _hash_values(pair[1]))


@dataclass
class SweepStats:
    target: str
    source_keys: int = 0
    graph_keys: int = 0
    stale: int = 0
    deleted: int = 0
    refused: str = ""

    def summary(self) -> str:
        text = (
            f"{self.target}: source={self.source_keys} graph={self.graph_keys} "
            f"stale={self.stale} deleted={self.deleted}"
        )
        return text + (f" REFUSED: {self.refused}" if self.refused else "")


class DeleteSweeper:
    def __init__(
        self,
        config: ImportConfig,
        registry: SourceRegistry,
        graph: KeyReader,
        sink: Sink,
        log: VerifyReport | None = None,
        *,
        batch_size: int | None = None,
        retry_attempts: int = 5,
        retry_delay: float = 1.0,
        max_ratio: float = 0.5,
        apply: bool = True,
    ) -> None:
        self.planner = Planner(config, registry, batch_size, retry_attempts, retry_delay)
        self.graph = graph
        self.sink = sink
        self.log = log or VerifyReport(None)
        self.max_ratio = max_ratio
        self.apply = apply
        self.stats: dict[Target, SweepStats] = {}

    def run(self, phases: Collection[Phase] = PHASES) -> list[SweepStats]:
        source = self._source_keys(phases)
        ordered = sorted(source, key=lambda t: isinstance(t, NodeTarget))  # relationships first
        for target in ordered:
            self.stats[target] = SweepStats(str(target), source_keys=len(source[target]))
            self._sweep(target, source[target])
        return list(self.stats.values())

    @staticmethod
    def target_of(task: Task) -> Target:
        spec = task.spec
        if isinstance(spec, NodeSpec):
            return NodeTarget.of(spec)
        assert isinstance(spec, RelationSpec)
        return RelTarget.of(spec)

    def _source_keys(self, phases: Collection[Phase]) -> dict[Target, set[HashKey]]:
        keys: dict[Target, set[HashKey]] = {}
        for group in self.planner.plan(phases):
            tasks = [t for t in group.tasks if t.spec.hard_deletes]
            if not tasks:
                continue
            for task in tasks:
                keys.setdefault(self.target_of(task), set())
            logger.info("sweep: reading the keys of %s", ", ".join(t.name for t in tasks))
            self.planner.index_duplicates(group)
            for page, _, _ in self.planner.pages(group):
                for task in tasks:
                    rows = prepare(task, page, quiet=True).rows
                    found = keys[self.target_of(task)]
                    if isinstance(task.spec, NodeSpec):
                        found.update(_hash_values(k) for k in task.delete_keys(rows))
                    else:
                        found.update(_hash_pair(p) for p in task.delete_pairs(rows))
        return keys

    def _sweep(self, target: Target, source: set[HashKey]) -> None:
        stats = self.stats[target]
        stale: list[Any]
        if isinstance(target, NodeTarget):
            in_graph = self._retry(lambda: self.graph.node_keys(target), f"sweep {target} read")
            stale = [k for k in in_graph if _hash_values(k) not in source]
        else:
            pairs = self._retry(lambda: self.graph.relationship_keys(target), f"sweep {target} read")
            in_graph = pairs
            stale = [p for p in pairs if _hash_pair(p) not in source]
        stats.graph_keys = len(in_graph)
        stats.stale = len(stale)
        if not stale:
            logger.info("sweep %s", stats.summary())
            return

        if not source:
            stats.refused = "the source has no rows for it; check the connection and conditions"
        elif stats.stale > self.max_ratio * stats.graph_keys:
            stats.refused = (
                f"{stats.stale} of {stats.graph_keys} would be deleted, more than "
                f"--max-delete-ratio {self.max_ratio:g}"
            )
        if stats.refused:
            logger.error("sweep %s", stats.summary())
            self.log.write({**self._record(target, "refused"), "reason": stats.refused, "stale": stats.stale})
            return

        action = "deleted" if self.apply else "would_delete"
        size = self.planner.batch_size
        for start in range(0, len(stale), size):
            batch = stale[start : start + size]
            if self.apply:
                stats.deleted += self._delete(target, batch)
            for key in batch:
                self.log.write({**self._record(target, action), "key": self._key_record(target, key)})
        log = logger.info if self.apply else logger.warning
        log("sweep %s%s", stats.summary(), "" if self.apply else " (dry run: nothing deleted)")

    def _delete(self, target: Target, batch: list[Any]) -> int:
        if isinstance(target, NodeTarget):
            return self._retry(lambda: self.sink.delete_nodes(target, batch), f"sweep {target} delete")
        return self._retry(lambda: self.sink.delete_relationships(target, batch), f"sweep {target} delete")

    def _retry(self, fn: Callable[[], Any], description: str) -> Any:
        return self.planner.retry(fn, description)

    @staticmethod
    def _record(target: Target, action: str) -> dict[str, Any]:
        kind = "node" if isinstance(target, NodeTarget) else "relationship"
        return {
            "time": dt.datetime.now().isoformat(timespec="seconds"),
            "target": str(target),
            "kind": kind,
            "action": action,
        }

    @staticmethod
    def _key_record(target: Target, key: Any) -> Any:
        if isinstance(target, NodeTarget):
            return dict(zip(target.keys, normalize(key), strict=True))
        start, end = key
        return {
            "start": dict(zip(target.start_keys, normalize(start), strict=True)),
            "end": dict(zip(target.end_keys, normalize(end), strict=True)),
        }
