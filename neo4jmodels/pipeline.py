"""Runs an import: all node specs first, then all relationship specs.

Writing every node before any relationship guarantees that a relationship's
end nodes already exist when it is written, whatever page they came from.
Specs that read the same rows (same env, model, mode and conditions) share
one query per page.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.config import ImportConfig, NodeSpec, RelationSpec, SourceSpec
from neo4jmodels.errors import ConfigError
from neo4jmodels.formatter import Formatter, build_formatter
from neo4jmodels.retry import call_with_retry
from neo4jmodels.sink import SchemaTarget, Sink
from neo4jmodels.source import SourceRegistry, TableReader, build_where
from neo4jmodels.transforms import apply_actions, is_empty, to_neo4j_row

logger = logging.getLogger(__name__)

Phase = Literal["nodes", "relations"]
PHASES: tuple[Phase, ...] = ("nodes", "relations")
Row = dict[str, Any]


@dataclass
class SpecStats:
    name: str
    rows_read: int = 0
    rows_filtered: int = 0
    rows_skipped: int = 0
    written: int = 0
    unmatched: int = 0

    def summary(self) -> str:
        text = (
            f"{self.name}: read={self.rows_read} filtered={self.rows_filtered} "
            f"skipped={self.rows_skipped} written={self.written}"
        )
        if self.unmatched:
            text += f" unmatched={self.unmatched}"
        return text


@dataclass
class Task:
    name: str
    spec: SourceSpec
    formatter: Formatter


@dataclass
class Group:
    id: str
    phase: Phase
    env: str
    model_name: str
    tasks: list[Task] = field(default_factory=list)


class Importer:
    def __init__(
        self,
        config: ImportConfig,
        registry: SourceRegistry,
        sink: Sink,
        checkpoint: Checkpoint | None = None,
        *,
        batch_size: int | None = None,
        retry_attempts: int = 5,
        retry_delay: float = 1.0,
    ) -> None:
        self.config = config
        self.registry = registry
        self.sink = sink
        self.checkpoint = checkpoint or Checkpoint(None, "")
        self.batch_size = batch_size or config.limit
        self.retry_attempts = retry_attempts
        self.retry_delay = retry_delay
        self.stats: dict[str, SpecStats] = {}

    # -- planning ---------------------------------------------------------

    def plan(self, phases: Collection[Phase] = PHASES) -> list[Group]:
        groups: list[Group] = []
        for phase in PHASES:
            if phase not in phases:
                continue
            specs: Sequence[SourceSpec] = self.config.nodes if phase == "nodes" else self.config.relations
            by_source: dict[tuple[str, ...], Group] = {}
            for index, spec in enumerate(specs):
                key = spec.source_key()
                if key not in by_source:
                    by_source[key] = Group(f"{phase}[{index}]", phase, spec.env, spec.model_name)
                    groups.append(by_source[key])
                formatter = build_formatter(spec, self.registry.env(spec.env).formatter_base_model)
                by_source[key].tasks.append(Task(self._task_name(phase, index, spec), spec, formatter))
        return groups

    @staticmethod
    def _task_name(phase: Phase, index: int, spec: SourceSpec) -> str:
        if isinstance(spec, NodeSpec):
            return f"{phase}[{index}] {spec.label}"
        assert isinstance(spec, RelationSpec)
        return f"{phase}[{index}] {spec.relation_name}"

    def schema_targets(self) -> list[SchemaTarget]:
        targets: dict[SchemaTarget, None] = {}
        for node in self.config.nodes:
            if node.map_create_mode == "merge":
                targets[(node.label, tuple(node.key_properties))] = None
        for rel in self.config.relations:
            for key in (rel.start_node_key, rel.end_node_key):
                targets[(key[0], tuple(key[1:]))] = None
        return list(targets)

    def _reader(self, group: Group) -> TableReader:
        model = self.registry.model(group.env, group.model_name)
        first = group.tasks[0].spec
        columns: list[str] | None = []
        for task in group.tasks:
            if task.formatter.source_columns is None or columns is None:
                columns = None
            else:
                columns.extend(c for c in task.formatter.source_columns if c not in columns)
        return TableReader(
            self.registry.engine(group.env),
            model,
            columns,
            build_where(model, first.model_conditions, first.mode),
            self.batch_size,
            self.config.offset,
        )

    # -- running ----------------------------------------------------------

    def run(self, phases: Collection[Phase] = PHASES) -> dict[str, SpecStats]:
        groups = self.plan(phases)
        if groups:
            self.sink.ensure_schema(self.schema_targets(), self.config.schema_mode)
        for group in groups:
            self._run_group(group)
        return self.stats

    def _retry(self, fn: Any, description: str) -> Any:
        return call_with_retry(
            fn, description=description, attempts=self.retry_attempts, base_delay=self.retry_delay
        )

    def _run_group(self, group: Group) -> None:
        state = self.checkpoint.get(group.id)
        if state.get("done"):
            logger.info("%s: already done (checkpoint), skipping", group.id)
            return
        reader = self._reader(group)
        mode = "keyset" if reader.keyset else "offset"
        names = ", ".join(t.name for t in group.tasks)
        logger.info("%s: reading %s (%s pagination) for %s", group.id, group.model_name, mode, names)
        cursor = state.get("cursor")
        while True:
            page, next_cursor = self._retry(lambda c=cursor: reader.fetch(c), f"{group.id} read")
            for task in group.tasks:
                self._process(task, page)
            done = len(page) < self.batch_size
            cursor = next_cursor
            self.checkpoint.update(group.id, cursor=cursor, done=done)
            if done:
                break

    def _process(self, task: Task, page: list[Row]) -> None:
        stats = self.stats.setdefault(task.name, SpecStats(task.name))
        rows = [task.formatter(r) for r in page]
        rows = apply_actions(rows, task.spec.df_action_map)
        rows = [to_neo4j_row(r) for r in rows]
        stats.rows_read += len(page)
        stats.rows_filtered += len(page) - len(rows)
        if not rows:
            return

        spec = task.spec
        if isinstance(spec, NodeSpec):
            key_fields = spec.key_properties if spec.map_create_mode == "merge" else []
        else:
            assert isinstance(spec, RelationSpec)
            key_fields = [*spec.start_key, *spec.end_key]
        missing = [k for k in key_fields if k not in rows[0]]
        if missing:
            raise ConfigError(
                f"{task.name}: key field(s) {missing} are not in the formatted rows; "
                f"available: {sorted(rows[0])}"
            )
        kept = [r for r in rows if not any(is_empty(r[k]) for k in key_fields)]
        skipped = len(rows) - len(kept)
        if skipped:
            logger.warning("%s: skipped %d row(s) with an empty key %s", task.name, skipped, key_fields)
        stats.rows_skipped += skipped

        if isinstance(spec, NodeSpec):
            written = self._retry(lambda: self.sink.write_nodes(spec, kept), f"{task.name} write")
        else:
            written = self._retry(lambda: self.sink.write_relationships(spec, kept), f"{task.name} write")
            unmatched = len(kept) - written
            if unmatched:
                logger.warning(
                    "%s: %d relationship row(s) not written: start or end node not found",
                    task.name,
                    unmatched,
                )
            stats.unmatched += unmatched
        stats.written += written
        logger.info(
            "%s: page of %d row(s), %d written (total %d)", task.name, len(page), written, stats.written
        )
