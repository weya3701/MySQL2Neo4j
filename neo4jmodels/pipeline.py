"""Runs an import: all node specs first, then all relationship specs.

Writing every node before any relationship guarantees that a relationship's
end nodes already exist when it is written, whatever page they came from.
Specs that read the same rows (same env, model, mode and conditions) share
one query per page.

When Neo4j refuses a batch because of the values in some rows, the batch is
split in halves until the bad rows are isolated: the good rows are written
and the bad ones are recorded in the reject log.

With ``workers > 1`` the groups of a phase, and the specs of a page, run in
parallel, except those writing the same target (see :func:`write_targets`),
and the next page is read while the current one is written.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Callable, Collection, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Literal

from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.concurrency import Executor, partition
from neo4jmodels.config import ImportConfig, NodeSpec, RelationSpec, SourceSpec
from neo4jmodels.errors import ConfigError
from neo4jmodels.formatter import Formatter, build_formatter
from neo4jmodels.rejects import RejectLog, describe_error, is_row_error
from neo4jmodels.retry import call_with_retry
from neo4jmodels.sink import SchemaTarget, Sink
from neo4jmodels.source import SourceRegistry, TableReader, build_where
from neo4jmodels.transforms import apply_actions, is_empty, to_neo4j_row

logger = logging.getLogger(__name__)

Phase = Literal["nodes", "relations"]
PHASES: tuple[Phase, ...] = ("nodes", "relations")
Row = dict[str, Any]

#: Isolating stops when this many rows failed one by one and none succeeded:
#: the problem is then the statement or the data model, not a few rows.
SYSTEMIC_THRESHOLD = 10


class SystemicWriteError(Exception):
    """Every row tried failed the same way: not a bad-row problem."""


@dataclass
class SpecStats:
    name: str
    rows_read: int = 0
    rows_filtered: int = 0
    rows_skipped: int = 0
    written: int = 0
    unmatched: int = 0
    rejected: int = 0
    resumed_done: bool = False

    @property
    def problems(self) -> int:
        """Source rows that should be in the graph but were not written."""
        return self.unmatched + self.rejected

    def summary(self) -> str:
        text = (
            f"{self.name}: read={self.rows_read} filtered={self.rows_filtered} "
            f"skipped={self.rows_skipped} written={self.written}"
        )
        if self.unmatched:
            text += f" unmatched={self.unmatched}"
        if self.rejected:
            text += f" rejected={self.rejected}"
        if self.resumed_done:
            text += " (already done in an earlier run)"
        return text


@dataclass
class Task:
    name: str
    spec: SourceSpec
    formatter: Formatter

    def key_fields(self) -> list[str]:
        """Fields that must be non-empty for the row to be written."""
        spec = self.spec
        if isinstance(spec, NodeSpec):
            return spec.key_properties if spec.map_create_mode == "merge" else []
        assert isinstance(spec, RelationSpec)
        return [*spec.start_key, *spec.end_key]


@dataclass
class Group:
    id: str
    phase: Phase
    env: str
    model_name: str
    tasks: list[Task] = field(default_factory=list)


@dataclass
class Prepared:
    rows: list[Row]
    filtered: int
    skipped: int


def prepare(task: Task, page: list[Row], quiet: bool = False) -> Prepared:
    """Format, clean and convert a page for one spec; drop rows with empty keys."""
    rows = [task.formatter(r) for r in page]
    rows = apply_actions(rows, task.spec.df_action_map)
    rows = [to_neo4j_row(r) for r in rows]
    filtered = len(page) - len(rows)
    if not rows:
        return Prepared(rows, filtered, 0)
    key_fields = task.key_fields()
    missing = [k for k in key_fields if k not in rows[0]]
    if missing:
        raise ConfigError(
            f"{task.name}: key field(s) {missing} are not in the formatted rows; available: {sorted(rows[0])}"
        )
    kept = [r for r in rows if not any(is_empty(r[k]) for k in key_fields)]
    skipped = len(rows) - len(kept)
    if skipped and not quiet:
        logger.warning("%s: skipped %d row(s) with an empty key %s", task.name, skipped, key_fields)
    return Prepared(kept, filtered, skipped)


class Planner:
    """Groups specs by source and builds the readers; shared by import and verify."""

    def __init__(
        self,
        config: ImportConfig,
        registry: SourceRegistry,
        batch_size: int | None = None,
        retry_attempts: int = 5,
        retry_delay: float = 1.0,
    ) -> None:
        self.config = config
        self.registry = registry
        self.batch_size = batch_size or config.limit
        self.retry_attempts = retry_attempts
        self.retry_delay = retry_delay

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
                by_source[key].tasks.append(Task(task_name(phase, index, spec), spec, formatter))
        return groups

    def schema_targets(self) -> list[SchemaTarget]:
        targets: dict[SchemaTarget, None] = {}
        for node in self.config.nodes:
            if node.map_create_mode == "merge":
                targets[(node.label, tuple(node.key_properties))] = None
        for rel in self.config.relations:
            for key in (rel.start_node_key, rel.end_node_key):
                targets[(key[0], tuple(key[1:]))] = None
        return list(targets)

    def reader(self, group: Group) -> TableReader:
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

    def retry(self, fn: Callable[[], Any], description: str) -> Any:
        return call_with_retry(
            fn, description=description, attempts=self.retry_attempts, base_delay=self.retry_delay
        )

    def pages(
        self, group: Group, cursor: Any = None, prefetch: bool = False
    ) -> Iterator[tuple[list[Row], Any, bool]]:
        """Yield ``(page, next_cursor, is_last)`` for a group, starting after ``cursor``.

        With ``prefetch`` the next page is read in the background while the
        caller processes the current one.
        """
        reader = self.reader(group)
        mode = "keyset" if reader.keyset else "offset"
        names = ", ".join(t.name for t in group.tasks)
        logger.info("%s: reading %s (%s pagination) for %s", group.id, group.model_name, mode, names)

        def fetch(after: Any) -> tuple[list[Row], Any]:
            result: tuple[list[Row], Any] = self.retry(
                functools.partial(reader.fetch, after), f"{group.id} read"
            )
            return result

        if not prefetch:
            while True:
                page, cursor = fetch(cursor)
                last = len(page) < self.batch_size
                yield page, cursor, last
                if last:
                    return

        with ThreadPoolExecutor(1, thread_name_prefix="m2n-prefetch") as pool:
            pending = pool.submit(fetch, cursor)
            while True:
                page, cursor = pending.result()
                last = len(page) < self.batch_size
                if not last:
                    pending = pool.submit(fetch, cursor)
                try:
                    yield page, cursor, last
                except GeneratorExit:
                    pending.cancel()
                    raise
                if last:
                    return


def write_targets(task: Task, schema_mode: str) -> set[tuple[str, str]]:
    """What a spec writes that another spec must not write at the same time.

    Concurrent ``MERGE`` of the same label and key can create duplicate nodes
    unless a unique constraint exists (``schema_mode: constraint``), so merged
    nodes are serialized per label. Merged relationships are serialized per
    type. ``CREATE`` never conflicts.
    """
    spec = task.spec
    if spec.map_create_mode == "create":
        return set()
    if isinstance(spec, NodeSpec):
        return set() if schema_mode == "constraint" else {("node", spec.label)}
    assert isinstance(spec, RelationSpec)
    return {("relationship", spec.relation_name)}


def task_name(phase: Phase, index: int, spec: SourceSpec) -> str:
    if isinstance(spec, NodeSpec):
        return f"{phase}[{index}] {spec.label}"
    assert isinstance(spec, RelationSpec)
    return f"{phase}[{index}] {spec.relation_name}"


@dataclass
class _Isolation:
    written: int = 0
    ok_calls: int = 0
    rejected: list[tuple[Row, BaseException]] = field(default_factory=list)


class Importer:
    def __init__(
        self,
        config: ImportConfig,
        registry: SourceRegistry,
        sink: Sink,
        checkpoint: Checkpoint | None = None,
        rejects: RejectLog | None = None,
        *,
        batch_size: int | None = None,
        retry_attempts: int = 5,
        retry_delay: float = 1.0,
        workers: int = 1,
    ) -> None:
        self.config = config
        self.planner = Planner(config, registry, batch_size, retry_attempts, retry_delay)
        self.sink = sink
        self.checkpoint = checkpoint or Checkpoint(None, "")
        self.rejects = rejects or RejectLog(None)
        self.workers = workers
        self.executor = Executor(1)
        self.stats: dict[str, SpecStats] = {}

    def _targets(self, task: Task) -> set[tuple[str, str]]:
        return write_targets(task, self.config.schema_mode)

    def run(self, phases: Collection[Phase] = PHASES) -> dict[str, SpecStats]:
        groups = self.planner.plan(phases)
        for group in groups:
            for task in group.tasks:
                self.stats[task.name] = SpecStats(task.name)
        if groups:
            self.sink.ensure_schema(self.planner.schema_targets(), self.config.schema_mode)
        self.executor = Executor(self.workers)
        try:
            for phase in PHASES:
                lanes = partition(
                    [g for g in groups if g.phase == phase],
                    lambda g: {t for task in g.tasks for t in self._targets(task)},
                )
                if self.executor.parallel and lanes:
                    logger.info(
                        "%s: %d group(s) in %d parallel lane(s), %d worker(s)",
                        phase,
                        sum(len(lane) for lane in lanes),
                        len(lanes),
                        self.workers,
                    )
                self.executor.run_lanes(lanes, self._run_group)
        finally:
            self.executor.close()
        return self.stats

    def _run_group(self, group: Group) -> None:
        state = self.checkpoint.get(group.id)
        if state.get("done"):
            logger.info("%s: already done (checkpoint), skipping", group.id)
            for task in group.tasks:
                self.stats[task.name].resumed_done = True
            return
        task_lanes = partition(group.tasks, self._targets)
        pages = self.planner.pages(group, state.get("cursor"), prefetch=self.executor.parallel)
        for page, cursor, last in pages:
            self.executor.check()
            self.executor.run_tasks(task_lanes, functools.partial(self._process, page=page))
            self.checkpoint.update(group.id, cursor=cursor, done=last)

    def _process(self, task: Task, page: list[Row]) -> None:
        stats = self.stats[task.name]
        prepared = prepare(task, page)
        stats.rows_read += len(page)
        stats.rows_filtered += prepared.filtered
        stats.rows_skipped += prepared.skipped
        rows = prepared.rows
        if not rows:
            return

        spec = task.spec
        write: Callable[[list[Row]], int]
        if isinstance(spec, NodeSpec):
            write = functools.partial(self.sink.write_nodes, spec)
        else:
            assert isinstance(spec, RelationSpec)
            write = functools.partial(self.sink.write_relationships, spec)

        iso = _Isolation()
        self._write_isolating(task, rows, write, iso)
        if iso.rejected and iso.ok_calls == 0 and len(rows) > 1:
            raise self._systemic(task, iso)
        for row, exc in iso.rejected:
            stats.rejected += 1
            self.rejects.write(task.name, row, exc)

        sent = len(rows) - len(iso.rejected)
        if isinstance(spec, RelationSpec):
            unmatched = sent - iso.written
            if unmatched:
                logger.warning(
                    "%s: %d relationship row(s) not written: start or end node not found",
                    task.name,
                    unmatched,
                )
            stats.unmatched += unmatched
        stats.written += iso.written
        logger.info(
            "%s: page of %d row(s), %d written (total %d)",
            task.name,
            len(page),
            iso.written,
            stats.written,
        )

    def _write_isolating(
        self, task: Task, rows: list[Row], write: Callable[[list[Row]], int], iso: _Isolation
    ) -> None:
        try:
            written = self.planner.retry(lambda: self._guarded(write, rows), f"{task.name} write")
        except Exception as exc:
            if not is_row_error(exc):
                raise
            if len(rows) == 1:
                iso.rejected.append((rows[0], exc))
                if iso.ok_calls == 0 and len(iso.rejected) >= SYSTEMIC_THRESHOLD:
                    raise self._systemic(task, iso) from exc
                return
            if not iso.rejected and not iso.ok_calls:
                code, _ = describe_error(exc)
                logger.warning("%s: batch of %d refused (%s); isolating bad rows", task.name, len(rows), code)
            mid = len(rows) // 2
            self._write_isolating(task, rows[:mid], write, iso)
            self._write_isolating(task, rows[mid:], write, iso)
            return
        iso.written += written
        iso.ok_calls += 1

    def _guarded(self, write: Callable[[list[Row]], int], rows: list[Row]) -> int:
        with self.executor.slot():
            return write(rows)

    @staticmethod
    def _systemic(task: Task, iso: _Isolation) -> SystemicWriteError:
        code, message = describe_error(iso.rejected[0][1])
        return SystemicWriteError(
            f"{task.name}: {len(iso.rejected)} row(s) failed one by one and none succeeded "
            f"({code}: {message}); this looks like a configuration or data-model problem, not bad rows"
        )
