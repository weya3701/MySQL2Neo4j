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

Groups with ``incremental`` read only a window of changed rows. Every
window's upper end is taken when the run starts, relationships first, so
that a relationship row is never read in a run that misses its nodes.
Rows matching ``delete_when`` are deleted from the graph instead of written.

``deduplicates`` keeps the last row of a key in the whole source, not only
in the page. When page-by-page processing would not give the same result
(see :meth:`Task.needs_global_dedup`), a group's source is scanned once
first to find the last row of every key.
"""

from __future__ import annotations

import functools
import json
import logging
from collections.abc import Callable, Collection, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Literal

from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.concurrency import Executor, partition
from neo4jmodels.config import ImportConfig, Incremental, NodeSpec, RelationSpec, SourceSpec
from neo4jmodels.errors import ConfigError
from neo4jmodels.formatter import Formatter, build_formatter
from neo4jmodels.rejects import RejectLog, describe_error, is_row_error
from neo4jmodels.retry import call_with_retry
from neo4jmodels.sink import NodeTarget, RelTarget, SchemaTarget, Sink
from neo4jmodels.source import (
    SourceRegistry,
    TableReader,
    build_where,
    max_value,
    primary_key_attrs,
    window_where,
)
from neo4jmodels.state import WatermarkStore, lower_bound
from neo4jmodels.transforms import (
    PK_FIELD,
    _hashable,
    apply_actions,
    dedup_key,
    is_empty,
    to_neo4j_row,
    to_neo4j_value,
)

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
    deleted: int = 0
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
        if self.deleted:
            text += f" deleted={self.deleted}"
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
    pk_attrs: list[str] = field(default_factory=list)
    #: ``deduplicates`` key -> primary key of its last row in the source (``Planner.index_duplicates``).
    latest: dict[tuple[Any, ...], Any] | None = None

    def pk(self, source_row: Row) -> Any:
        if len(self.pk_attrs) == 1:
            return source_row[self.pk_attrs[0]]
        return tuple(source_row[a] for a in self.pk_attrs)

    def needs_global_dedup(self) -> bool:
        """Whether page-by-page deduplication would differ from deduplicating the whole source.

        It does not when duplicates write the same node or relationship (the
        key is part of ``deduplicates``): the later page then overwrites the
        earlier one. It does with ``create``, when the key is not part of
        ``deduplicates`` (an earlier duplicate would write another item), and
        when ``remove_empty_rows`` comes after ``deduplicates`` (the last row
        may be removed, leaving the earlier one written).
        """
        actions = self.spec.df_action_map
        if not actions.deduplicates:
            return False
        if self.spec.map_create_mode == "create" or not set(self.key_fields()) <= set(actions.deduplicates):
            return True
        order = actions.order
        return "remove_empty_rows" in order[order.index("deduplicates") + 1 :]

    def key_fields(self) -> list[str]:
        """Fields that must be non-empty for the row to be written."""
        spec = self.spec
        if isinstance(spec, NodeSpec):
            return spec.key_properties if spec.map_create_mode == "merge" else []
        assert isinstance(spec, RelationSpec)
        return [*spec.start_key, *spec.end_key]

    def is_deleted(self, source_row: Row) -> bool:
        conditions = self.spec.delete_when
        return bool(conditions) and all(c.matches(source_row) for c in conditions)

    def delete_keys(self, rows: list[Row]) -> list[list[Any]]:
        assert isinstance(self.spec, NodeSpec)
        return [[r[k] for k in self.spec.key_properties] for r in rows]

    def delete_pairs(self, rows: list[Row]) -> list[tuple[list[Any], list[Any]]]:
        assert isinstance(self.spec, RelationSpec)
        return [([r[k] for k in self.spec.start_key], [r[k] for k in self.spec.end_key]) for r in rows]


@dataclass
class Group:
    id: str
    phase: Phase
    env: str
    model_name: str
    tasks: list[Task] = field(default_factory=list)
    incremental: Incremental | None = None
    #: Identifies the group's query across runs (for watermarks).
    state_key: str = ""


@dataclass
class Prepared:
    rows: list[Row]
    filtered: int
    skipped: int
    #: Rows matching ``delete_when`` (key fields only), at most one per key.
    deletes: list[Row] = field(default_factory=list)


def _check_key_fields(task: Task, row: Row, key_fields: list[str]) -> None:
    missing = [k for k in key_fields if k not in row]
    if missing:
        raise ConfigError(
            f"{task.name}: key field(s) {missing} are not in the formatted rows; available: {sorted(row)}"
        )


def prepare(task: Task, page: list[Row], quiet: bool = False) -> Prepared:
    """Format, clean and convert a page for one spec; drop rows with empty keys.

    Rows matching ``delete_when`` skip ``df_action_map`` and become deletes.
    When a page has both kinds of row for the same key, the last row wins.
    """
    formatted = [task.formatter(r) for r in page]
    flags = [task.is_deleted(r) for r in page]
    upserts = [f for f, deleted in zip(formatted, flags, strict=True) if not deleted]
    if task.latest is not None:
        rows_in = zip(formatted, page, flags, strict=True)
        upserts = [{**f, PK_FIELD: task.pk(r)} for f, r, deleted in rows_in if not deleted]
    rows = apply_actions(upserts, task.spec.df_action_map, latest=task.latest)
    if task.latest is not None:
        for r in rows:
            del r[PK_FIELD]
    rows = [to_neo4j_row(r) for r in rows]
    filtered = len(upserts) - len(rows)
    key_fields = task.key_fields()
    if rows:
        _check_key_fields(task, rows[0], key_fields)
    kept = [r for r in rows if not any(is_empty(r[k]) for k in key_fields)]
    skipped = len(rows) - len(kept)

    deletes: list[Row] = []
    if any(flags):
        _check_key_fields(task, formatted[flags.index(True)], key_fields)

        def key(row: Row) -> tuple[Any, ...]:
            return tuple(_hashable(to_neo4j_value(row.get(k))) for k in key_fields)

        last = {key(f): deleted for f, deleted in zip(formatted, flags, strict=True)}
        kept = [r for r in kept if not last[key(r)]]
        unique: dict[tuple[Any, ...], Row] = {}
        for f, deleted in zip(formatted, flags, strict=True):
            if deleted and last[key(f)]:
                unique[key(f)] = {k: to_neo4j_value(f[k]) for k in key_fields}
        deletes = [r for r in unique.values() if not any(is_empty(r[k]) for k in key_fields)]
        skipped += len(unique) - len(deletes)

    if skipped and not quiet:
        logger.warning("%s: skipped %d row(s) with an empty key %s", task.name, skipped, key_fields)
    return Prepared(kept, filtered, skipped, deletes)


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
                    column = spec.incremental.column if spec.incremental else None
                    state_key = json.dumps([phase, *key[:4], column], ensure_ascii=False)
                    group = Group(
                        f"{phase}[{index}]", phase, spec.env, spec.model_name, [], spec.incremental, state_key
                    )
                    by_source[key] = group
                    groups.append(group)
                formatter = build_formatter(spec, self.registry.env(spec.env).formatter_base_model)
                pk_attrs = primary_key_attrs(self.registry.model(spec.env, spec.model_name))
                by_source[key].tasks.append(Task(task_name(phase, index, spec), spec, formatter, pk_attrs))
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

    def _where(self, group: Group) -> Any:
        model = self.registry.model(group.env, group.model_name)
        first = group.tasks[0].spec
        return model, build_where(model, first.model_conditions, first.mode)

    def reader(self, group: Group, window: dict[str, Any] | None = None) -> TableReader:
        """``window``: ``{"low": ..., "high": ...}`` on ``incremental.column`` (no ``low``: a full read)."""
        model, where = self._where(group)
        columns: list[str] | None = []
        for task in group.tasks:
            if task.formatter.source_columns is None or columns is None:
                columns = None
            else:
                columns.extend(c for c in task.formatter.source_columns if c not in columns)
        if columns is not None:
            for task in group.tasks:
                columns.extend(c.attr for c in task.spec.delete_when if c.attr not in columns)
        if window is not None and window["high"] is not None:
            assert group.incremental is not None
            where = window_where(model, group.incremental.column, where, window["low"], window["high"])
        return TableReader(
            self.registry.engine(group.env), model, columns, where, self.batch_size, self.config.offset
        )

    def window_high(self, group: Group) -> Any:
        """The current maximum of the group's ``incremental.column`` (``None``: no rows)."""
        assert group.incremental is not None
        model, where = self._where(group)
        engine = self.registry.engine(group.env)
        column = group.incremental.column
        return self.retry(lambda: max_value(engine, model, column, where), f"{group.id} watermark")

    def index_duplicates(self, group: Group) -> None:
        """Set ``task.latest`` for the group's tasks that need source-wide deduplication.

        Reads the whole source once (no incremental window: the last row of a
        key may be outside it) and runs each such task up to ``deduplicates``.
        Memory: one entry per distinct key.
        """
        tasks = [t for t in group.tasks if t.needs_global_dedup()]
        if not tasks:
            return
        latest: dict[str, dict[tuple[Any, ...], Any]] = {t.name: {} for t in tasks}
        rows_seen = 0
        for page, _, _ in self.pages(group, prefetch=False):
            rows_seen += len(page)
            for task in tasks:
                table = latest[task.name]
                live = [({**task.formatter(r), PK_FIELD: task.pk(r)}) for r in page if not task.is_deleted(r)]
                actions = task.spec.df_action_map
                for row in apply_actions(live, actions, stop_before="deduplicates"):
                    table[dedup_key(row, actions.deduplicates)] = row[PK_FIELD]
        for task in tasks:
            task.latest = latest[task.name]
            logger.info(
                "%s: deduplicating across pages: %d distinct key(s) in %d row(s)",
                task.name,
                len(task.latest),
                rows_seen,
            )

    def retry(self, fn: Callable[[], Any], description: str) -> Any:
        return call_with_retry(
            fn, description=description, attempts=self.retry_attempts, base_delay=self.retry_delay
        )

    def pages(
        self,
        group: Group,
        cursor: Any = None,
        prefetch: bool = False,
        window: dict[str, Any] | None = None,
    ) -> Iterator[tuple[list[Row], Any, bool]]:
        """Yield ``(page, next_cursor, is_last)`` for a group, starting after ``cursor``.

        With ``prefetch`` the next page is read in the background while the
        caller processes the current one.
        """
        reader = self.reader(group, window)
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
        # DETACH DELETE and MERGE on the same nodes deadlock even under a constraint.
        return set() if schema_mode == "constraint" and not spec.delete_when else {("node", spec.label)}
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
        watermarks: WatermarkStore | None = None,
        full: bool = False,
    ) -> None:
        self.config = config
        self.planner = Planner(config, registry, batch_size, retry_attempts, retry_delay)
        self.sink = sink
        self.checkpoint = checkpoint or Checkpoint(None, "")
        self.rejects = rejects or RejectLog(None)
        self.workers = workers
        self.watermarks = watermarks or WatermarkStore(None)
        self.full = full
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
        # Relationship windows first: a relationship row in its window was committed
        # before that window was fixed, so its nodes' rows are inside the node windows.
        for group in reversed(groups):
            self._open_window(group)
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

    def _open_window(self, group: Group) -> None:
        """Fix the rows an incremental group reads in this run (kept in the checkpoint for --resume)."""
        if group.incremental is None:
            return
        state = self.checkpoint.get(group.id)
        if state.get("done") or "window" in state:
            return
        watermark = None if self.full else self.watermarks.get(group.state_key)
        high = self.planner.window_high(group)
        low = lower_bound(watermark, group.incremental.lookback)
        column = group.incremental.column
        if high is None:
            logger.info("%s: %s has no %s values; nothing to read", group.id, group.model_name, column)
        elif low is None:
            reason = "--full" if self.full else "no watermark yet"
            logger.info("%s: full read (%s); new watermark %s=%s", group.id, reason, column, high)
        else:
            logger.info("%s: incremental read %s from %s to %s", group.id, column, low, high)
        self.checkpoint.update(group.id, window={"low": low, "high": high})

    def _run_group(self, group: Group) -> None:
        state = self.checkpoint.get(group.id)
        if state.get("done"):
            logger.info("%s: already done (checkpoint), skipping", group.id)
            for task in group.tasks:
                self.stats[task.name].resumed_done = True
            return
        window = state.get("window")
        if window is not None and window["high"] is None:
            self.checkpoint.update(group.id, done=True)
            return
        self.planner.index_duplicates(group)
        task_lanes = partition(group.tasks, self._targets)
        pages = self.planner.pages(group, state.get("cursor"), prefetch=self.executor.parallel, window=window)
        for page, cursor, last in pages:
            self.executor.check()
            self.executor.run_tasks(task_lanes, functools.partial(self._process, page=page))
            self.checkpoint.update(group.id, cursor=cursor, done=last)
        if window is not None:
            self.watermarks.advance(group.state_key, window["high"], [t.name for t in group.tasks])

    def _process(self, task: Task, page: list[Row]) -> None:
        stats = self.stats[task.name]
        prepared = prepare(task, page)
        stats.rows_read += len(page)
        stats.rows_filtered += prepared.filtered
        stats.rows_skipped += prepared.skipped
        if prepared.deletes:
            self._delete(task, prepared.deletes)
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

        iso = self._isolate(task, rows, write)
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

    def _delete(self, task: Task, rows: list[Row]) -> None:
        spec = task.spec
        delete: Callable[[list[Row]], int]
        if isinstance(spec, NodeSpec):
            target = NodeTarget.of(spec)
            delete = lambda rs: self.sink.delete_nodes(target, task.delete_keys(rs))  # noqa: E731
        else:
            assert isinstance(spec, RelationSpec)
            rel_target = RelTarget.of(spec)
            delete = lambda rs: self.sink.delete_relationships(rel_target, task.delete_pairs(rs))  # noqa: E731
        iso = self._isolate(task, rows, delete)
        self.stats[task.name].deleted += iso.written
        logger.info(
            "%s: %d row(s) marked deleted, %d removed from the graph", task.name, len(rows), iso.written
        )

    def _isolate(self, task: Task, rows: list[Row], write: Callable[[list[Row]], int]) -> _Isolation:
        """Write ``rows``, isolating and logging the rows Neo4j refuses."""
        iso = _Isolation()
        self._write_isolating(task, rows, write, iso)
        if iso.rejected and iso.ok_calls == 0 and len(rows) > 1:
            raise self._systemic(task, iso)
        for row, exc in iso.rejected:
            self.stats[task.name].rejected += 1
            self.rejects.write(task.name, row, exc)
        return iso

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
