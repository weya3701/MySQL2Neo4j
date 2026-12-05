"""Incremental sync (watermarks), soft deletes (delete_when) and the deletion sweep."""

import datetime as dt
import json
from decimal import Decimal

import pytest
from sqlalchemy import create_engine, delete, insert, update

from examples.sql_models import DemoUser
from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.config import Condition, parse_config
from neo4jmodels.errors import ConfigError
from neo4jmodels.pipeline import Importer, Planner, prepare
from neo4jmodels.state import WatermarkStore, lower_bound
from neo4jmodels.sync import DeleteSweeper
from neo4jmodels.verify import Verifier, VerifyReport
from tests.conftest import FakeGraph

BASE = dt.datetime(2026, 1, 1, 12, 0)

NODE = {
    "model_name": "DemoUser",
    "formatter_conf": {"attrs": {"idcode": "code", "fullname": "name"}},
    "merge_keys": ["C", "code"],
}
INCREMENTAL = {"incremental": {"column": "updated_at"}}
SOFT_DELETE = {"delete_when": [{"attr": "is_deleted", "value": True}]}
REL = {
    "model_name": "DemoUser",
    "relation_name": "NAMED",
    "formatter_conf": {"attrs": {"idcode": "code", "name": "short"}},
    "start_key": "code",
    "end_key": "short",
    "start_node_key": ["C", "code"],
    "end_node_key": ["N", "short"],
}
NAME_NODE = {
    "model_name": "DemoUser",
    "formatter_conf": {"attrs": {"name": "short"}},
    "merge_keys": ["N", "short"],
}


def _config(nodes=(), relations=()):
    return parse_config({"nodes": list(nodes), "relations": list(relations)})


@pytest.fixture
def db(sqlite_env):
    """The demo table with ``updated_at = BASE + id minutes``."""
    engine = create_engine(f"sqlite:///{sqlite_env.db}")
    with engine.begin() as conn:
        for i in range(1, 7):
            stamp = BASE + dt.timedelta(minutes=i)
            conn.execute(update(DemoUser).where(DemoUser.id == i).values(updated_at=stamp))
    yield engine
    engine.dispose()


def _set(engine, id_, minutes, **values):
    with engine.begin() as conn:
        conn.execute(
            update(DemoUser)
            .where(DemoUser.id == id_)
            .values(updated_at=BASE + dt.timedelta(minutes=minutes), **values)
        )


def _run(config, registry, sink, store, **kw):
    kw.setdefault("retry_delay", 0)
    kw.setdefault("batch_size", 100)
    stats = Importer(config, registry, sink, watermarks=store, **kw).run()
    return {name.split(" ")[0]: s for name, s in stats.items()}


# -- config ---------------------------------------------------------------------


@pytest.mark.parametrize("extra", [INCREMENTAL, SOFT_DELETE, {"hard_deletes": True}])
def test_sync_options_need_merge_mode(extra):
    with pytest.raises(ConfigError, match="needs map_create_mode: merge"):
        _config([{**NODE, **extra, "map_create_mode": "create"}])


def test_hard_deletes_must_cover_every_spec_of_a_target():
    with pytest.raises(ConfigError, match="set hard_deletes on all specs"):
        _config([{**NODE, "hard_deletes": True}, NODE])
    with pytest.raises(ConfigError, match="the same key"):
        _config([{**NODE, "hard_deletes": True}, {**NODE, "merge_keys": ["C", "name"], "hard_deletes": True}])
    with pytest.raises(ConfigError, match="type 'NAMED'"):
        _config(relations=[{**REL, "hard_deletes": True}, REL])
    _config([{**NODE, "hard_deletes": True}, {**NODE, "hard_deletes": True}])


def test_condition_matches_source_rows():
    assert Condition(attr="d", value=1).matches({"d": True})
    assert not Condition(attr="d", value=1).matches({"d": 0})
    assert Condition(attr="d", operation="ne", value=1).matches({"d": None})
    assert not Condition(attr="d", operation="gt", value=1).matches({"d": None})
    assert not Condition(attr="d", operation="gt", value=1).matches({"d": "x"})
    assert Condition(attr="s", operation="in", value=["a", "b"]).matches({"s": "b"})


def test_lower_bound_in_the_column_type():
    assert lower_bound(BASE, 90) == BASE - dt.timedelta(seconds=90)
    assert lower_bound(dt.date(2026, 1, 2), 86400) == dt.date(2026, 1, 1)
    assert lower_bound(100, 5) == 95
    assert lower_bound(Decimal("10.5"), 0.5) == Decimal("10.0")
    assert lower_bound("v9", 0) == "v9" and lower_bound(None, 5) is None
    with pytest.raises(ConfigError, match="lookback"):
        lower_bound("v9", 1)


def test_watermark_store_roundtrip(tmp_path):
    path = tmp_path / "state" / "x.sync.json"
    WatermarkStore(path).advance("k", BASE, ["nodes[0] C"])
    assert WatermarkStore(path).get("k") == BASE
    WatermarkStore(path, persist=False).advance("k", BASE + dt.timedelta(1), [])
    assert WatermarkStore(path).get("k") == BASE


# -- incremental ------------------------------------------------------------------


def test_first_run_is_full_then_only_changed_rows_are_read(db, registry, sink, tmp_path):
    config = _config([{**NODE, **INCREMENTAL}])
    path = tmp_path / "sync.json"
    assert _run(config, registry, sink, WatermarkStore(path))["nodes[0]"].rows_read == 6
    [saved] = json.loads(path.read_text("utf-8"))["groups"].values()
    assert saved["watermark"] == {"__datetime__": "2026-01-01T12:06:00"}

    _set(db, 2, 10, fullname="李美麗-改")
    stats = _run(config, registry, sink, WatermarkStore(path))["nodes[0]"]
    # Row 6 sits on the watermark (the window includes it); row 2 changed.
    assert (stats.rows_read, stats.written) == (2, 2)
    assert sink.nodes["C"][("C002",)]["name"] == "李美麗-改"

    assert _run(config, registry, sink, WatermarkStore(path))["nodes[0]"].rows_read == 1
    assert _run(config, registry, sink, WatermarkStore(path), full=True)["nodes[0]"].rows_read == 6


def test_rows_without_a_timestamp_are_read_only_by_full_reads(db, registry, sink, tmp_path):
    config = _config([{**NODE, **INCREMENTAL}])
    store = WatermarkStore(tmp_path / "sync.json")
    with db.begin() as conn:
        conn.execute(update(DemoUser).where(DemoUser.id == 1).values(updated_at=None))
    assert _run(config, registry, sink, store)["nodes[0]"].rows_read == 6
    assert _run(config, registry, sink, store)["nodes[0]"].rows_read == 1
    assert _run(config, registry, sink, store, full=True)["nodes[0]"].rows_read == 6


def test_lookback_widens_the_window_without_resetting_it(db, registry, sink, tmp_path):
    path = tmp_path / "sync.json"
    _run(_config([{**NODE, **INCREMENTAL}]), registry, sink, WatermarkStore(path))
    config = _config([{**NODE, "incremental": {"column": "updated_at", "lookback": 150}}])
    # From 12:06 - 150 s = 12:03:30: rows 4, 5 and 6.
    assert _run(config, registry, sink, WatermarkStore(path))["nodes[0]"].rows_read == 3


def test_no_rows_reads_nothing_and_keeps_no_watermark(db, registry, sink, tmp_path):
    cond = {"model_conditions": [{"attr": "id", "operation": "gt", "value": 100}]}
    store = WatermarkStore(tmp_path / "sync.json")
    stats = _run(_config([{**NODE, **INCREMENTAL, **cond}]), registry, sink, store)
    assert stats["nodes[0]"].rows_read == 0 and store.groups == {}


def test_resume_keeps_the_window_of_the_interrupted_run(db, registry, sink, tmp_path):
    config = _config([{**NODE, **INCREMENTAL}])
    path, cp_path = tmp_path / "sync.json", tmp_path / "cp.json"
    _run(config, registry, sink, WatermarkStore(path))

    _set(db, 2, 10)
    sink.fail_next = [RuntimeError("boom")]
    with pytest.raises(RuntimeError):
        _run(config, registry, sink, WatermarkStore(path), checkpoint=Checkpoint.open(cp_path, "h", False))
    assert WatermarkStore(path).get(Planner(config, registry).plan()[0].state_key) == BASE + dt.timedelta(
        minutes=6
    )

    with db.begin() as conn:
        conn.execute(insert(DemoUser).values(idcode="C007", fullname="新", updated_at=BASE + dt.timedelta(1)))
    resumed = Checkpoint.open(cp_path, "h", resume=True)
    assert _run(config, registry, sink, WatermarkStore(path), checkpoint=resumed)["nodes[0]"].rows_read == 2
    assert ("C007",) not in sink.nodes["C"]
    # The next run starts at the interrupted run's upper bound (12:10) and finds C007.
    assert _run(config, registry, sink, WatermarkStore(path))["nodes[0]"].rows_read == 2
    assert ("C007",) in sink.nodes["C"]


def test_relationship_windows_are_fixed_before_node_windows(db, registry, sink, tmp_path):
    """A row committed while the windows are taken is read for its nodes no later than for its
    relationships, so the relationship never misses its nodes."""
    config = _config([{**NODE, **INCREMENTAL}, {**NAME_NODE, **INCREMENTAL}], [{**REL, **INCREMENTAL}])
    store = WatermarkStore(tmp_path / "sync.json")
    importer = Importer(config, registry, sink, watermarks=store, retry_delay=0)
    original = importer._open_window
    opened = []

    def open_and_insert(group):
        original(group)
        opened.append(group.id)
        if len(opened) == 1:  # between two windows: a new row arrives
            with db.begin() as conn:
                new = {"idcode": "C9", "name": "九", "updated_at": BASE + dt.timedelta(1)}
                conn.execute(insert(DemoUser).values(**new))

    importer._open_window = open_and_insert
    stats = importer.run()
    assert opened == ["relations[0]", "nodes[0]"]  # both node specs share one group
    assert all(s.unmatched == 0 for s in stats.values())
    assert ("C9",) in sink.nodes["C"] and (("C9",), ("九",)) not in sink.rels["NAMED"]

    stats = _run(config, registry, sink, store)
    assert all(s.unmatched == 0 for s in stats.values())
    assert (("C9",), ("九",)) in sink.rels["NAMED"]


# -- soft deletes -----------------------------------------------------------------


def test_soft_deleted_rows_are_removed_from_the_graph(db, registry, sink, tmp_path):
    config = _config([{**NODE, **INCREMENTAL, **SOFT_DELETE}])
    store = WatermarkStore(tmp_path / "sync.json")
    _run(config, registry, sink, store)
    assert ("C001",) in sink.nodes["C"]

    _set(db, 1, 10, is_deleted=True)
    stats = _run(config, registry, sink, store)["nodes[0]"]
    assert ("C001",) not in sink.nodes["C"]
    assert (stats.rows_read, stats.written, stats.deleted) == (2, 1, 1)
    assert "deleted=1" in stats.summary()


def test_last_row_of_a_key_wins_within_a_page(registry):
    task = Planner(_config([{**NODE, **SOFT_DELETE}]), registry).plan()[0].tasks[0]
    page = [
        {"idcode": "A", "fullname": "a", "is_deleted": False},
        {"idcode": "A", "fullname": "a", "is_deleted": True},
        {"idcode": "B", "fullname": "b", "is_deleted": True},
        {"idcode": "B", "fullname": "b2", "is_deleted": False},
        {"idcode": None, "fullname": "x", "is_deleted": True},
    ]
    prepared = prepare(task, page)
    assert prepared.deletes == [{"code": "A"}]
    assert prepared.rows == [{"code": "B", "name": "b2"}]
    assert prepared.skipped == 1


def test_deleted_rows_skip_df_actions(registry):
    spec = {**NODE, **SOFT_DELETE, "df_action_map": {"remove_empty_rows": ["name"]}}
    task = Planner(_config([spec]), registry).plan()[0].tasks[0]
    prepared = prepare(task, [{"idcode": "A", "fullname": None, "is_deleted": True}])
    assert prepared.deletes == [{"code": "A"}] and prepared.filtered == 0


def test_soft_deleted_relationships(db, registry, sink, tmp_path):
    config = _config([NODE, NAME_NODE], [{**REL, **SOFT_DELETE}])
    _run(config, registry, sink, None)
    assert (("C001",), ("小明",)) in sink.rels["NAMED"]
    _set(db, 1, 10, is_deleted=True)
    stats = _run(config, registry, sink, None)
    assert (("C001",), ("小明",)) not in sink.rels["NAMED"]
    assert stats["relations[0]"].deleted == 1
    assert ("C001",) in sink.nodes["C"]  # the node spec has no delete_when


def test_verify_reports_undeleted_rows(db, registry, sink, tmp_path):
    _run(_config([NODE]), registry, sink, None)
    _set(db, 1, 10, is_deleted=True)
    config = _config([{**NODE, **SOFT_DELETE}])
    report = tmp_path / "verify.jsonl"

    def verify():
        rep = VerifyReport(report)
        stats = Verifier(config, registry, FakeGraph(sink), rep, retry_delay=0).run()
        rep.close()
        return next(iter(stats.values()))

    stats = verify()
    assert stats.undeleted == 1 and stats.problems == 1 and "undeleted=1" in stats.summary()
    issue = json.loads(report.read_text("utf-8"))
    assert issue["kind"] == "undeleted" and issue["key"] == ["C001"]

    _run(config, registry, sink, None)
    assert verify().problems == 0


# -- hard deletes -----------------------------------------------------------------


def _delete_rows(db, *ids):
    with db.begin() as conn:
        conn.execute(delete(DemoUser).where(DemoUser.id.in_(ids)))


def test_sweep_deletes_nodes_the_source_no_longer_has(db, registry, sink, tmp_path):
    config = _config([{**NODE, "hard_deletes": True}])
    _run(config, registry, sink, None)
    _delete_rows(db, 1)
    log = VerifyReport(tmp_path / "deletes.jsonl")
    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, log, retry_delay=0).run()
    log.close()
    assert ("C001",) not in sink.nodes["C"] and len(sink.nodes["C"]) == 4
    assert (result.source_keys, result.graph_keys, result.stale, result.deleted) == (4, 5, 1, 1)
    record = json.loads((tmp_path / "deletes.jsonl").read_text("utf-8"))
    assert record["action"] == "deleted" and record["key"] == {"code": "C001"}


def test_sweep_counts_soft_deleted_and_filtered_rows_as_gone(db, registry, sink, tmp_path):
    config = _config([{**NODE, **SOFT_DELETE, "hard_deletes": True}])
    _run(config, registry, sink, None)
    _set(db, 2, 10, is_deleted=True)  # not imported again, but the sweep sees it gone
    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, retry_delay=0).run()
    assert result.deleted == 1 and ("C002",) not in sink.nodes["C"]


def test_sweep_refuses_to_delete_too_much(db, registry, sink, tmp_path):
    config = _config([{**NODE, "hard_deletes": True}])
    _run(config, registry, sink, None)
    _delete_rows(db, 1, 2, 3, 4)  # C001, C002 and C003: 3 of 5
    log = VerifyReport(tmp_path / "deletes.jsonl")
    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, log, retry_delay=0).run()
    log.close()
    assert result.refused and "--max-delete-ratio 0.5" in result.refused
    assert len(sink.nodes["C"]) == 5 and sink.deleted == []
    assert json.loads((tmp_path / "deletes.jsonl").read_text("utf-8"))["action"] == "refused"

    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, retry_delay=0, max_ratio=0.6).run()
    assert result.deleted == 3


def test_sweep_refuses_when_the_source_is_empty(db, registry, sink):
    config = _config([{**NODE, "hard_deletes": True}])
    _run(config, registry, sink, None)
    _delete_rows(db, 1, 2, 3, 4, 5, 6)
    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, retry_delay=0, max_ratio=1).run()
    assert "no rows" in result.refused and len(sink.nodes["C"]) == 5


def test_sweep_dry_run_only_reports(db, registry, sink, tmp_path):
    config = _config([{**NODE, "hard_deletes": True}])
    _run(config, registry, sink, None)
    _delete_rows(db, 1)
    log = VerifyReport(tmp_path / "deletes.jsonl")
    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, log, retry_delay=0, apply=False).run()
    log.close()
    assert (result.stale, result.deleted) == (1, 0) and len(sink.nodes["C"]) == 5
    assert json.loads((tmp_path / "deletes.jsonl").read_text("utf-8"))["action"] == "would_delete"


def test_sweep_relationships_before_nodes(db, registry, sink):
    config = _config([NODE, {**NAME_NODE, "hard_deletes": True}], [{**REL, "hard_deletes": True}])
    _run(config, registry, sink, None)
    _set(db, 1, 10, name="小明二")  # the relationship C001 -> 小明 is gone from the source
    _run(config, registry, sink, None)
    results = DeleteSweeper(config, registry, FakeGraph(sink), sink, retry_delay=0).run()
    assert [r.target for r in results] == ["(:C)-[:NAMED]->(:N)", "(:N {short})"]
    assert (("C001",), ("小明",)) not in sink.rels["NAMED"]
    assert ("小明",) not in sink.nodes["N"] and ("小明二",) in sink.nodes["N"]
    assert sink.deleted == [("NAMED", (("C001",), ("小明",))), ("N", ("小明",))]
