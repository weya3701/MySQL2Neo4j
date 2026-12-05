"""deduplicates keeps the last row of a key in the whole source, not only in its page."""

import datetime as dt

import pytest
from sqlalchemy import create_engine, insert, update

from examples.sql_models import DemoUser
from neo4jmodels.config import parse_config
from neo4jmodels.pipeline import Importer, Planner
from neo4jmodels.state import WatermarkStore
from neo4jmodels.sync import DeleteSweeper
from neo4jmodels.transforms import PK_FIELD, deduplicates, filter_column
from neo4jmodels.verify import Verifier
from tests.conftest import FakeGraph

# Deduplicate on the customer code, but merge on the name: an earlier
# duplicate on another page would otherwise create a second node.
BY_CODE = {
    "model_name": "DemoUser",
    "formatter_conf": {"attrs": {"idcode": "code", "fullname": "name", "age": "age"}},
    "df_action_map": {"deduplicates": ["code"]},
    "merge_keys": ["C", "name"],
}


def _config(*nodes):
    return parse_config({"nodes": list(nodes)})


def _run(config, registry, sink, **kw):
    kw.setdefault("batch_size", 2)
    stats = Importer(config, registry, sink, retry_delay=0, **kw).run()
    return next(iter(stats.values()))


@pytest.fixture
def db(sqlite_env):
    engine = create_engine(f"sqlite:///{sqlite_env.db}")
    yield engine
    engine.dispose()


def _add(db, **values):
    with db.begin() as conn:
        conn.execute(insert(DemoUser).values(**values))


def test_needs_global_dedup(registry):
    def needs(**spec):
        task = Planner(_config({**BY_CODE, **spec}), registry).plan()[0].tasks[0]
        return task.needs_global_dedup()

    assert needs()  # key (name) not in deduplicates
    assert not needs(merge_keys=["C", "code"])  # same key: the later page overwrites
    assert not needs(df_action_map={})
    assert needs(merge_keys=["C", "code"], map_create_mode="create")
    actions = {"deduplicates": ["code"], "remove_empty_rows": ["age"]}
    assert needs(merge_keys=["C", "code"], df_action_map=actions)
    actions = {"remove_empty_rows": ["age"], "deduplicates": ["code"]}
    assert not needs(merge_keys=["C", "code"], df_action_map=actions)


def test_deduplicates_with_latest():
    rows = [{"k": k, PK_FIELD: pk} for k, pk in [("a", 1), ("b", 2), ("a", 3), ("c", 9)]]
    # "b" has a later row elsewhere; "c" is newer than the index (kept); "a": last in the page wins.
    kept = deduplicates(rows, ["k"], {("a",): 3, ("b",): 5, ("c",): 4})
    assert [r[PK_FIELD] for r in kept] == [3, 9]
    assert filter_column([{"k": 1, "x": 2, PK_FIELD: 7}], ["k"]) == [{"k": 1, PK_FIELD: 7}]


def test_a_later_duplicate_on_another_page_wins(db, registry, sink):
    _add(db, idcode="C001", fullname="王小明改", age=31)  # id 7, last page
    stats = _run(_config(BY_CODE), registry, sink)
    names = set(sink.nodes["C"])
    assert ("王小明改",) in names and ("王小明",) not in names
    # C003 (陳大文 41 / 42) and C001 (王小明 / 王小明改) each lose one row; C004 has no name.
    assert (stats.rows_read, stats.rows_filtered, stats.rows_skipped, stats.written) == (7, 2, 1, 4)
    assert sink.nodes["C"][("陳大文",)]["age"] == 42
    assert all(PK_FIELD not in r for _, _, rows in sink.events for r in rows)


def test_dedup_scan_is_skipped_when_not_needed(registry, sink):
    _run(_config({**BY_CODE, "merge_keys": ["C", "code"]}), registry, sink, batch_size=4)
    assert registry.selects == 2  # only the import's two pages


def test_last_row_removed_after_dedup_leaves_nothing(db, registry, sink):
    _add(db, idcode="C001", fullname="王小明", age=None)
    actions = {"deduplicates": ["code"], "remove_empty_rows": ["age"]}
    _run(_config({**BY_CODE, "merge_keys": ["C", "code"], "df_action_map": actions}), registry, sink)
    assert ("C001",) not in sink.nodes["C"]
    assert ("C002",) in sink.nodes["C"]


def test_create_mode_creates_each_key_once(db, registry, sink):
    _add(db, idcode="C001", fullname="王小明改", age=31)
    _run(_config({**BY_CODE, "map_create_mode": "create"}), registry, sink)
    created = [r["code"] for _, _, rows in sink.events for r in rows]
    assert sorted(created) == ["C001", "C002", "C003", "C004", "C005"]


def test_verify_expects_only_the_last_rows(db, registry, sink):
    _add(db, idcode="C001", fullname="王小明改", age=31)
    config = _config(BY_CODE)
    _run(config, registry, sink)
    [stats] = Verifier(config, registry, FakeGraph(sink), batch_size=2, retry_delay=0).run().values()
    assert stats.problems == 0 and stats.checked == 4


def test_incremental_window_does_not_bring_back_an_older_duplicate(db, registry, sink, tmp_path):
    base = dt.datetime(2026, 1, 1)
    with db.begin() as conn:
        conn.execute(update(DemoUser).values(updated_at=base))
    _add(db, idcode="C001", fullname="王小明改", age=31, updated_at=base)  # id 7
    _add(db, idcode="C009", fullname="新", updated_at=base + dt.timedelta(minutes=5))  # the watermark
    config = _config({**BY_CODE, "incremental": {"column": "updated_at"}})
    store = WatermarkStore(tmp_path / "sync.json")
    _run(config, registry, sink, watermarks=store)

    # The older C001 row changes; the newer one (outside the window) still wins.
    with db.begin() as conn:
        changed = {"age": 99, "updated_at": base + dt.timedelta(1)}
        conn.execute(update(DemoUser).where(DemoUser.id == 1).values(**changed))
    stats = _run(config, registry, sink, watermarks=store)
    assert (stats.rows_read, stats.rows_filtered, stats.written) == (2, 1, 1)  # id 1 dropped, C009 again
    assert ("王小明",) not in sink.nodes["C"] and sink.nodes["C"][("王小明改",)]["age"] == 31


def test_sweep_deletes_what_only_superseded_rows_wrote(db, registry, sink):
    _add(db, idcode="C001", fullname="王小明改", age=31)
    no_dedup = {**BY_CODE, "df_action_map": {}, "hard_deletes": True}
    _run(_config(no_dedup), registry, sink)  # writes both 王小明 and 王小明改
    assert ("王小明",) in sink.nodes["C"]
    config = _config({**BY_CODE, "hard_deletes": True})
    [result] = DeleteSweeper(config, registry, FakeGraph(sink), sink, batch_size=2, retry_delay=0).run()
    assert result.deleted >= 1 and ("王小明",) not in sink.nodes["C"]
