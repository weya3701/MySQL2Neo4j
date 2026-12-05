import json

import pytest
from neo4j.exceptions import ServiceUnavailable
from sqlalchemy.orm import Session

from examples.sql_models import DemoUser
from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.config import load_config, parse_config
from neo4jmodels.errors import ConfigError
from neo4jmodels.pipeline import Importer, SystemicWriteError
from neo4jmodels.rejects import RejectLimitExceeded, RejectLog
from tests.test_config import ROOT


def _importer(config, registry, sink, **kw):
    kw.setdefault("retry_delay", 0)
    return Importer(config, registry, sink, **kw)


def test_demo_import_writes_nodes_before_relations(registry, sink):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    stats = _importer(config, registry, sink, batch_size=2).run()

    phases = [e[0] for e in sink.events]
    assert phases == sorted(phases, key=["nodes", "relations"].index)
    assert sink.schema == [("客戶", ("完整姓名",)), ("客戶其他資訊", ("姓名",))]

    customers = set(sink.nodes["客戶"])
    assert customers == {("王小明",), ("李美麗",), ("陳大文",), ("林志強",)}
    assert set(sink.nodes["客戶其他資訊"]) == {("小明",), ("美麗",), ("大文",), ("無名",)}

    s = {name.split(" ")[0]: v for name, v in stats.items()}
    assert s["nodes[0]"].rows_read == 6
    assert s["nodes[1]"].rows_skipped == 1  # 林志強 has no 姓名
    rel = s["relations[0]"]
    # 陳大文's two rows deduplicate to one; 無名 has no 完整姓名, 林志強 has no 姓名:
    # skipped. The rest all match.
    assert (rel.rows_filtered, rel.rows_skipped, rel.written, rel.unmatched) == (1, 2, 3, 0)


def test_relations_find_nodes_from_any_page(registry, sink):
    """With nodes and relations interleaved per page, late nodes would be missed."""
    config = load_config(ROOT / "yaml" / "demo.yaml")
    _importer(config, registry, sink, batch_size=1).run()
    rel_rows = sum(len(rows) for kind, _, rows in sink.events if kind == "relations")
    assert rel_rows == 3


def test_specs_with_the_same_source_share_one_query_per_page(registry, sink):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    _importer(config, registry, sink, batch_size=4).run(["nodes"])
    # One group (both node specs) x 2 pages (4 + 2 rows; the short page ends it),
    # read twice: the specs deduplicate on 客戶編碼 but merge on another key,
    # so the source is scanned once first to deduplicate across pages.
    assert registry.selects == 2 * 2


def test_dedup_and_merge_payload_content(registry, sink):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    _importer(config, registry, sink, batch_size=100).run(["nodes"])
    rows = sink.events[0][2]
    assert {"完整姓名": "陳大文", "年齡": 42, "客戶編碼": "C003"} in rows
    assert all(r["完整姓名"] for r in rows)


def test_missing_key_field_is_a_config_error(registry, sink):
    config = parse_config(
        {
            "nodes": [
                {
                    "model_name": "DemoUser",
                    "merge_keys": ["L", "nope"],
                    "formatter_conf": {"attrs": {"name": "n"}},
                }
            ]
        }
    )
    with pytest.raises(ConfigError, match=r"key field\(s\) \['nope'\]"):
        _importer(config, registry, sink).run()


def test_create_mode_has_no_key_filter_and_no_schema(registry, sink):
    config = parse_config(
        {"nodes": [{"model_name": "DemoUser", "merge_keys": ["L", "name"], "map_create_mode": "create"}]}
    )
    stats = _importer(config, registry, sink).run()
    assert sink.schema == []
    assert next(iter(stats.values())).written == 6


def test_transient_write_errors_are_retried(registry, sink):
    sink.fail_next = [ServiceUnavailable("down")]
    config = load_config(ROOT / "yaml" / "demo.yaml")
    _importer(config, registry, sink).run(["nodes"])
    assert len(sink.events) == 2


def test_resume_skips_finished_groups_and_continues_from_cursor(registry, sink, tmp_path):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    path = tmp_path / "cp.json"
    cp = Checkpoint.open(path, "h", resume=False)
    cp.update("nodes[0]", cursor=4, done=False)
    cp.update("relations[0]", cursor=6, done=True)

    resumed = Checkpoint.open(path, "h", resume=True)
    stats = _importer(config, registry, sink, checkpoint=resumed, batch_size=10).run()
    s = {name.split(" ")[0]: v for name, v in stats.items()}
    assert s["nodes[0]"].rows_read == 2  # ids 5 and 6
    assert s["relations[0]"].resumed_done and s["relations[0]"].rows_read == 0
    assert resumed.get("nodes[0]") == {"cursor": 6, "done": True}


def _bad_value_config(**node_extra):
    return parse_config(
        {
            "nodes": [
                {
                    "model_name": "DemoUser",
                    "merge_keys": ["客戶", "編碼"],
                    "formatter_conf": {"attrs": {"idcode": "編碼", "name": "名"}},
                    **node_extra,
                }
            ]
        }
    )


def test_bad_rows_are_isolated_and_the_rest_is_written(registry, sink, tmp_path):
    sink.bad_values = {"美麗", "無名"}
    rejects = RejectLog(tmp_path / "r.jsonl")
    stats = _importer(_bad_value_config(), registry, sink, rejects=rejects).run()
    s = next(iter(stats.values()))
    assert (s.written, s.rejected, s.problems) == (4, 2, 2)
    assert set(sink.nodes["客戶"]) == {("C001",), ("C003",), ("C005",)}
    rejects.close()
    lines = [json.loads(x) for x in (tmp_path / "r.jsonl").read_text("utf-8").splitlines()]
    assert [x["row"]["編碼"] for x in lines] == ["C002", "C004"]
    assert lines[0]["error_code"] == "ValueError" and lines[0]["task"] == "nodes[0] 客戶"


def test_a_page_where_every_row_fails_is_systemic(registry, sink):
    sink.bad_values = {"C001", "C002", "C003", "C004", "C005"}
    with pytest.raises(SystemicWriteError, match="none succeeded"):
        _importer(_bad_value_config(), registry, sink).run()


def test_systemic_detection_stops_early(registry, sink):
    """Isolating a large page that fails everywhere must not try every row."""
    with Session(registry.engine("ETLSQL")) as session:
        session.add_all(DemoUser(idcode=f"X{i}", name="x") for i in range(500))
        session.commit()
    sink.bad_values = {"x", "小明", "美麗", "大文", "無名", "C005"}
    with pytest.raises(SystemicWriteError, match="10 row"):
        _importer(_bad_value_config(), registry, sink, batch_size=1000).run()
    assert sink.calls < 40


def test_reject_limit(registry, sink, tmp_path):
    sink.bad_values = {"美麗", "無名"}
    rejects = RejectLog(tmp_path / "r.jsonl", max_rejects=1)
    with pytest.raises(RejectLimitExceeded):
        _importer(_bad_value_config(), registry, sink, rejects=rejects).run()


def test_non_row_errors_are_not_isolated(registry, sink):
    sink.fail_next = [RuntimeError("boom")]
    with pytest.raises(RuntimeError):
        _importer(_bad_value_config(), registry, sink).run()
    assert sink.calls == 1


def _two_sources_same_label(schema_mode="index"):
    """Two groups (different conditions) writing the same label, plus one other label."""
    node = {"model_name": "DemoUser", "formatter_conf": {"attrs": {"idcode": "編碼", "age": "年齡"}}}
    return parse_config(
        {
            "schema_mode": schema_mode,
            "nodes": [
                {
                    **node,
                    "merge_keys": ["甲", "編碼"],
                    "model_conditions": [{"attr": "age", "operation": "lt", "value": 35}],
                },
                {
                    **node,
                    "merge_keys": ["甲", "編碼"],
                    "model_conditions": [{"attr": "age", "operation": "gte", "value": 35}],
                },
                {**node, "merge_keys": ["乙", "編碼"]},
            ],
        }
    )


def test_parallel_import_gives_the_same_result(registry, sink, sqlite_env):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    sequential = _importer(config, registry, sink, batch_size=2).run()

    parallel_sink = type(sink)()
    parallel_sink.delay = 0.02
    parallel = _importer(config, registry, parallel_sink, batch_size=2, workers=4).run()
    assert [s.summary() for s in parallel.values()] == [s.summary() for s in sequential.values()]
    assert parallel_sink.nodes == sink.nodes and parallel_sink.rels == sink.rels
    # Both node specs of a page are written at the same time...
    assert parallel_sink.max_active == 2
    # ...and every relationship after every node.
    kinds = [e[0] for e in parallel_sink.events]
    assert kinds == sorted(kinds, key=["nodes", "relations"].index)


def test_merges_into_the_same_label_are_serialized(registry, sink):
    sink.delay = 0.02
    _importer(_two_sources_same_label(), registry, sink, workers=4).run()
    assert sink.max_by_label["甲"] == 1
    assert sink.max_active == 2  # 甲 and 乙 still overlap
    assert set(sink.nodes["甲"]) == {("C001",), ("C002",), ("C003",), ("C004",)}


def test_unique_constraints_allow_parallel_merges(registry, sink):
    sink.delay = 0.02
    _importer(_two_sources_same_label("constraint"), registry, sink, workers=4).run()
    assert sink.max_by_label["甲"] == 2


def test_parallel_error_is_raised_with_its_type(registry, sink, tmp_path):
    sink.bad_values = {"美麗", "無名"}
    rejects = RejectLog(tmp_path / "r.jsonl", max_rejects=0)
    with pytest.raises(RejectLimitExceeded):
        _importer(_bad_value_config(), registry, sink, rejects=rejects, workers=4).run()


def test_parallel_checkpoint_and_prefetch(registry, sink, tmp_path):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    cp = Checkpoint.open(tmp_path / "cp.json", "h", resume=False)
    _importer(config, registry, sink, checkpoint=cp, batch_size=4, workers=3).run()
    assert cp.get("nodes[0]") == {"cursor": 6, "done": True}
    assert cp.get("relations[0]") == {"cursor": 6, "done": True}
    # Prefetching reads ahead but issues no extra query: 2 groups x 2 pages,
    # each read twice (the first time to deduplicate across pages).
    assert registry.selects == 8
