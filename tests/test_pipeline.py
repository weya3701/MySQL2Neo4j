import pytest
from neo4j.exceptions import ServiceUnavailable

from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.config import load_config, parse_config
from neo4jmodels.errors import ConfigError
from neo4jmodels.pipeline import Importer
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

    customers = sink.nodes["客戶"]
    assert customers == {("王小明",), ("李美麗",), ("陳大文",), ("林志強",)}
    assert sink.nodes["客戶其他資訊"] == {("小明",), ("美麗",), ("大文",), ("無名",)}

    s = {name.split(" ")[0]: v for name, v in stats.items()}
    assert s["nodes[0]"].rows_read == 6
    assert s["nodes[1]"].rows_skipped == 1  # 林志強 has no 姓名
    rel = s["relations[0]"]
    # 無名 has no 完整姓名, 林志強 has no 姓名: skipped. The rest all match.
    assert (rel.rows_skipped, rel.written, rel.unmatched) == (2, 4, 0)


def test_relations_find_nodes_from_any_page(registry, sink):
    """With nodes and relations interleaved per page, late nodes would be missed."""
    config = load_config(ROOT / "yaml" / "demo.yaml")
    _importer(config, registry, sink, batch_size=1).run()
    rel_rows = sum(len(rows) for kind, _, rows in sink.events if kind == "relations")
    assert rel_rows == 4


def test_specs_with_the_same_source_share_one_query_per_page(registry, sink):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    _importer(config, registry, sink, batch_size=4).run(["nodes"])
    # One group (both node specs) x 2 pages (4 + 2 rows; the short page ends it).
    assert registry.selects == 2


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
    assert "relations[0]" not in s
    assert resumed.get("nodes[0]") == {"cursor": 6, "done": True}
