import datetime as dt
import json

from neo4j.time import Date, DateTime, Duration

from neo4jmodels.config import load_config, parse_config
from neo4jmodels.pipeline import Importer
from neo4jmodels.verify import (
    Verifier,
    VerifyReport,
    diff_properties,
    normalize,
    sendable,
    values_equal,
)
from tests.conftest import FakeGraph
from tests.test_config import ROOT


def test_normalize_and_compare_neo4j_values():
    assert normalize(DateTime(2024, 1, 2, 3, 4, 5)) == dt.datetime(2024, 1, 2, 3, 4, 5)
    assert normalize(Date(2024, 1, 2)) == dt.date(2024, 1, 2)
    assert normalize(Duration(days=1, seconds=2)) == dt.timedelta(days=1, seconds=2)
    assert normalize(bytearray(b"ab")) == b"ab"
    assert values_equal(0.1 + 0.2, 0.3)
    assert values_equal(1, 1.0)
    assert not values_equal(1.0, "1")
    assert values_equal([1, DateTime(2024, 1, 1)], [1, dt.datetime(2024, 1, 1)])
    assert not values_equal([1, 2], [1])
    assert values_equal(None, None) and not values_equal(None, 0)
    assert diff_properties({"a": 1, "b": None, "c": 2}, {"a": 1, "c": 3}) == {"c": 3}


def _demo(registry, sink, batch_size=100):
    config = load_config(ROOT / "yaml" / "demo.yaml")
    Importer(config, registry, sink, batch_size=batch_size, retry_delay=0).run()
    return config


def _verify(config, registry, sink, path=None, batch_size=100):
    report = VerifyReport(path)
    stats = Verifier(config, registry, FakeGraph(sink), report, batch_size=batch_size, retry_delay=0).run()
    report.close()
    return {name.split(" ")[0]: s for name, s in stats.items()}


def test_clean_import_verifies(registry, sink):
    config = _demo(registry, sink)
    stats = _verify(config, registry, sink)
    assert all(s.problems == 0 for s in stats.values()), [s.summary() for s in stats.values()]
    assert stats["nodes[0]"].checked == 4 and stats["nodes[0]"].graph_total == 4
    assert stats["relations[0]"].checked == 3


def test_same_key_on_several_pages_compares_the_last_row(registry, sink):
    # 陳大文 appears twice (age 41, then 42); with one row per page the
    # in-page deduplication cannot merge them, and the graph keeps 42.
    config = _demo(registry, sink, batch_size=1)
    assert sink.nodes["客戶"][("陳大文",)]["年齡"] == 42
    stats = _verify(config, registry, sink, batch_size=1)
    assert stats["nodes[0]"].mismatched == 0


def test_differences_are_found_and_reported(registry, sink, tmp_path):
    config = _demo(registry, sink)
    del sink.nodes["客戶"][("李美麗",)]  # missing node, and its relationship becomes unmatched
    sink.nodes["客戶"][("王小明",)]["年齡"] = 99  # changed property
    del sink.rels["客戶-其他資訊"][(("陳大文",), ("大文",))]  # missing relationship

    path = tmp_path / "v.jsonl"
    stats = _verify(config, registry, sink, path)
    n, r = stats["nodes[0]"], stats["relations[0]"]
    assert (n.missing, n.mismatched, n.problems) == (1, 1, 2)
    assert (r.missing, r.unmatched, r.mismatched) == (1, 1, 0)
    assert stats["nodes[1]"].problems == 0

    records = [json.loads(line) for line in path.read_text("utf-8").splitlines()]
    found = {(x["task"].split(" ")[0], x["kind"], json.dumps(x["key"], ensure_ascii=False)) for x in records}
    assert ("nodes[0]", "missing", '["李美麗"]') in found
    assert ("nodes[0]", "mismatched", '["王小明"]') in found
    assert ("relations[0]", "missing", '[["陳大文"], ["大文"]]') in found
    mismatch = next(x for x in records if x["kind"] == "mismatched")
    assert mismatch["diff"] == {"年齡": [30, 99]}
    unmatched = next(x for x in records if x["kind"] == "unmatched")
    assert unmatched["missing_nodes"] == ["start"]


def test_create_mode_nodes_only_report_the_total(registry, sink):
    config = parse_config(
        {"nodes": [{"model_name": "DemoUser", "merge_keys": ["L", "name"], "map_create_mode": "create"}]}
    )
    stats = _verify(config, registry, sink)
    s = stats["nodes[0]"]
    assert s.checked == 0 and s.problems == 0 and "create mode" in s.note


def test_parallel_verification_finds_the_same_differences(registry, sink):
    config = _demo(registry, sink)
    del sink.nodes["客戶"][("李美麗",)]
    sequential = _verify(config, registry, sink)
    report = VerifyReport(None)
    parallel = Verifier(config, registry, FakeGraph(sink), report, retry_delay=0, workers=4).run()
    assert [s.summary() for s in parallel.values()] == [s.summary() for s in sequential.values()]


def test_sendable_replaces_integers_beyond_64_bits():
    assert sendable({"a": [2**70, 1], "b": True, "c": -(2**63)}) == {
        "a": [f"<integer out of range: {2**70}>", 1],
        "b": True,
        "c": -(2**63),
    }
