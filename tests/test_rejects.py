import json

import pytest
from neo4j.exceptions import CypherSyntaxError, Neo4jError, ServiceUnavailable

from neo4jmodels.rejects import RejectLimitExceeded, RejectLog, describe_error, is_row_error


def _server_error(code):
    hydrate = getattr(Neo4jError, "_hydrate_neo4j", None)
    if hydrate is None:
        pytest.skip("this neo4j driver cannot build server errors")
    return hydrate(code=code, message="msg")


def test_is_row_error():
    assert is_row_error(_server_error("Neo.ClientError.Statement.TypeError"))
    assert is_row_error(_server_error("Neo.ClientError.Schema.ConstraintValidationFailed"))
    assert not is_row_error(_server_error("Neo.ClientError.Statement.SyntaxError"))
    assert isinstance(_server_error("Neo.ClientError.Statement.SyntaxError"), CypherSyntaxError)
    assert is_row_error(OverflowError("Integer out of range"))
    assert not is_row_error(ServiceUnavailable("down"))
    assert not is_row_error(RuntimeError("x"))
    assert describe_error(_server_error("Neo.ClientError.Statement.TypeError")) == (
        "Neo.ClientError.Statement.TypeError",
        "msg",
    )


def test_reject_log_truncates_unless_appending(tmp_path):
    path = tmp_path / "r.jsonl"
    path.write_text("old\n", encoding="utf-8")
    log = RejectLog(path, append=True)
    log.write("t", {"a": 1}, ValueError("v"))
    log.close()
    assert path.read_text("utf-8").splitlines()[0] == "old"

    log = RejectLog(path)
    assert not path.exists()
    log.write("t", {"a": "中"}, ValueError("v"))
    log.close()
    record = json.loads(path.read_text("utf-8"))
    assert record["row"] == {"a": "中"} and record["error"] == "v" and log.count == 1


def test_reject_limit():
    log = RejectLog(None, max_rejects=1)
    log.write("t", {}, ValueError())
    with pytest.raises(RejectLimitExceeded):
        log.write("t", {}, ValueError())
