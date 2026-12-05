import datetime as dt
from decimal import Decimal

import pytest

from neo4jmodels.checkpoint import Checkpoint
from neo4jmodels.errors import ConfigError


def test_roundtrip_and_resume(tmp_path):
    path = tmp_path / "c.json"
    cp = Checkpoint.open(path, "h1", resume=False)
    cp.update("nodes[0]", cursor=dt.datetime(2024, 1, 2, 3, 4), done=False)
    cp.update("nodes[1]", cursor=Decimal("1.5"), done=True)
    cp.update("relations[0]", cursor="abc", done=False)

    again = Checkpoint.open(path, "h1", resume=True)
    assert again.get("nodes[0]") == {"cursor": dt.datetime(2024, 1, 2, 3, 4), "done": False}
    assert again.get("nodes[1]")["cursor"] == Decimal("1.5")
    assert again.get("relations[0]")["cursor"] == "abc"
    assert again.get("missing") == {}

    assert Checkpoint.open(path, "h1", resume=False).groups == {}
    with pytest.raises(ConfigError, match="different version"):
        Checkpoint.open(path, "h2", resume=True)

    again.clear()
    assert not path.exists()


def test_without_path_nothing_is_written(tmp_path):
    cp = Checkpoint.open(None, "h", resume=True)
    cp.update("g", cursor=1)
    cp.clear()
    assert list(tmp_path.iterdir()) == []
