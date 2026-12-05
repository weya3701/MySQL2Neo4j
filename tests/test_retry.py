import pytest
from neo4j.exceptions import ServiceUnavailable
from sqlalchemy.exc import OperationalError

from neo4jmodels.errors import ConfigError
from neo4jmodels.retry import call_with_retry, is_transient


class _MySQLError(Exception):
    pass


def test_is_transient():
    assert is_transient(ServiceUnavailable("down"))
    assert is_transient(OperationalError("x", {}, _MySQLError(2013, "Lost connection")))
    assert not is_transient(OperationalError("x", {}, _MySQLError(1054, "Unknown column")))
    assert not is_transient(ConfigError("bad"))
    assert not is_transient(KeyError("k"))


def test_retries_transient_errors_with_backoff():
    calls, sleeps = [], []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise ServiceUnavailable("down")
        return "ok"

    assert call_with_retry(flaky, description="t", attempts=5, base_delay=1, sleep=sleeps.append) == "ok"
    assert len(calls) == 3
    assert len(sleeps) == 2 and 0.5 <= sleeps[0] <= 1 and 1 <= sleeps[1] <= 2


def test_does_not_retry_other_errors_and_gives_up_eventually():
    calls = []

    def broken():
        calls.append(1)
        raise ValueError("bug")

    with pytest.raises(ValueError):
        call_with_retry(broken, description="t", sleep=lambda s: None)
    assert len(calls) == 1

    def down():
        calls.append(1)
        raise ServiceUnavailable("down")

    calls.clear()
    with pytest.raises(ServiceUnavailable):
        call_with_retry(down, description="t", attempts=3, sleep=lambda s: None)
    assert len(calls) == 3
