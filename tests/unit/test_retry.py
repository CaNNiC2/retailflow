"""Retry of transient errors (no network)."""

import pytest

from retailflow.retry import is_transient, with_retry


class OperationalError(Exception):  # same class name as the Snowflake connector's
    pass


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setenv("RETAILFLOW_RETRY_DELAY_S", "0")


def test_transient_errors_are_recognised_by_class_name():
    assert is_transient(OperationalError("network"))
    assert is_transient(TimeoutError())
    assert not is_transient(ValueError("bad data"))


def test_with_retry_retries_transient_errors_then_succeeds():
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise OperationalError("connection reset")
        return "ok"

    assert with_retry(flaky, "test", attempts=3) == "ok"
    assert len(calls) == 3


def test_with_retry_does_not_retry_permanent_errors():
    calls = []

    def broken():
        calls.append(1)
        raise ValueError("row count mismatch")

    with pytest.raises(ValueError):
        with_retry(broken, "test", attempts=3)
    assert len(calls) == 1


def test_with_retry_gives_up_after_max_attempts():
    with pytest.raises(OperationalError):
        with_retry(lambda: (_ for _ in ()).throw(OperationalError("down")), "test", attempts=2)
