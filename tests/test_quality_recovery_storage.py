import json
import pytest
from dataops_engine.quality import not_null, unique, row_count_between
from dataops_engine.recovery import RetryPolicy
from dataops_engine.storage import JsonRunStore


def test_not_null_pass_and_fail():
    assert not_null([1, 2]).passed
    assert not not_null([1, None]).passed


def test_unique_pass_and_fail():
    assert unique([1, 2, 3]).passed
    assert not unique([1, 1]).passed


def test_unique_rejects_unhashable():
    with pytest.raises(TypeError):
        unique([[1], [1]])


def test_row_count_bounds():
    assert row_count_between([1, 2], 1, 3).passed
    assert not row_count_between([], 1, 3).passed


def test_row_count_invalid_bounds():
    with pytest.raises(ValueError):
        row_count_between([1], 3, 1)


def test_retry_policy():
    calls = {"n": 0}
    def operation():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ValueError("retry")
        return 42
    value, attempts, error = RetryPolicy(max_retries=2).execute(operation)
    assert (value, attempts, error) == (42, 3, None)


def test_json_store_round_trip(tmp_path):
    store = JsonRunStore()
    path = store.save(tmp_path / "run.json", {"state": "ok", "count": 3})
    assert json.loads(path.read_text()) == {"state": "ok", "count": 3}
    assert store.load(path)["count"] == 3
