import time

import pytest

from vennacor_metrics import exemplars

from .conftest import metrics


def example():
    return {"trace_id": "a" * 32}


def test_disabled_provider(monkeypatch):
    monkeypatch.setattr(exemplars, "capture", lambda *args: pytest.fail("provider called"))
    metrics.histogram("payload", "Payload")
    metrics.observe("payload", 3)
    assert not metrics.storage().redis.keys("*:exemplars:*")


@pytest.mark.parametrize("cleanup", ["remove", "clear", "prune", "wipe", "wipe_all"])
def test_exemplar_cleanup(configure, cleanup):
    configure(exemplars=example)
    metrics.histogram("payload", "Payload", ["route"], buckets=[1])
    for route in ["a", "b"]:
        metrics.observe("payload", 0.5, route=route)
        metrics.observe("payload", 0.7, route=route)
        metrics.observe("payload", 2, route=route)
    storage = metrics.storage()
    key = storage.key("exemplars", "app_payload")
    assert storage.redis.hlen(key) == 4
    assert key.encode() not in storage.redis.smembers(storage.keyset("histogram"))
    if cleanup == "remove":
        metrics.remove("payload", route="a")
    elif cleanup == "prune":
        storage.redis.zadd(storage.series_key("app_payload"), {'["a"]': 1})
        storage.prune(int(time.time()) - 90 * 86400)
    elif cleanup == "clear":
        metrics.clear("payload")
    elif cleanup == "wipe":
        storage.forget("app_payload")
    else:
        storage.wipe()
    fields = storage.redis.hkeys(key)
    if cleanup in ("remove", "prune"):
        assert len(fields) == 2
        assert all(b'"b"]' in field for field in fields)
    else:
        assert fields == []


