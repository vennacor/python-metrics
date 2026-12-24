import os
import time

import pytest
from redis import Redis
from redis.sentinel import MasterNotFoundError

from vennacor_metrics import Metrics

from .conftest import fresh, metrics, sentinel


def test_default_timeouts():
    options = Metrics("app").storage().redis.connection_pool.connection_kwargs
    assert options["socket_timeout"] == options["socket_connect_timeout"] == 0.1


def test_storage_keys_and_wipe(monkeypatch):
    monkeypatch.setattr(metrics, "gauges", {})
    store = metrics.storage()
    registry = fresh(prefix=store.prefix.strip("{}") + "_neighbor")
    registry.counter("neighbor", "Neighbor")
    registry.inc("neighbor")

    metrics.counter("tag_count", "Tagged")
    metrics.inc("tag_count")
    metrics.histogram("tag_duration", "Duration")
    metrics.observe("tag_duration", 1)
    metrics.gauge("tag_sample", "Sample").collect(lambda: 2)
    metrics.collect()
    keys = list(store.redis.scan_iter())
    other = registry.storage()
    assert keys and all(k.startswith((store.prefix.encode(), other.prefix.encode())) for k in keys)
    legacy = store.prefix + "otlp_start"
    store.redis.set(legacy, 1)
    metrics.wipe()
    assert not store.redis.exists(legacy)
    assert list(other.families())[0]["series"] == [([], "1")]
    other.wipe()


@pytest.mark.skipif(os.environ.get("REDIS_TOPOLOGY") != "sentinel", reason="requires disposable Sentinel")
def test_sentinel_failover(scrape):
    monitor = sentinel()
    admin = monitor.sentinels[0]
    original = monitor.discover_master("mymaster")
    metrics.gauge("failover_value", "Failover probe")
    metrics.set("failover_value", 1)
    deadline = time.monotonic() + 30
    while not (metrics.storage().redis.wait(1, 100) and monitor.discover_slaves("mymaster")):
        assert time.monotonic() < deadline
        time.sleep(0.1)
    admin.sentinel_failover("mymaster")
    while time.monotonic() < deadline:
        try:
            host, port = monitor.discover_master("mymaster")
            if (host, port) != original:
                break
        except MasterNotFoundError:
            pass
        time.sleep(0.1)
    else:
        pytest.fail("Sentinel did not report a new primary")
    promoted = Redis(host=host, port=port)
    key = metrics.storage().key("gauge", "app_failover_value")
    assert promoted.hget(key, "[]") == b"1"
    deadline = time.monotonic() + 60
    while promoted.hget(key, "[]") != b"2":
        metrics.set("failover_value", 2)
        assert time.monotonic() < deadline
        time.sleep(0.2)
    assert "app_failover_value 2" in scrape()
