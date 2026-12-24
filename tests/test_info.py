from unittest.mock import Mock

import pytest
import redis
from redis.exceptions import RedisClusterException

from vennacor_metrics import MetricsError

from .conftest import fresh, metrics


def test_info_replaces_snapshot(configure, scrape):
    configure(default_labels={"environment": "test"})
    metrics.info("build", "Build information", version="1.2.0", commit="abc")
    output = scrape()
    assert "# TYPE app_build_info gauge" in output
    assert 'app_build_info{commit="abc",version="1.2.0",environment="test"} 1' in output
    for _ in range(2):
        metrics.info("build", "Build information", commit="def", version="1.3.0")
    assert [s for s in scrape().splitlines() if s.startswith("app_build_info{")] == [
        'app_build_info{commit="def",version="1.3.0",environment="test"} 1'
    ]


def test_info_validates_labels(configure, scrape):
    configure(strict=True)
    with pytest.raises(MetricsError, match="Invalid label name"):
        metrics.info("build", "Build information", **{"invalid-label": "bad"})
    assert "build_info" not in scrape()


def test_info_help_follows_the_last_process(scrape):
    metrics.info("build", "First", version="1")
    metrics.info("build", "Second", version="2")
    output = scrape()
    assert "# HELP app_build_info First\n" in output
    assert 'app_build_info{version="2"} 1' in output
    fresh().info("build", "Third", version="3")
    assert "# HELP app_build_info Third\n" in scrape()


def test_refused_info_keeps_the_first_snapshot(scrape, caplog):
    metrics.info("build", "Build information", version="first")
    metrics.info("build", "Build information", other="conflict")
    assert 'app_build_info{version="first"} 1' in scrape()
    assert "Metric [build_info] is already defined differently." in caplog.text


def test_info_does_not_raise_when_a_cluster_is_unreachable(monkeypatch):
    monkeypatch.setattr(metrics, "storage", Mock(side_effect=RedisClusterException("down")))
    metrics.info("build", "Build information", version="1")
    assert metrics.guard.pending == {"redis_unavailable": 1}


def test_info_recovers_dropped_writes(monkeypatch, scrape, caplog):
    store = metrics.storage()
    write = store.write
    attempts = []

    def offline(rows, now):
        attempts.append(len(rows))
        raise redis.ConnectionError("offline")

    with monkeypatch.context() as patch:
        patch.setattr(store, "write", offline)
        for _ in range(3):
            metrics.info("build", "Build information", version="old")
    assert attempts == [1]
    metrics.guard.until.clear()

    def record(rows, now):
        attempts.append(len(rows))
        return write(rows, now)

    monkeypatch.setattr(store, "write", record)
    metrics.info("build", "Build information", version="new")
    other = fresh()
    other._storage = store
    other.info("build", "Build information", other="conflict")
    assert "Metric [app_build_info] conflicts with its stored schema." in caplog.text
    assert other.guard.pending == {"schema_conflict": 1}
    other.info("release", "Release information", version="other")
    metrics.info("build", "Build information", version="latest")
    assert attempts == [1, 3, 1, 2, 1]
    output = scrape()
    assert 'app_build_info{version="latest"} 1' in output
    assert 'app_metrics_dropped_writes_total{reason="redis_unavailable"} 3' in output
    assert 'app_metrics_dropped_writes_total{reason="schema_conflict"} 1' in output
    assert 'app_metrics_storage_errors_total 1' in output
