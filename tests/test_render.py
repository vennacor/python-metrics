import socket
from datetime import timedelta

import prometheus_client
import pytest
import redis
from prometheus_client.openmetrics.parser import text_string_to_metric_families as parse_openmetrics
from prometheus_client.parser import text_string_to_metric_families as parse_text

from vennacor_metrics import Metrics, prometheus

from .conftest import metrics


def test_render_fails_when_redis_is_down():
    down = Metrics("app", redis_url="redis://127.0.0.1:1/0")
    with pytest.raises(redis.ConnectionError):
        down.render()


def test_iter_render_reads_redis_on_the_first_item():
    chunks = Metrics("app", redis_url="redis://127.0.0.1:1/0").iter_render()
    with pytest.raises(redis.ConnectionError):
        next(chunks)


def test_unknown_scope():
    with pytest.raises(ValueError, match="scope"):
        metrics.render(scope="pod")


@pytest.mark.parametrize("scope", ["pod", ""])
def test_unknown_scope_fails_before_iteration(scope):
    with pytest.raises(ValueError, match="scope"):
        metrics.iter_render(scope=scope)


def test_openmetrics_ends_once():
    assert metrics.render(openmetrics=True) == "# EOF\n"
    assert metrics.render() == "\n"


def test_iter_render_yields_one_chunk_per_family():
    for name in ("a_total", "b_total"):
        metrics.counter(name, "Count")
        metrics.inc(name)
    chunks = list(metrics.iter_render(openmetrics=True))
    assert [c.split()[2] for c in chunks[:-1]] == ["app_a", "app_b"]
    assert chunks[-1] == "# EOF\n"
    assert "".join(metrics.iter_render()) == metrics.render()


def test_scoped_renders(configure, monkeypatch):
    metrics.counter("jobs_total", "Jobs")
    metrics.inc("jobs_total")
    metrics.gauge("workers", "Workers", ["process"], expires=timedelta(minutes=5))
    workers = {"web-1": ["web-1:1", "web-10:custom"], "web-10": ["web-10:1", "worker-blue"]}
    for host, identities in workers.items():
        monkeypatch.setattr(socket, "gethostname", lambda: host)
        for identity in identities:
            configure(process_id=identity)
            metrics.set("workers", 1, process=metrics.process_id())

    shared = metrics.render(scope="shared")
    assert shared.splitlines() == ["# HELP app_jobs_total Jobs", "# TYPE app_jobs_total counter", "app_jobs_total 1"]

    store = metrics.storage()
    store.redis.hdel(store.owners_key("app_workers"), '["web-1:1"]', '["web-10:1"]')
    for host, identities in workers.items():
        monkeypatch.setattr(socket, "gethostname", lambda: host)
        local = metrics.render(scope="local")
        assert local.splitlines() == ["# HELP app_workers Workers", "# TYPE app_workers gauge", *(
            f'app_workers{{process="{identity}"}} 1' for identity in sorted(identities)
        )]


@pytest.mark.parametrize("openmetrics", [False, True])
def test_local_client_registry(monkeypatch, caplog, openmetrics):
    monkeypatch.setattr(prometheus, "_warned", set())
    metrics.gauge("latency_count", "Local gauge", ["process"], expires=timedelta(minutes=1))
    metrics.set("latency_count", 7, process=metrics.process_id())
    for value in (2, 9):
        registry = prometheus_client.CollectorRegistry()
        monkeypatch.setattr(prometheus_client, "REGISTRY", registry)
        prometheus_client.Counter("requests", "External", registry=registry).inc(value)
        prometheus_client.Histogram("app_latency", "Collision", registry=registry).observe(1)
        for scope in (None, "shared"):
            body = metrics.render(scope=scope, openmetrics=openmetrics, prometheus_client=True)
            assert "requests_total" not in body
            assert body.count("# EOF\n") == int(openmetrics)
        body = metrics.render(scope="local", openmetrics=openmetrics, prometheus_client=True)
        families = list((parse_openmetrics if openmetrics else parse_text)(body))
        samples = {s.name: s.value for family in families for s in family.samples}
        assert samples["requests_total"] == value
        assert samples["app_latency_count"] == 7
        assert "app_latency_bucket" not in body and "Collision" not in body
        types = [line.split()[2] for line in body.splitlines() if line.startswith("# TYPE ")]
        assert len(types) == len(set(types))
        assert body.count("# EOF\n") == int(openmetrics)
    warnings = [r for r in caplog.records if "Skipping prometheus_client family app_latency" in r.getMessage()]
    assert [r.name for r in warnings] == ["vennacor_metrics"]


@pytest.mark.parametrize("openmetrics, expected", [(False, "\n"), (True, "# EOF\n")])
def test_empty_local_client_registry(monkeypatch, openmetrics, expected):
    monkeypatch.setattr(prometheus_client, "REGISTRY", prometheus_client.CollectorRegistry())
    assert metrics.render(scope="local", openmetrics=openmetrics, prometheus_client=True) == expected


def test_local_registry_disabled_by_default(monkeypatch):
    import builtins

    original = builtins.__import__

    def guard(name, *args, **kwargs):
        assert not name.startswith("prometheus_client") and name != "prometheus"
        return original(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guard)
    assert metrics.render(scope="local") == "\n"
