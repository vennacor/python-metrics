import time
from unittest.mock import Mock

import pytest
from opentelemetry import trace
from prometheus_client.openmetrics.parser import text_string_to_metric_families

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


@pytest.mark.parametrize("result", [None, [], {}, {"bad key": "ok"}, {"__x": "ok"}, {1: "id"},
                                    {"trace_id": 123}, {"k": "a" * 128}, {"k": "\ud800"}, RuntimeError()])
def test_invalid_provider_keeps_count(configure, result):
    provider = Mock(side_effect=result) if isinstance(result, Exception) else Mock(return_value=result)
    configure(exemplars=provider)
    metrics.histogram("payload", "Payload")
    metrics.observe("payload", 3)
    body = metrics.render(openmetrics=True)
    provider.assert_called_once_with()
    assert "app_payload_count 1\n" in body
    assert " # {" not in body


def test_opentelemetry_exemplar(configure):
    configure(exemplars=exemplars.opentelemetry)
    metrics.histogram("payload", "Payload", buckets=[1])
    metrics.observe("payload", 2)
    assert " # {" not in metrics.render(openmetrics=True)

    span = trace.NonRecordingSpan(trace.SpanContext(123, 1, False))
    with metrics.buffered(), trace.use_span(span):
        metrics.observe("payload", 0.5)
    body = metrics.render(openmetrics=True)
    samples = text_string_to_metric_families(body)
    marked, = [s for family in samples for s in family.samples if s.exemplar]
    assert marked.name == "app_payload_bucket" and marked.labels["le"] == "1"
    assert marked.exemplar.labels == {"trace_id": format(123, "032x")}
    assert marked.exemplar.value == 0.5
    assert float(marked.exemplar.timestamp) > 0

    plain = metrics.render()
    assert " # {" not in plain
    storage = metrics.storage()
    assert storage.redis.delete(storage.key("exemplars", "app_payload")) == 1
    assert metrics.render() == plain


def test_older_buffer_cannot_replace_newer_exemplar(configure):
    configure(exemplars=Mock(side_effect=[{"trace_id": "first"}, {"trace_id": "second"}]))
    metrics.histogram("payload", "Payload", buckets=[1])
    with metrics.buffered():
        metrics.observe("payload", 0.25)
        with metrics.buffered():
            metrics.observe("payload", 0.75)
    body = metrics.render(openmetrics=True)
    assert 'le="1"} 2 # {trace_id="second"} 0.75 ' in body
    assert "app_payload_count 2\n" in body
