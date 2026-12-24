import logging
import os
import subprocess
import sys
from enum import Enum
from pathlib import Path

import pytest

from vennacor_metrics import Metrics, MetricsError

from .conftest import fresh, metrics


class Channel(Enum):
    WEB = "web"


def test_counter_renders(scrape):
    metrics.counter("orders_total", "Orders placed", ["channel"])
    metrics.inc("orders_total", channel=Channel.WEB)
    metrics.inc("orders_total", 2, channel="web")
    metrics.inc("orders_total", channel="api")

    assert scrape() == (
        "# HELP app_orders_total Orders placed\n"
        "# TYPE app_orders_total counter\n"
        'app_orders_total{channel="api"} 1\n'
        'app_orders_total{channel="web"} 3\n'
    )


def test_bounded_predicate():
    assert metrics.bounded("push", {"push"}.__contains__) == "push"
    assert metrics.bounded("unknown", {"push"}.__contains__, other="misc") == "misc"


def test_bounded_event_labels(scrape):
    metrics.counter("webhook_events_total", "Webhook events", ["event"])
    with metrics.buffered():
        for event in ("push", "issues", *(str(i) for i in range(10_000))):
            metrics.inc("webhook_events_total", event=metrics.bounded(event, {"push", "issues"}))

    assert scrape().splitlines()[2:] == [
        'app_webhook_events_total{event="issues"} 1',
        'app_webhook_events_total{event="other"} 10000',
        'app_webhook_events_total{event="push"} 1',
    ]


def test_histogram_renders(scrape):
    metrics.histogram("checkout_seconds", "Checkout duration", ["method"], [0.1, 0.5, 1])
    metrics.observe("checkout_seconds", 0.3, method="card")
    metrics.observe("checkout_seconds", 2, method="card")

    assert scrape() == (
        "# HELP app_checkout_seconds Checkout duration\n"
        "# TYPE app_checkout_seconds histogram\n"
        'app_checkout_seconds_bucket{method="card",le="0.1"} 0\n'
        'app_checkout_seconds_bucket{method="card",le="0.5"} 1\n'
        'app_checkout_seconds_bucket{method="card",le="1"} 1\n'
        'app_checkout_seconds_bucket{method="card",le="+Inf"} 2\n'
        'app_checkout_seconds_count{method="card"} 2\n'
        'app_checkout_seconds_sum{method="card"} 2.3\n'
    )


def test_gauge_set_inc_dec(scrape):
    metrics.gauge("queue_depth", "Jobs waiting")
    metrics.set("queue_depth", 10)
    metrics.inc("queue_depth")
    metrics.dec("queue_depth", 3)

    assert "app_queue_depth 8\n" in scrape()


def test_empty_scrape(scrape):
    assert scrape() == "\n"


def test_errors_raise_in_debug(configure):
    configure(strict=True)
    metrics.counter("orders_total", "Orders placed", ["channel"])

    with pytest.raises(MetricsError, match="Missing label"):
        metrics.inc("orders_total")
    with pytest.raises(MetricsError, match="Unknown label"):
        metrics.inc("orders_total", channel="web", extra="x")
    with pytest.raises(MetricsError, match="cannot be decremented"):
        metrics.inc("orders_total", -1, channel="web")
    with pytest.raises(MetricsError, match="Unknown metric"):
        metrics.inc("nope")


def test_histograms_reject_le_as_a_default_label(configure):
    configure(strict=True)
    configure(default_labels={"le": "x"})

    with pytest.raises(MetricsError, match="cannot use the label"):
        metrics.histogram("checkout_seconds", "Checkout time")


def test_errors_are_reported_once_in_production(caplog, scrape):
    with caplog.at_level(logging.ERROR, "vennacor_metrics"):
        metrics.inc("nope")
        metrics.inc("nope")

    assert [r.message for r in caplog.records] == ["Unknown metric [nope]."]
    assert scrape() == "\n"


def test_series_limit(configure, caplog, scrape):
    configure(series_limits={"visits_total": 2})
    metrics.counter("visits_total", "Visits", ["page"])

    for page in ["a", "b", "c", "a"]:
        metrics.inc("visits_total", page=page)

    output = scrape()
    assert 'page="a"} 2' in output
    assert 'page="b"} 1' in output
    assert 'page="c"' not in output
    assert "reached its limit of 2 series" in caplog.text


@pytest.mark.parametrize("command", ["inc", "remove", "clear"])
def test_redis_down_never_raises(caplog, command):
    down = Metrics("app", redis_url="redis://127.0.0.1:1/0")
    down.counter("orders_total", "Orders placed")

    getattr(down, command)("orders_total")
    down.inc("orders_total")

    assert caplog.text.count("recording pauses for 30 seconds") == 1


def test_buffered_writes_once(scrape, monkeypatch):
    metrics.counter("hits_total", "Hits")
    metrics.histogram("work_seconds", "Work", [], [1])
    calls = []
    original = metrics.writer.write
    monkeypatch.setattr(metrics.writer, "write", lambda writes: calls.append(len(writes)) or original(writes))

    with metrics.buffered():
        for _ in range(5):
            metrics.inc("hits_total")
        metrics.observe("work_seconds", 0.5)
        metrics.observe("work_seconds", 2)

    assert calls == [3]
    output = scrape()
    assert "app_hits_total 5\n" in output
    assert "app_work_seconds_count 2\n" in output


def test_time_as_context_manager_and_decorator(scrape):
    metrics.histogram("step_seconds", "Step", ["step"])

    with metrics.time("step_seconds", step="one"):
        pass

    @metrics.time("step_seconds", step="two")
    def two():
        return 2

    assert two() == 2
    assert two() == 2
    with pytest.raises(ZeroDivisionError), metrics.time("step_seconds", step="three"):
        1 / 0

    output = scrape()
    assert 'app_step_seconds_count{step="one"} 1' in output
    assert 'app_step_seconds_count{step="two"} 2' in output
    assert 'app_step_seconds_count{step="three"} 1' in output


def test_fake(metrics_fake):
    metrics.counter("orders_total", "Orders placed", ["channel"])
    metrics.gauge("queue_depth", "Jobs waiting")
    metrics.histogram("checkout_seconds", "Checkout duration")

    metrics_fake.assert_nothing_recorded()
    metrics.inc("orders_total", channel="web")
    metrics.inc("orders_total", 2, channel="web")
    metrics.set("queue_depth", 4)
    metrics.observe("checkout_seconds", 0.2)

    metrics_fake.assert_incremented("orders_total", channel="web")
    metrics_fake.assert_incremented("orders_total", 3)
    metrics_fake.assert_set("queue_depth", 4)
    metrics_fake.assert_observed("checkout_seconds", 1)
    with pytest.raises(AssertionError):
        metrics_fake.assert_incremented("orders_total", channel="api")
    with pytest.raises(MetricsError):
        metrics.inc("orders_total")
    assert not list(metrics.storage().redis.scan_iter(match=metrics.storage().prefix + "*"))


def test_label_values_are_escaped(scrape):
    metrics.counter("notes_total", "Notes", ["text"])
    metrics.inc("notes_total", text='a "quoted" \\ line\nbreak /path')

    assert 'app_notes_total{text="a \\"quoted\\" \\\\ line\\nbreak /path"} 1' in scrape()


def test_redis_layout_matches_laravel_metrics():
    metrics.counter("orders_total", "Orders placed", ["route"])
    metrics.inc("orders_total", route="/users/{user}")
    r = metrics.storage().redis

    prefix = '{' + metrics.options.prefix + '}'
    assert r.smembers(f"{prefix}counter_METRIC_KEYS") == {f"{prefix}:counter:app_orders_total".encode()}
    assert r.hgetall(f"{prefix}:counter:app_orders_total") == {
        b'["\\/users\\/{user}"]': b"1",
        b"__meta": b'{"name":"app_orders_total","help":"Orders placed","type":"counter","labelNames":["route"]}',
    }
    assert r.zrange(f"{prefix}series:app_orders_total", 0, -1) == [b'["\\/users\\/{user}"]']


@pytest.mark.parametrize("buffered", [False, True])
def test_invalid_samples_leave_healthy_series_writable(buffered, scrape):
    from contextlib import nullcontext
    from decimal import Decimal

    metrics.histogram("sample_seconds", "Samples", ["source"])
    metrics.counter("sample_total", "Samples")
    metrics.gauge("sample_value", "Sample value")
    with metrics.buffered() if buffered else nullcontext():
        metrics.inc("sample_total")
        for bad in (float("nan"), float("inf"), float("-inf"), "1", True, 1j, 10**400):
            metrics.observe("sample_seconds", bad, source="invalid")
            metrics.inc("sample_total", bad)
            metrics.set("sample_value", bad)
            metrics.dec("sample_value", bad)
        metrics.observe("sample_seconds", Decimal("0.5"), source="valid")
        metrics.inc("sample_total", 2)
    output = scrape()
    assert 'app_sample_seconds_sum{source="valid"} 0.5' in output
    assert "app_sample_total 3" in output
    assert "app_sample_value" not in output
    store = metrics.storage()
    assert store.redis.zrange(store.series_key("app_sample_seconds"), 0, -1) == [b'["valid"]']
    assert "cooldown" not in metrics.guard.until


def test_large_buffered_increments_do_not_send_infinity(scrape):
    metrics.counter("large_total", "Large")
    metrics.counter("small_total", "Small")
    with metrics.buffered():
        metrics.inc("large_total", 1e308)
        metrics.inc("large_total", 1e308)
        metrics.inc("small_total")
    assert "app_small_total 1" in scrape()
    assert "cooldown" not in metrics.guard.until

@pytest.mark.asyncio
async def test_async_timer_tracks_overlapping_calls(metrics_fake, monkeypatch):
    import asyncio
    import inspect
    import time

    metrics.histogram("async_seconds", "Duration")
    ticks = iter([10, 12, 15, 23])
    monkeypatch.setattr(time, "perf_counter", lambda: next(ticks))
    release = asyncio.Event()
    entered = asyncio.Event()

    @metrics.time("async_seconds")
    async def work(wait):
        if wait:
            entered.set()
            await release.wait()
            return "completed"
        await asyncio.sleep(0)
        raise ValueError("failed")

    assert inspect.iscoroutinefunction(work)
    first = asyncio.create_task(work(True))
    await entered.wait()
    try:
        with pytest.raises(ValueError, match="failed"):
            await work(False)
    finally:
        release.set()
    assert await first == "completed"
    assert [row[3] for row in metrics_fake.records if row[1] == "async_seconds"] == [3, 13]

def test_stored_schema_survives_reconfiguration(scrape, configure):
    configure(strict=True)
    first, second, gauge = fresh(), fresh(), fresh()
    first.histogram("latency", "Old help", ["kind"], [1, 5])
    first.observe("latency", 0.5, kind="job")
    second.histogram("latency", "Updated help", ["kind"], [1.0, 5.0])
    second.observe("latency", 2, kind="job")
    for label, buckets in [("region", [1, 5]), ("kind", [2, 5])]:
        changed = fresh()
        changed.histogram("latency", "Changed", [label], buckets)
        with pytest.raises(MetricsError, match="stored schema"):
            changed.observe("latency", 1.5, **{label: "job"})
    gauge.gauge("latency", "Gauge")
    with pytest.raises(MetricsError, match="stored schema"):
        gauge.set("latency", 10)
    with pytest.raises(MetricsError, match="stored schema"):
        gauge.storage().replace_gauge(gauge.definitions["latency"], [((), 10)], 1, 60,
                                      gauge.gauge("success", "Success", ["gauge"]).definition, (10, 10))
    output = scrape()
    assert '# HELP app_latency Old help' in output
    assert 'app_latency_count{kind="job"} 2' in output
    assert 'app_latency_sum{kind="job"} 2.5' in output
    assert first.storage().forget("app_latency")
    gauge.set("latency", 10)
    assert "app_latency 10" in scrape()


def test_competing_metric_types_claim_one_schema(configure):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    configure(strict=True)
    start = Barrier(2)

    def record(kind):
        writer = fresh()
        getattr(writer, kind)("competition", kind)
        start.wait(timeout=5)
        try:
            writer.inc("competition")
        except MetricsError as error:
            assert "stored schema" in str(error)
            return False
        return True

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(record, ["counter", "gauge"])) == [False, True]
    assert len(list(metrics.storage().families())) == 1


@pytest.mark.parametrize("stored_type,new_type", [("counter", "gauge"), ("gauge", "counter")])
def test_existing_family_without_upgrade_metadata(stored_type, new_type, configure, scrape):
    configure(strict=True)
    new, old = fresh(), fresh()
    storage = metrics.storage()
    key = storage.key(stored_type, "app_legacy")
    metadata = '{"name":"app_legacy","type":"%s","help":"original","labelNames":[]}' % stored_type
    storage.redis.hset(key, mapping={"__meta": metadata, "[]": "7"})
    storage.redis.sadd(storage.keyset(stored_type), key)
    assert "app_legacy 7" in scrape()
    getattr(new, new_type)("legacy", "changed")
    with pytest.raises(MetricsError, match="stored schema"):
        new.inc("legacy")
    getattr(old, stored_type)("legacy", "updated")
    old.inc("legacy")
    assert storage.redis.hget(key, "[]") == b"8"


def test_rejected_labels_are_released_between_writes(monkeypatch):
    import weakref
    from unittest.mock import Mock
    class Label(str):
        pass

    registry = fresh()
    registry._storage = Mock()
    registry._storage.write.side_effect = lambda rows, now: [int(labels == ("allowed",)) for _, labels, *_ in rows]
    counter = registry.counter("bounded_total", "Bounded", ["key"])
    refs = []
    for batch in range(4):
        monkeypatch.setattr("time.time", lambda: 60 * (batch + 1))
        labels = [Label(str(batch * 256 + n)) for n in range(256)]
        refs.extend(map(weakref.ref, labels))
        writes = [(counter, (label,), 1, "inc", 1) for label in labels]
        writes.append((counter, ("allowed",), 1, "inc", 1))
        assert len(registry.writer.write(writes)) == 256
        registry._storage.reset_mock()
        del writes, labels
    assert all(ref() is None for ref in refs)


def test_outage_recovery_preserves_pending_and_concurrent_drops(monkeypatch, scrape):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    import redis

    metrics.counter("events_total", "Events")
    pipeline = type(metrics.storage().redis.pipeline(transaction=False))
    started, release = Event(), Event()
    attempts = []

    def fail(pipe, **kwargs):
        attempts.append(len(pipe))
        if len(attempts) == 2:
            started.set()
            assert release.wait(5)
        raise redis.ConnectionError("offline")

    with monkeypatch.context() as patch:
        patch.setattr(pipeline, "execute", fail)
        for _ in range(100):
            metrics.inc("events_total")
        assert attempts == [1]
        metrics.guard.until.clear()
        with ThreadPoolExecutor(1) as pool:
            recovery = pool.submit(metrics.inc, "events_total")
            try:
                assert started.wait(5)
                metrics.inc("events_total", bad="label")
            finally:
                release.set()
            recovery.result()
        assert attempts == [1, 3]

    metrics.guard.until.clear()
    sizes = []
    execute = pipeline.execute

    def record(pipe, **kwargs):
        sizes.append(len(pipe))
        return execute(pipe, **kwargs)

    monkeypatch.setattr(pipeline, "execute", record)
    metrics.inc("events_total")
    metrics.inc("events_total")
    assert sizes == [4, 1]
    assert not metrics.guard.pending
    output = scrape()
    assert 'app_metrics_dropped_writes_total{reason="redis_unavailable"} 101\n' in output
    assert 'app_metrics_dropped_writes_total{reason="invalid"} 1\n' in output
    assert "app_metrics_storage_errors_total 2\n" in output
    assert "app_events_total 2\n" in output


def test_buffered_redefinition_is_refused(scrape):
    with metrics.buffered():
        metrics.counter("redefined", "First")
        metrics.inc("redefined")
        metrics.gauge("redefined", "Second")
        metrics.set("redefined", -2)
    output = scrape()
    assert "# TYPE app_redefined counter\n" in output
    assert "app_redefined 1\n" in output


def test_same_definition_twice_returns_the_first(configure):
    configure(strict=True)
    first = metrics.counter("c", "C", ["a"])
    assert metrics.counter("c", "C", ["a"]) is first


def test_different_definition_is_refused(configure, caplog, scrape):
    message = "Metric [c] is already defined differently."
    configure(strict=True)
    first = metrics.counter("c", "C", ["a"])
    metrics.histogram("h", "H", buckets=[1])
    for redefine in [lambda: metrics.counter("c", "C", ["b"]), lambda: metrics.gauge("c", "C", ["a"])]:
        with pytest.raises(MetricsError) as error:
            redefine()
        assert str(error.value) == message
    with pytest.raises(MetricsError, match="already defined differently"):
        metrics.histogram("h", "H", buckets=[2])

    configure(strict=False)
    for _ in range(2):
        metrics.counter("c", "C", ["b"]).inc(b="x")
    metrics.inc("c", a="x")

    assert [r.message for r in caplog.records].count(message) == 1
    assert metrics.definitions["c"] is first
    assert 'app_c{a="x"} 1\n' in scrape()


def test_refused_gauge_leaves_the_first_collector():
    from datetime import timedelta

    def callback():
        return 1

    first = metrics.gauge("g", "G").collect(callback, every=timedelta(minutes=5))
    metrics.gauge("g", "G", ["a"]).collect(lambda: 2)

    assert metrics.gauges["g"] is first
    assert (first.callback, first.every, first.definition.label_names) == (callback, 5, ())


def test_changed_help_still_records(configure, scrape):
    configure(strict=True)
    for help in ("First", "Second"):
        registry = fresh()
        registry.counter("c", help)
        registry.inc("c")

    output = scrape()
    assert "# HELP app_c First\n" in output
    assert "app_c 2\n" in output


def test_changed_expires_keeps_the_first_help(configure):
    from datetime import timedelta

    configure(strict=True)
    store = metrics.storage()
    key = store.key("gauge", "app_g")

    def write(help, expires):
        registry = fresh()
        registry.gauge("g", help, expires=expires)
        registry.set("g", 1)
        return store.redis.hget(key, "__meta").decode()

    first = write('a ,"expires":5} \\ b', None)
    assert '"labelNames":[]' in first
    for expires, seconds in [(30, "30.0"), (60, "60.0")]:
        assert write("Other", timedelta(seconds=expires)) == f'{first[:-1]},"expires":{seconds}}}'
    assert write("Other", timedelta(microseconds=1)) == f'{first[:-1]},"expires":1e-06}}'
    assert write("Other", None) == first

    php = r'{"name":"app_g","help":"a\/b \u00e9","type":"gauge","labelNames":[]}'
    store.redis.hset(key, "__meta", php)
    assert write("Other", timedelta(seconds=30)) == f'{php[:-1]},"expires":30.0}}'
    assert write("Other", None) == php


def test_redefined_expiry_keeps_the_registered_help(scrape):
    from datetime import timedelta

    for name in ("collected", "recorded"):
        for help, seconds in (("First", 30), ("Second", 60)):
            metrics.gauge(name, help, expires=timedelta(seconds=seconds))
    metrics.gauges["collected"].collect(lambda: 1)
    metrics.collect()
    metrics.set("recorded", 1)

    output = scrape()
    store = metrics.storage()
    for name in ("app_collected", "app_recorded"):
        assert f"# HELP {name} First\n" in output
        assert store.redis.hget(store.key("gauge", name), "__meta").endswith(b',"expires":60.0}')


def test_buffered_increments_take_the_changed_expiry():
    from datetime import timedelta

    with metrics.buffered():
        for seconds in (30, 60):
            metrics.gauge("g", "G", expires=timedelta(seconds=seconds))
            metrics.inc("g")

    store = metrics.storage()
    fields = store.redis.hgetall(store.key("gauge", "app_g"))
    assert fields[b"[]"] == b"2"
    assert fields[b"__meta"].endswith(b',"expires":60.0}')


@pytest.mark.parametrize("type,labels", [("counter", ["b"]), ("gauge", ["a"])])
def test_buffer_keeps_conflicting_registries_apart(type, labels, scrape):
    other = fresh()
    metrics.counter("c", "C", ["a"])
    metrics.counter("valid", "Valid")
    getattr(other, type)("c", "C", labels)
    metrics.inc("c", a="x")
    with metrics.buffered() as buffer:
        metrics.inc("c", a="x")
        buffer.add(other.definitions["c"], ("x",), 1, "inc")
        metrics.inc("valid")

    output = scrape()
    assert 'app_c{a="x"} 2\n' in output
    assert "app_valid 1\n" in output


def test_conflict_does_not_drop_the_rest_of_the_batch(scrape):
    other = fresh()
    other.counter("c", "C", ["b"])
    other.inc("c", b="x")
    metrics.counter("c", "C", ["a"])
    metrics.counter("valid", "Valid")
    with metrics.buffered():
        metrics.inc("c", a="x")
        metrics.inc("valid")

    output = scrape()
    assert 'a="x"' not in output
    assert "app_valid 1\n" in output


def test_one_shot_bucket_iterables_serve_every_histogram(scrape):
    registry = fresh(histogram_buckets=iter([1, 2]), buckets={"named": iter([3])})
    for name in ("first", "second"):
        registry.histogram(name, "H")
        registry.observe(name, 0.5)
    for _ in range(2):
        registry.histogram("named", "H")
    registry.observe("named", 0.5)
    other = fresh(buckets=registry.options.buckets)
    other.histogram("named", "H")
    output = scrape()
    for name in ("first", "second"):
        assert f'app_{name}_bucket{{le="1"}} 1\n' in output
        assert f'app_{name}_bucket{{le="2"}} 1\n' in output
    assert 'app_named_bucket{le="3"} 1\n' in output


@pytest.mark.parametrize("bounds", [5, [None], ["x"], object()])
def test_bad_buckets_are_reported_when_a_histogram_is_defined(bounds, caplog):
    for bad in ({"histogram_buckets": bounds}, {"buckets": {"h": bounds}}):
        registry = fresh(**bad)
        registry.histogram("h", "H")
        assert "h" not in registry.definitions
        with pytest.raises(MetricsError, match="buckets must be finite numbers"):
            fresh(**bad, strict=True).histogram("h", "H")
    assert caplog.text.count("buckets must be finite numbers") == 2


@pytest.mark.parametrize("values", [["1", None], ["1", "x"], [1, 10**400]])
def test_bucket_iterators_that_fail_are_reported_when_a_histogram_is_defined(values):
    for option in (lambda bounds: {"histogram_buckets": bounds}, lambda bounds: {"buckets": {"h": bounds}}):
        registry = fresh(**option(float(value) for value in values), strict=True)
        for _ in range(2):
            with pytest.raises(MetricsError, match="buckets must be finite numbers"):
                registry.histogram("h", "H")


def test_missing_bucket_override_uses_the_next_buckets():
    registry = fresh(buckets={"h": None, "own": None}, histogram_buckets=[1, 2])
    assert registry.histogram("h", "H").buckets == (1, 2)
    assert registry.histogram("own", "Own", buckets=[3]).buckets == (3,)


def test_remove_releases_series_slot_with_default_labels(configure, scrape):
    configure(default_labels={"env": "test"}, series_limits={"queue_depth": 1})
    metrics.gauge("queue_depth", "Queued", ["queue"])
    metrics.set("queue_depth", 3, queue="a")
    metrics.remove("queue_depth", queue="a")
    metrics.remove("queue_depth", queue="a")
    metrics.set("queue_depth", 4, queue="b")
    output = scrape()
    assert 'queue="a"' not in output
    assert 'app_queue_depth{queue="b",env="test"} 4' in output
    store = metrics.storage()
    assert store.redis.zrange(store.series_key("app_queue_depth"), 0, -1) == [b'["b","test"]']


def test_remove_histogram_preserves_other_series(scrape):
    metrics.histogram("latency", "Latency", ["queue"], [1e-6, 1, 3])
    for queue in ("a", "b"):
        for value in (1, 2, 4):
            metrics.observe("latency", value, queue=queue)
    store = metrics.storage()
    key = store.key("histogram", "app_latency")
    store.redis.hset(key, '{"b":1.0e-6,"labelValues":["a"]}', 1)
    before = scrape()
    metrics.remove("latency", queue="a")
    assert scrape() == "".join(line for line in before.splitlines(keepends=True) if 'queue="a"' not in line)
    assert all(b'["a"]' not in field for field in store.redis.hkeys(key))
    assert store.redis.zrange(store.series_key("app_latency"), 0, -1) == [b'["b"]']


def test_clear_retains_definition_for_new_reader(scrape):
    metrics.gauge("queue_depth", "Queued", ["queue"])
    metrics.set("queue_depth", 3, queue="a")
    metrics.set("queue_depth", 5, queue="b")
    metrics.remove("queue_depth", queue="a")
    assert 'queue="a"' not in scrape()
    assert 'app_queue_depth{queue="b"} 5' in scrape()
    metrics.clear("queue_depth")
    code = "from tests.conftest import metrics; print(metrics.render(), end='')"
    output = subprocess.check_output([sys.executable, "-c", code], text=True, cwd=Path(__file__).parents[1])
    assert output == "# HELP app_queue_depth Queued\n# TYPE app_queue_depth gauge\n"
    store = metrics.storage()
    assert not store.redis.exists(store.series_key("app_queue_depth"))
    metrics.set("queue_depth", 7, queue="a")
    assert 'app_queue_depth{queue="a"} 7' in scrape()


@pytest.mark.parametrize("remove_last", [True, False])
def test_buffer_orders_removes(remove_last, scrape):
    metrics.gauge("queue_depth", "Queued", ["queue"])
    with metrics.buffered():
        if remove_last:
            metrics.set("queue_depth", 3, queue="a")
            metrics.remove("queue_depth", queue="a")
        else:
            metrics.remove("queue_depth", queue="a")
            metrics.set("queue_depth", 3, queue="a")
        assert not list(metrics.storage().redis.scan_iter(match=metrics.storage().prefix + "*"))
    assert ('app_queue_depth{queue="a"} 3' in scrape()) == (not remove_last)


def test_remove_validation_and_fake(caplog):
    metrics.gauge("queue_depth", "Queued", ["queue"])
    with metrics.fake() as fake:
        with pytest.raises(MetricsError, match="Missing label"):
            metrics.remove("queue_depth")
        with pytest.raises(MetricsError, match="Unknown label"):
            metrics.remove("queue_depth", queue="a", kind="test")
        metrics.remove("queue_depth", queue="a")
        fake.assert_removed("queue_depth", queue="a")
        with pytest.raises(AssertionError):
            fake.assert_removed("queue_depth", queue="b")
    metrics.remove("queue_depth")
    assert "Missing label" in caplog.text


def test_process_identity(configure):
    import os
    import socket

    assert metrics.process_id() == f"{socket.gethostname()}:{os.getpid()}"
    for identity, expected in [("worker.example", "worker.example"), (socket.gethostname, socket.gethostname())]:
        configure(process_id=identity)
        assert metrics.process_id() == expected


def test_gauge_expiry_across_scrape_collect_and_reconfiguration(monkeypatch, scrape, configure):
    from datetime import timedelta

    now = 1000
    monkeypatch.setattr("time.time", lambda: now)
    monkeypatch.setattr(metrics, "gauges", {})
    configure(process_id="old")
    metrics.gauge("workers", "Workers", ["process"], expires=timedelta(seconds=30))
    metrics.set("workers", 1, process=metrics.process_id())
    assert 'app_workers{process="old"} 1' in scrape()
    now += 26
    metrics.set("workers", 2, process="live")
    now += 4
    assert 'process="old"' in scrape()
    now += 1
    output = scrape()
    assert 'process="old"' not in output
    assert 'app_workers{process="live"} 2' in output
    metrics.gauge("workers", "Workers", ["process"], expires=timedelta(seconds=60))
    metrics.set("workers", 3, process="live")
    assert 'app_workers{process="old"} 1' in scrape()
    now += 30
    del metrics.definitions["workers"]
    store = metrics.storage()
    assert store.redis.hget(store.key("gauge", "app_workers"), "__meta").endswith(b',"expires":60.0}')
    metrics.collect(strict=True)
    assert store.redis.zrange(store.series_key("app_workers"), 0, -1, withscores=True) == [(b'["live"]', 1031)]
    fields = store.redis.hgetall(store.key("gauge", "app_workers"))
    assert fields.pop(b'["live"]') == b"3"
    assert set(fields) == {b"__meta"}


def test_gauge_write_reclaims_expired_slots_in_one_script(monkeypatch, configure):
    from datetime import timedelta
    from unittest.mock import Mock

    configure(series_limits={"slots": 2})
    monkeypatch.setattr("time.time", lambda: 1000)
    metrics.gauge("slots", "Slots", ["process"], expires=timedelta(seconds=30))
    for process in ("one", "two"):
        metrics.set("slots", 1, process=process)
    store = metrics.storage()
    write = Mock(wraps=store.queue_script)
    monkeypatch.setattr(store, "queue_script", write)
    monkeypatch.setattr("time.time", lambda: 1031)
    metrics.set("slots", 3, process="three")
    write.assert_called_once()
    assert store.redis.zrange(store.series_key("app_slots"), 0, -1) == [b'["three"]']
    assert set(store.redis.hkeys(store.key("gauge", "app_slots"))) == {b"__meta", b'["three"]'}


def test_scrape_uses_value_and_expiry_from_same_snapshot(monkeypatch, scrape):
    from datetime import timedelta

    monkeypatch.setattr("time.time", lambda: 1000)
    metrics.gauge("snapshot_race", "Snapshot", expires=timedelta(seconds=30))
    metrics.set("snapshot_race", 1)
    monkeypatch.setattr("time.time", lambda: 1031)
    scripts = metrics.storage().scripts
    read = scripts["read_gauge"]

    def refresh_after_read(**kwargs):
        snapshot = read(**kwargs)
        metrics.set("snapshot_race", 2)
        return snapshot

    monkeypatch.setitem(scripts, "read_gauge", refresh_after_read)
    assert "app_snapshot_race 1" not in scrape()
    assert "app_snapshot_race 2" in scrape()


@pytest.mark.skipif(not hasattr(os, "fork"), reason="requires fork")
def test_fork_resets_diagnostics_in_child():
    guard = metrics.guard
    guard.count("invalid", 7)
    with guard.lock:
        pid = os.fork()
        if pid == 0:
            os._exit(0 if guard.lock.acquire(blocking=False) and not guard.pending else 1)
        _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert guard.take_pending() == {"invalid": 7}


def test_command_error_preserves_successful_pipeline_replies(scrape):
    metrics.counter("broken_total", "Broken")
    metrics.counter("healthy_total", "Healthy")
    storage = metrics.storage()
    broken = storage.key("counter", "app_broken_total")
    storage.redis.set(broken, "wrong type")
    metrics.guard.count("invalid", 7)
    with metrics.buffered():
        metrics.inc("broken_total")
        metrics.inc("healthy_total")
    storage.redis.delete(broken)
    metrics.guard.until.clear()
    metrics.inc("healthy_total")
    metrics.inc("healthy_total")
    output = scrape()
    assert "app_healthy_total 3\n" in output
    assert 'app_metrics_dropped_writes_total{reason="invalid"} 7\n' in output
    assert 'app_metrics_dropped_writes_total{reason="redis_unavailable"} 1\n' in output


def test_connection_errors_in_mixed_pipeline_replies(monkeypatch, scrape):
    import time

    import redis

    metrics.counter("events_total", "Events", ["kind"])
    metrics.guard.count("invalid", 7)
    metrics.guard.count("series_limit", 3)
    store = metrics.storage()
    write = store.write

    def mixed(rows, now):
        failed, healthy, invalid, limit = rows
        ok, flushed = write([healthy, limit], now)
        return [redis.ConnectionError("offline"), ok, redis.TimeoutError("timeout"), flushed]

    with monkeypatch.context() as patch:
        patch.setattr(store, "write", mixed)
        with metrics.buffered():
            metrics.inc("events_total", kind="lost")
            metrics.inc("events_total", kind="lost")
            metrics.inc("events_total", kind="healthy")
        assert metrics.guard.until["cooldown"] > time.time()
    metrics.guard.until.clear()
    metrics.inc("events_total", kind="healthy")
    metrics.inc("events_total", kind="healthy")
    output = scrape()
    assert 'app_events_total{kind="healthy"} 3\n' in output
    assert 'app_metrics_dropped_writes_total{reason="redis_unavailable"} 2\n' in output
    assert 'app_metrics_dropped_writes_total{reason="invalid"} 7\n' in output
    assert 'app_metrics_dropped_writes_total{reason="series_limit"} 3\n' in output
    assert "app_metrics_storage_errors_total 2\n" in output


@pytest.mark.parametrize("handles", [False, True], ids=["strings", "handles"])
def test_recording_paths(handles, scrape):
    counter = metrics.counter("orders_total", "Orders", ["channel"])
    gauge = metrics.gauge("depth", "Waiting jobs")
    histogram = metrics.histogram("duration", "Job duration", buckets=[1])

    def record():
        if handles:
            counter.inc(channel="web")
            gauge.set(7)
            gauge.inc(2)
            gauge.dec()
            histogram.observe(0.5)
        else:
            metrics.inc("orders_total", channel="web")
            metrics.set("depth", 7)
            metrics.inc("depth", 2)
            metrics.dec("depth")
            metrics.observe("duration", 0.5)

    with metrics.fake() as fake:
        record()
        fake.assert_incremented("orders_total", 1, channel="web")
        fake.assert_set("depth", 7)
        fake.assert_incremented("depth", 1)
        fake.assert_observed("duration", 1)

    record()
    output = scrape()
    assert 'app_orders_total{channel="web"} 1\n' in output
    assert "app_depth 8\n" in output
    assert 'app_duration_bucket{le="1"} 1\n' in output
    assert "app_duration_sum 0.5\n" in output


def test_invalid_handle_cannot_record_to_dropped_metric(scrape):
    metrics.counter("dropped", "Valid counter").inc()
    metrics.counter("invalid-name", "Invalid counter").inc()
    assert "app_dropped 1\n" in scrape()


def test_names_cannot_end_in_a_newline(configure):
    configure(strict=True)
    with pytest.raises(MetricsError, match="Invalid metric name"):
        metrics.counter("orders_total\n", "Orders")
    with pytest.raises(MetricsError, match="Invalid label name"):
        metrics.counter("orders_total", "Orders", ["channel\n"])


def test_options():
    assert Metrics("shop").options.prefix == "shop_metrics_"
    with pytest.raises(TypeError):
        Metrics("shop", redis_uri="redis://x")


@pytest.mark.parametrize("namespace", ["my-shop", "", "1shop", "shop\n"])
def test_unusable_namespace(namespace):
    with pytest.raises(ValueError, match="namespace"):
        Metrics(namespace)


def test_process_id_callable(configure):
    configure(process_id=lambda: "pod-1")
    assert metrics.process_id() == "pod-1"


def test_nested_registries_keep_their_own_buffers():
    other = Metrics("other", redis_url=metrics.options.redis_url)
    metrics.counter("a_total", "A")
    other.counter("b_total", "B")
    with metrics.buffered():
        other.inc("b_total")
        assert "other_b_total 1" in other.render()
        metrics.inc("a_total")
        assert "app_a_total 1" not in metrics.render()
    assert "app_a_total 1" in metrics.render()


def test_flush_sends_now_and_keeps_buffering():
    metrics.counter("a_total", "A")
    metrics.flush()
    with metrics.buffered():
        metrics.inc("a_total")
        metrics.flush()
        assert "app_a_total 1" in metrics.render()
        metrics.inc("a_total")
        assert "app_a_total 1" in metrics.render()
    assert "app_a_total 2" in metrics.render()


def test_flush_leaves_the_outer_scope_buffered():
    metrics.counter("outer_total", "Outer")
    metrics.counter("inner_total", "Inner")
    with metrics.buffered():
        metrics.inc("outer_total")
        with metrics.buffered():
            metrics.inc("inner_total")
            metrics.flush()
            assert "app_inner_total 1" in metrics.render()
        assert "app_outer_total" not in metrics.render()
    assert "app_outer_total 1" in metrics.render()


def test_custom_logger_receives_reports(caplog):
    down = Metrics("app", redis_url="redis://127.0.0.1:1/0", logger=logging.getLogger("custom"))
    down.counter("orders_total", "Orders placed")
    down.inc("orders_total")
    down.inc("nope")
    assert [r.name for r in caplog.records] == ["custom", "custom"]


def test_imports_without_django():
    code = "import sys, vennacor_metrics; sys.exit(any(m.split('.')[0] in ('django', 'asgiref') for m in sys.modules))"
    assert subprocess.run([sys.executable, "-c", code]).returncode == 0
