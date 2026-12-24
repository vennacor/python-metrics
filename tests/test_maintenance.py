import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Event

import pytest

from vennacor_metrics import MetricsError

from .conftest import fresh, metrics


def test_wipe_one_and_all(scrape):
    metrics.counter("a_total", "A")
    metrics.counter("b_total", "B")
    metrics.inc("a_total")
    metrics.inc("b_total")

    assert metrics.forget("a_total") is True
    assert metrics.forget("a_total") is False
    assert "app_a_total" not in scrape()
    assert "app_b_total 1" in scrape()

    metrics.wipe()
    assert scrape() == "\n"


def test_forget_resolves_exact_names_before_prefixed_short_names(scrape):
    for name in ("sample", "app_sample"):
        metrics.counter(name, "Sample")
        metrics.inc(name)
    assert metrics._stored_name("app_sample") == "app_sample"
    assert metrics.forget("app_sample")
    assert "app_app_sample 1" in scrape()
    del metrics.definitions["app_sample"]
    assert metrics._stored_name("app_sample") == "app_app_sample"
    assert metrics.forget("app_sample")
    assert scrape() == "\n"


def test_stored_name_without_a_namespace(configure):
    configure(namespace="")
    assert metrics._stored_name("_sample") == "_sample"


def test_prune_removes_stale_series(scrape):
    metrics.histogram("work_seconds", "Work", ["kind"], [1])
    metrics.observe("work_seconds", 0.5, kind="old")
    metrics.observe("work_seconds", 0.5, kind="new")
    series = metrics.storage().series_key("app_work_seconds")
    metrics.storage().redis.zadd(series, {'["old"]': time.time() - 2 * 86400})

    assert metrics.prune(timedelta(days=1)) == 1

    output = scrape()
    assert 'kind="old"' not in output
    assert 'app_work_seconds_count{kind="new"} 1' in output


def test_prune_keeps_series_on_the_cutoff(monkeypatch):
    monkeypatch.setattr(time, "time", lambda: 1000.5)
    metrics.counter("c", "C", ["a"])
    store = metrics.storage()
    series = store.series_key("app_c")
    for label in ("before", "on"):
        metrics.inc("c", a=label)
    store.redis.zadd(series, {'["before"]': 939, '["on"]': 940})

    assert metrics.prune(timedelta(seconds=60)) == 1
    assert store.redis.zrange(series, 0, -1) == [b'["on"]']


@pytest.mark.parametrize("window", [timedelta(0), timedelta(seconds=-1)])
def test_prune_needs_a_positive_window(window):
    with pytest.raises(ValueError):
        metrics.prune(window)


def test_collect_runs_due_gauges_once_per_minute(scrape):
    metrics.gauge("pending_invoices", "Unpaid invoices").collect(lambda: 12)
    metrics.gauge("jobs_waiting", "Jobs waiting", ["queue"]).collect(
        lambda: [(3, {"queue": "default"}), (1, {"queue": "mail"})], every=timedelta(minutes=5)
    )
    metrics.gauge("broken", "Broken").collect(lambda: 1 / 0)
    at = 1_800_000_000

    assert {"pending_invoices", "jobs_waiting", "broken"} <= set(metrics.collect(at))
    assert metrics.collect(at) == []
    collected = metrics.collect(at + 60)
    assert {"pending_invoices", "broken"} <= set(collected)
    assert "jobs_waiting" not in collected

    output = scrape()
    assert "app_pending_invoices 12\n" in output
    assert 'app_jobs_waiting{queue="default"} 3' in output
    assert 'app_metrics_collect_failures_total{gauge="broken"} 2' in output
    assert 'app_metrics_collect_last_success_timestamp_seconds{gauge="pending_invoices"}' in output


def test_redefining_a_gauge_keeps_its_collector(scrape):
    metrics.gauge("queued", "Queued").collect(lambda: Decimal("4.5"))
    metrics.gauge("queued", "Jobs queued")
    metrics.gauge("queued", "Queued", ["bad-label"])

    metrics.collect(1_800_000_000)
    assert "app_queued 4.5\n" in scrape()


def test_collect_records_to_the_fake(metrics_fake):
    metrics.storage().lock("collect:30000000", 120)
    metrics.gauge("queued", "Queued").collect(lambda: 4)

    metrics.collect(1_800_000_000)
    metrics_fake.assert_set("queued", 4)

    metrics.gauge("queued", "Queued").collect(lambda: [(4, {"wrong": "x"})])
    with pytest.raises(MetricsError):
        metrics.collect(1_800_000_000)


def test_collect_counts_storage_failures(scrape, monkeypatch):
    def down(*args):
        raise ConnectionError

    metrics.gauge("flaky", "Flaky").collect(lambda: 1)
    monkeypatch.setattr(metrics.storage(), "replace_gauge", down)
    metrics.collect(1_800_000_000)

    output = scrape()
    assert 'app_metrics_collect_failures_total{gauge="flaky"} 1' in output
    assert 'last_success_timestamp_seconds{gauge="flaky"}' not in output


def test_snapshot_limits_index_and_prune(scrape):
    registry = fresh()
    rows = [(1, {"k": "a"}), (2, {"k": "a"})]
    registry.gauge("snapshot", "Snapshot", ["k"]).collect(lambda: rows)
    registry.options.series_limits = {"snapshot": 1}
    at = 1_800_000_000
    store = registry.storage()
    key = store.series_key("app_snapshot")
    registry.collect(at)
    assert 'app_snapshot{k="a"} 2' in scrape()
    assert store.redis.zcard(key) == 1
    rows.append((3, {"k": "b"}))
    before = store.redis.zrange(key, 0, -1, withscores=True)
    registry.collect(at + 60)
    assert store.redis.zrange(key, 0, -1, withscores=True) == before
    assert 'app_snapshot{k="b"}' not in scrape()
    registry.options.series_limits = {"snapshot": 0}
    store.redis.delete(key)
    registry.collect(at + 120)
    assert store.redis.zcard(key) == 2
    store.redis.zadd(key, {'["a"]': 0})
    metrics.prune(timedelta(days=1))
    assert 'app_snapshot{k="a"}' not in scrape()
    assert 'app_snapshot{k="b"} 3' in scrape()
    rows.clear()
    registry.collect(at + 180)
    assert store.redis.zcard(key) == 0
    assert 'app_snapshot{k=' not in scrape()


@pytest.mark.parametrize("new_fails", [False, True])
def test_overlapping_collectors_keep_latest_success(scrape, new_fails):
    old, new = fresh(), fresh()
    entered, release = Event(), Event()

    def slow():
        entered.set()
        assert release.wait(5)
        return 5

    def fast():
        if new_fails:
            raise ValueError("collection failed")
        return 20

    old.gauge("snapshot", "Snapshot").collect(slow)
    new.gauge("snapshot", "Snapshot").collect(fast)
    at = 1_800_000_000
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(old.collect, at)
        try:
            assert entered.wait(5)
            new.collect(at + 180)
            before = scrape()
        finally:
            release.set()
        future.result(timeout=5)
    after = scrape()
    if new_fails:
        assert "app_snapshot 5\n" in after
    else:
        assert "app_snapshot 20\n" in after
        assert before == after


def test_strict_collect_outcomes(monkeypatch):
    monkeypatch.setattr(time, "time", lambda: 1_800_000_000.0)
    monkeypatch.setattr(metrics, "gauges", {})
    assert metrics.collect(strict=True) == []
    metrics.gauge("works", "Works").collect(lambda: 1)
    assert metrics.collect(strict=True) == ["works"]
    assert metrics.collect(strict=True) is None
    monkeypatch.setattr(metrics.storage(), "lock", lambda *args: True)
    metrics.gauge("broken", "Broken").collect(lambda: 1 / 0)
    with pytest.raises(MetricsError, match="Failed to collect: broken"):
        metrics.collect(strict=True)
    del metrics.gauges["works"]
    with pytest.raises(MetricsError, match="Failed to collect: broken"):
        metrics.collect(strict=True)
    assert metrics.collect() == ["broken"]


def test_claimed_minute():
    metrics.gauge("depth", "Depth").collect(lambda: 1)
    metrics.storage().lock("collect:30000000", 120)
    assert metrics.collect(1_800_000_000, strict=True) is None
    assert metrics.collect(1_800_000_000) == []


def test_half_hour_collector_reports_idle_scheduler_ticks(scrape):
    registry = fresh()
    registry.gauge("slow", "Slow").collect(lambda: 1, every=timedelta(minutes=30))
    assert registry.collect(1800) == ["slow"]
    assert registry.collect(1860) == []
    assert "app_metrics_collect_last_run_timestamp_seconds 1860" in scrape()
