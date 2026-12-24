import contextvars
import math
import os
import sys
import threading
import time
import weakref
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from celery import signals

from vennacor_metrics import Metrics, MetricsError, process
from vennacor_metrics.metrics import Buffer
from vennacor_metrics.process import connect, instrument_process

from .conftest import fresh, metrics
from .test_background import fail_to_start, requires_fork, run_in_thread, run_script

pytestmark = pytest.mark.usefixtures("unowned_process")
PROC_GAUGES = {"process_virtual_memory_bytes", "process_resident_memory_bytes", "process_start_time_seconds", "process_open_fds"}


def options(**changes):
    return SimpleNamespace(**{"process": True, "process_interval": 15, "heartbeat": False, "heartbeat_interval": 15, **changes})


def send_everything():
    return [response for signal, kwargs in [
        (signals.worker_process_init, {}),
        (signals.worker_ready, {"sender": Mock()}),
        (signals.beat_init, {}),
        (signals.task_prerun, {}),
        (signals.worker_process_shutdown, {}),
        (signals.worker_shutdown, {}),
    ] for _, response in signal.send(**{"sender": None, **kwargs})]


def assert_idle():
    assert process._metrics is process._options is None
    process.activity()
    process.other_start()
    process.start()
    with process.web_request():
        pass
    assert send_everything() == [None] * sum(len(s.receivers) for s in process_signals())
    assert process._thread is process._role is None
    assert not process._stop.is_set()


def process_signals():
    return (signals.worker_process_init, signals.worker_ready, signals.beat_init, signals.task_prerun,
            signals.worker_process_shutdown, signals.worker_shutdown)


def test_nothing_happens_before_instrumenting(metrics_fake):
    assert_idle()
    metrics_fake.assert_nothing_recorded()
    assert metrics.definitions.keys().isdisjoint({*process.GAUGES, process.HEARTBEAT})


def test_enabling_starts_no_thread():
    instrument_process(metrics)
    assert process._thread is None
    process.activity()
    assert process._thread.is_alive()
    assert process._thread.name == "vennacor-metrics-process"
    assert process._thread.daemon


def test_first_activity_samples_the_process(monkeypatch, scrape):
    monkeypatch.setattr(process, "_run", process.refresh)
    instrument_process(metrics)
    process.activity()
    process._thread.join(timeout=5)
    output = scrape()
    expected = set(process.GAUGES)
    try:
        import resource

        if resource.getrlimit(resource.RLIMIT_NOFILE)[0] == resource.RLIM_INFINITY:
            expected.remove("process_max_fds")
    except (ImportError, OSError, ValueError):
        expected.remove("process_max_fds")
    if not process.PROC.exists():
        expected -= PROC_GAUGES
    for name in expected:
        assert f'app_{name}{{process="{metrics.process_id()}"' in output
        assert metrics.definitions[name].expires == 45
    assert process.HEARTBEAT not in metrics.definitions


def test_concurrent_activity_starts_one_sampler(monkeypatch):
    pids = []
    monkeypatch.setattr(process, "_run", lambda: pids.append(metrics.process_id()))
    instrument_process(metrics)
    barrier = threading.Barrier(12)

    def request(_):
        barrier.wait(5)
        process.activity()

    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(request, range(12)))
    process._thread.join(timeout=5)
    assert pids == [metrics.process_id()]


@requires_fork
def test_child_starts_its_own_sampler():
    run_script("""
        import time
        from tests.conftest import metrics
        from vennacor_metrics import process

        process.instrument_process(metrics, heartbeat=True)
        process.activity("parent")
        sampler, stop, options = process._thread, process._stop, process._options
        assert sampler.is_alive() and process._next_heartbeat

        def sampled():
            series = f'app_python_info{{process="{metrics.process_id()}"'
            while series not in metrics.render():
                time.sleep(0.05)

        sampled()
        locked, release = threading.Event(), threading.Event()

        def hold():
            with process._lock:
                locked.set()
                release.wait(10)

        holder = threading.Thread(target=hold)
        holder.start()
        assert locked.wait(5)
        stop.set()
        pid = os.fork()
        if pid == 0:
            status = 1
            try:
                signal.alarm(10)
                assert process._thread is process._role is None and not process._next_heartbeat
                assert process._metrics is metrics and process._options is options
                assert not process._stop.is_set()
                process.activity("child")
                process.activity("late")
                assert process._thread.is_alive() and process._thread is not sampler
                sampled()
                status = 0
            finally:
                os._exit(status)
        finish(pid)
        release.set()
        holder.join(5)
        assert process._thread is sampler and process._role == "parent"
    """)
    output = metrics.render()
    assert output.count('role="parent"') == output.count('role="child"') == 1
    assert 'role="late"' not in output


@pytest.mark.skipif(not hasattr(os, "register_at_fork"), reason="requires fork hooks")
def test_connecting_registers_no_fork_hook(monkeypatch):
    register = Mock()
    monkeypatch.setattr(os, "register_at_fork", register)
    connect(metrics, options())
    connect(metrics, options())
    register.assert_not_called()


def test_missing_proc(monkeypatch, tmp_path, metrics_fake):
    monkeypatch.setattr(process, "PROC", tmp_path)
    instrument_process(metrics)
    process.refresh()
    sampled = {name for _, name, _, _ in metrics_fake.records}
    assert {"python_info", "python_gc_collections_total", "process_cpu_seconds_total"} <= sampled
    assert sampled.isdisjoint(PROC_GAUGES)


def test_redis_outage_discards_each_batch_and_recovers(monkeypatch, caplog):
    caplog.set_level("CRITICAL", logger="vennacor_metrics")
    instrument_process(metrics)
    now = 1_800_000_000
    monkeypatch.setattr(time, "time", lambda: now)
    buffers = []
    original_flush = Buffer.flush

    def flush(buffer):
        buffers.append(weakref.ref(buffer))
        return original_flush(buffer)

    monkeypatch.setattr(Buffer, "flush", flush)
    storage = metrics.storage()
    write = storage.write
    attempts = 0

    def unavailable(rows, timestamp):
        nonlocal attempts
        attempts += 1
        raise ConnectionError

    monkeypatch.setattr(storage, "write", unavailable)
    for _ in range(100):
        process.refresh()
        now += 15
    assert attempts == 50
    assert metrics._buffer.get() is None
    assert all(ref() is None for ref in buffers)
    monkeypatch.setattr(storage, "write", write)
    process.refresh()
    assert storage.redis.zcard(storage.series_key("app_python_info")) == 1


@pytest.mark.parametrize("interval", [0, -1, True, math.nan, math.inf, "15", None, 1e300, 1e308, pytest.param(10**400, id="huge"), 1e-9])
def test_bad_interval_can_be_corrected(interval):
    with pytest.raises(ValueError, match="process_interval"):
        instrument_process(metrics, process_interval=interval)
    assert_idle()
    instrument_process(metrics, process_interval=5)
    assert metrics.definitions["python_info"].expires == 15


@pytest.mark.parametrize("interval", [0, 1e300])
def test_bad_heartbeat_interval_defines_nothing(interval):
    with pytest.raises(ValueError, match="heartbeat_interval"):
        instrument_process(metrics, heartbeat=True, heartbeat_interval=interval)
    assert_idle()
    assert metrics.definitions.keys().isdisjoint({*process.GAUGES, process.HEARTBEAT})


def test_interval_of_a_disabled_part_is_ignored():
    instrument_process(metrics, process=False, process_interval=0, heartbeat_interval=0)
    process.activity()
    assert process._thread is None
    assert metrics.definitions.keys().isdisjoint({*process.GAUGES, process.HEARTBEAT})


def test_repeat_call_defines_and_keeps_the_options_in_use():
    live = options(process_interval=60)
    connect(metrics, live)
    for name in process.GAUGES:
        del metrics.definitions[name], metrics.gauges[name]
    before = [list(signal.receivers) for signal in process_signals()]
    instrument_process(metrics, process_interval=5)
    assert process._options is live
    assert metrics.definitions["python_info"].expires == 180
    assert [list(signal.receivers) for signal in process_signals()] == before
    with pytest.raises(ValueError, match="process_interval"):
        instrument_process(metrics, process_interval=0)
    assert process._options is live


def test_another_registry_is_rejected_before_anything_happens():
    instrument_process(metrics)
    live = process._options
    other = Metrics("other")
    for refused in (lambda: instrument_process(other), lambda: connect(other, options())):
        with pytest.raises(ValueError, match="registry"):
            refused()
    assert other.definitions == other.gauges == {}
    assert process._metrics is metrics and process._options is live


def test_registries_racing_to_own_the_process(monkeypatch):
    first, second = Metrics("first"), Metrics("second")
    entered, release = Event(), Event()
    gauge = first.gauge

    def slow_gauge(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return gauge(*args, **kwargs)

    monkeypatch.setattr(first, "gauge", slow_gauge)
    with ThreadPoolExecutor(max_workers=2) as pool:
        winner = pool.submit(instrument_process, first)
        assert entered.wait(5)
        loser = pool.submit(instrument_process, second)
        try:
            time.sleep(0.05)
            assert not loser.done()
        finally:
            release.set()
        winner.result(5)
        with pytest.raises(ValueError, match="registry"):
            loser.result(5)
    assert process._metrics is first
    assert second.definitions == {}


def test_failed_define_leaves_the_process_free():
    broken = fresh(strict=True)
    broken.counter("python_info", "Taken")
    with pytest.raises(MetricsError):
        instrument_process(broken)
    assert_idle()
    assert not any(signal.receivers for signal in process_signals())
    instrument_process(metrics)
    assert process._metrics is metrics


def test_failed_connect_leaves_the_process_free(monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(signals.worker_shutdown, "connect", Mock(side_effect=RuntimeError))
        with pytest.raises(RuntimeError):
            instrument_process(fresh(), heartbeat=True)
    assert signals.worker_process_init.receivers
    assert_idle()
    instrument_process(metrics)
    assert process._metrics is metrics


def test_missing_celery(monkeypatch):
    for name in [name for name in sys.modules if name.partition(".")[0] == "celery"]:
        monkeypatch.setitem(sys.modules, name, None)
    instrument_process(metrics, heartbeat=True)
    process.activity()
    assert process._thread.is_alive()


def test_only_tasks_start_the_sampler_without_heartbeats():
    instrument_process(metrics)
    signals.worker_ready.send(sender=Mock())
    signals.worker_process_init.send(sender=None)
    signals.beat_init.send(sender=None)
    assert process._thread is process._role is None
    signals.task_prerun.send(sender=None)
    assert process._thread.is_alive()
    signals.worker_shutdown.send(sender=None)
    assert not process._stop.is_set()


def test_other_start_needs_a_part_switched_on():
    live = options()
    connect(metrics, live)
    live.process = False
    process.other_start()
    assert process._thread is process._role is None
    live.process = True
    process.other_start()
    assert process._thread.is_alive()


def test_thread_that_cannot_start_is_tried_again(monkeypatch, caplog):
    instrument_process(metrics, heartbeat=True)
    with monkeypatch.context() as patch:
        patch.setattr(Thread, "start", fail_to_start)
        for _ in range(3):
            process.activity()
            signals.task_prerun.send(sender=None)
        assert process._thread is None
    assert [r.message for r in caplog.records] == ["Could not start the process metrics thread."]
    assert process._next_heartbeat
    process.activity()
    assert process._thread.is_alive()


def test_activity_interrupting_a_start_on_its_own_thread(monkeypatch):
    instrument_process(metrics)
    starts = []

    def interrupted(thread):
        starts.append(thread)
        process.activity()

    with monkeypatch.context() as patch:
        patch.setattr(Thread, "start", interrupted)
        process.activity()
    assert len(starts) == 1
    process._thread = None


def test_unreadable_options_never_reach_the_app(caplog):
    class Broken:
        ready = False

        def __getattr__(self, name):
            if self.ready:
                raise KeyError(name)
            return getattr(options(heartbeat=True), name)

    broken = Broken()
    connect(metrics, broken)
    broken.ready = True
    process.activity()
    process.other_start()
    with process.web_request():
        pass
    assert send_everything() == [None] * 6
    assert process._thread is None
    assert caplog.records


def run_sampler(monkeypatch, waits, on_wait=None):
    clock = SimpleNamespace(now=100.0, waited=[])
    monkeypatch.setattr(time, "monotonic", lambda: clock.now)

    def wait(seconds):
        clock.waited.append(seconds)
        clock.now += seconds
        if on_wait:
            on_wait(len(clock.waited))
        if len(clock.waited) == waits:
            process._stop.set()

    monkeypatch.setattr(process._stop, "wait", wait)
    contextvars.copy_context().run(process._run)
    return clock.waited


def test_interval_is_read_when_used(monkeypatch):
    live = options()
    connect(metrics, live)
    sample = Mock()
    monkeypatch.setattr(process, "refresh", sample)
    assert run_sampler(monkeypatch, 3, lambda _: setattr(live, "process_interval", 5)) == [15, 5, 5]
    assert sample.call_count == 3


def test_sampler_survives_being_switched_off_and_on(monkeypatch):
    live = options()
    connect(metrics, live)
    sample = Mock()
    monkeypatch.setattr(process, "refresh", sample)
    assert run_sampler(monkeypatch, 4, lambda n: setattr(live, "process", n >= 3)) == [15, 60, 60, 15]
    assert sample.call_count == 2


@pytest.mark.parametrize("name", ["process_interval", "heartbeat_interval"])
@pytest.mark.parametrize("interval", [0, math.nan, "15"])
def test_sampler_slows_down_when_an_interval_turns_bad(monkeypatch, caplog, name, interval):
    live = options(heartbeat=True)
    connect(metrics, live)
    monkeypatch.setattr(process, "refresh", Mock())
    process._role = "web"
    setattr(live, name, interval)
    assert run_sampler(monkeypatch, 3) == [1, 1, 1]
    assert len(caplog.records) == 1


@pytest.mark.parametrize("bad, message, beats, samples", [
    ("heartbeat_interval", "Could not record process heartbeat.", 0, 5),
    ("process_interval", "Could not sample process metrics.", 5, 0),
])
def test_one_bad_interval_leaves_the_other_part_running(monkeypatch, caplog, metrics_fake, bad, message, beats, samples):
    live = options(heartbeat=True)
    connect(metrics, live)
    monkeypatch.setattr(process, "refresh", Mock())
    monkeypatch.setattr(time, "time", lambda: 1_800_000_000 + time.monotonic())
    process._role = "web"
    setattr(live, bad, 0)
    assert run_sampler(monkeypatch, 61) == [1] * 61
    assert process.refresh.call_count == samples
    assert len(metrics_fake.records) == beats
    assert [r.message for r in caplog.records] == [message] * 2


def test_failed_sample_is_logged_once_and_retried(monkeypatch, caplog):
    instrument_process(metrics)
    monkeypatch.setattr(process, "refresh", Mock(side_effect=[ValueError("no"), ValueError("no"), None]))
    run_sampler(monkeypatch, 5)
    assert process.refresh.call_count == 3
    assert [r.message for r in caplog.records] == ["Could not sample process metrics."]


def test_sampler_ignores_an_inherited_buffer(monkeypatch, scrape):
    instrument_process(metrics, heartbeat=True)
    process._role = "web"
    monkeypatch.setattr(process._stop, "wait", lambda _: process._stop.set())
    with metrics.buffered() as buffer:
        run_in_thread(contextvars.copy_context().run, process._run)
        assert buffer.count == 0
        output = scrape()
    assert "app_process_last_seen_timestamp_seconds{" in output
    assert "app_python_info{" in output
