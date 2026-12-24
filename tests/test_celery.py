import contextvars
import gc
import sys
import time
from threading import Thread
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from celery import current_app, signals
from celery.app.task import Context
from celery.contrib.testing.worker import start_worker

from vennacor_metrics import Metrics, MetricsError, celery
from vennacor_metrics.celery import connect, define, instrument_celery

from .conftest import app, fresh, metrics
from .test_background import requires_fork, run_script

SIGNALS = [getattr(signals, name) for name in (
    "before_task_publish", "task_prerun", "task_received", "task_failure",
    "task_revoked", "task_rejected", "task_unknown", "task_postrun",
)]


@app.task(name="tests.add")
def add(x, y):
    return x + y


@app.task(name="tests.fail")
def fail():
    raise ValueError("no")


@app.task(name="tests.flaky", bind=True, max_retries=1, default_retry_delay=0)
def flaky(self):
    if self.request.retries == 0:
        raise self.retry()
    return "ok"


def settled(scrape, *expected):
    for _ in range(100):
        output = scrape()
        if all(e in output for e in expected):
            break
        time.sleep(0.05)
    return output


def task(i):
    return SimpleNamespace(name="tests.job", request=Context(id=str(i), task="tests.job", retries=0,
                           delivery_info={"routing_key": "batch"}))


def prerun(t):
    return signals.task_prerun.send(add, task=t, task_id=t.request.id)


def postrun(t):
    return signals.task_postrun.send(add, task=t, task_id=t.request.id, state="SUCCESS")


def receivers():
    return [list(signal.receivers) for signal in SIGNALS]


def options(**changes):
    return SimpleNamespace(**{"queue": True, "schedule": True, "queue_backlog": ["backlog"], "buffer": False, **changes})


@pytest.fixture(scope="module")
def worker():
    with app.connection() as connection:
        connection.default_channel.client.flushdb()
    with start_worker(app, perform_ping_check=False, pool="solo", loglevel="WARNING"):
        yield
        # A result collected after the worker stops leaks a Redis connection.
        gc.collect()


@pytest.fixture
def restore(monkeypatch):
    for name in ("_metrics", "_options", "_on_start", "_on_finish"):
        monkeypatch.setattr(celery, name, getattr(celery, name))


@pytest.fixture
def unowned(restore, monkeypatch):
    for name in ("_metrics", "_options", "_on_start", "_on_finish"):
        monkeypatch.setattr(celery, name, None)
    for signal in SIGNALS:
        monkeypatch.setattr(signal, "receivers", [])


@pytest.fixture
def write(monkeypatch):
    write = Mock(wraps=metrics.storage().write)
    monkeypatch.setattr(metrics.storage(), "write", write)
    return write


def written(write):
    return [{row[0].short_name for row in call.args[0]} for call in write.call_args_list]


def test_celery_tasks(worker, scrape):
    add.delay(1, 2).get(timeout=10)
    with pytest.raises(ValueError):
        fail.delay().get(timeout=10)
    flaky.delay().get(timeout=10)

    output = settled(scrape, 'job_class="tests.fail",status="failed"', 'job_class="tests.flaky",status="processed"')
    assert 'app_queue_job_duration_seconds_count{queue="celery",job_class="tests.add",status="processed"} 1' in output
    assert 'app_queue_job_duration_seconds_count{queue="celery",job_class="tests.fail",status="failed"} 1' in output
    assert 'app_queue_job_duration_seconds_count{queue="celery",job_class="tests.flaky",status="released"} 1' in output
    assert 'app_queue_job_duration_seconds_count{queue="celery",job_class="tests.flaky",status="processed"} 1' in output
    assert 'app_queue_job_wait_seconds_count{queue="celery",job_class="tests.add"} 1' in output
    assert 'app_queue_job_wait_seconds_count{queue="celery",job_class="tests.flaky"} 1' in output


def test_celery_wait_counts_from_the_eta(worker, scrape):
    add.apply_async((1, 2), countdown=1).get(timeout=10)

    output = settled(scrape, 'job_class="tests.add",le="1"')
    assert 'app_queue_job_wait_seconds_bucket{queue="celery",job_class="tests.add",le="1"} 1' in output


def test_celery_beat_tasks(worker, scrape):
    add.apply_async((1, 2), headers={"celery_beat_task": True}).get(timeout=10)
    with pytest.raises(ValueError):
        fail.apply_async(headers={"celery_beat_task": True}).get(timeout=10)

    output = settled(scrape, 'task="tests.add",status="success"', 'task="tests.fail",status="failed"')
    assert 'app_schedule_task_runs_total{task="tests.add",status="success"} 1' in output
    assert 'app_schedule_task_runs_total{task="tests.fail",status="failed"} 1' in output
    assert 'app_schedule_task_last_success_timestamp_seconds{task="tests.fail"}' not in output
    stamp = float(output.split('app_schedule_task_last_success_timestamp_seconds{task="tests.add"} ')[1].split()[0])
    assert abs(stamp - time.time()) < 30


def test_backlog_reads_the_broker(scrape):
    with app.connection() as connection:
        client = connection.default_channel.client
        client.delete("backlog")
        try:
            for age in (100, 10):
                add.apply_async((1, 2), queue="backlog", headers={"metrics_published_at": time.time() - age})
            metrics.collect()
            output = scrape()
        finally:
            client.delete("backlog")
    assert 'app_queue_size{connection="celery",queue="backlog",state="pending"} 2' in output
    assert 'app_queue_backlog_sample_up{connection="celery",queue="backlog"} 1' in output
    age = float(output.split('app_queue_oldest_pending_job_age_seconds{connection="celery",queue="backlog"} ')[1].split()[0])
    assert 100 <= age < 110


def test_backlog_age_with_a_key_prefix(monkeypatch, scrape):
    def connect():
        return app.connection(transport_options={"global_keyprefix": "shop:"})

    monkeypatch.setattr(current_app, "connection_for_read", connect)
    with connect() as connection:
        try:
            add.apply_async((1, 2), queue="backlog", headers={"metrics_published_at": time.time() - 100}, connection=connection)
            metrics.collect()
        finally:
            connection.default_channel.client.delete("backlog")
    age = float(scrape().split('app_queue_oldest_pending_job_age_seconds{connection="celery",queue="backlog"} ')[1].split()[0])
    assert 100 <= age < 110


def test_partial_backlog_reports_coverage_and_recovers(monkeypatch, scrape):
    monkeypatch.setattr(celery._options, "queue_backlog", ["healthy", "flaky"])
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.transport.driver_type = "redis"
    channel = connection.channel.return_value.__enter__.return_value
    monkeypatch.setattr(current_app, "connection_for_read", lambda: connection)
    monkeypatch.setattr(celery, "_oldest_age", lambda *args: 0)
    depths = {"healthy": 5, "flaky": 5}
    channel._size.side_effect = depths.__getitem__
    store = metrics.storage()
    index = store.series_key("app_queue_size")
    stamp = store.key("gauge", "app_metrics_collect_last_success_timestamp_seconds")

    def collect(at):
        celery._sampled.clear()
        metrics.collect(at)
        return scrape()

    at = 1_800_000_000
    collect(at)
    before = store.redis.hget(stamp, '["queue_size"]')
    assert before and store.redis.zcard(index) == 2
    del depths["flaky"]
    depths["healthy"] = 0
    output = collect(at + 60)
    assert 'app_queue_size{connection="celery",queue="healthy",state="pending"} 0' in output
    assert 'app_queue_size{connection="celery",queue="flaky"' not in output
    assert 'app_queue_backlog_sample_up{connection="celery",queue="flaky"} 0' in output
    assert store.redis.zcard(index) == 1
    connection.__enter__.side_effect = ConnectionError
    output = collect(at + 180)
    assert 'app_queue_size{' not in output
    assert 'app_queue_backlog_sample_up{connection="celery",queue="healthy"} 0' in output
    assert 'app_metrics_collect_failures_total{gauge="queue_size"} 2' in output
    assert store.redis.hget(stamp, '["queue_size"]') == before
    assert store.redis.zcard(index) == 0
    connection.__enter__.side_effect = None
    depths["flaky"] = 9
    recovered = collect(at + 240)
    assert 'app_queue_size{connection="celery",queue="flaky",state="pending"} 9' in recovered
    assert store.redis.hget(stamp, '["queue_size"]') != before
    assert store.redis.zcard(index) == 2
    del depths["flaky"]
    output = collect(at + 120)
    assert 'app_queue_backlog_sample_up{connection="celery",queue="flaky"} 1' in output
    assert 'app_queue_size{connection="celery",queue="flaky",state="pending"} 9' in output
    assert store.redis.zcard(index) == 2


def test_one_registry_owns_celery():
    before = receivers(), dict(vars(celery))
    instrument_celery(metrics, queue=False, buffer=True, on_start=Mock())
    other = Metrics("other")
    for refused in (lambda: instrument_celery(other), lambda: define(other, options()), lambda: connect(other, options())):
        with pytest.raises(ValueError):
            refused()
    assert other.definitions == other.gauges == {}
    assert (receivers(), dict(vars(celery))) == before


def test_only_one_of_two_racing_registries_is_accepted(unowned, monkeypatch):
    connect_signal = signals.before_task_publish.connect

    def slow(*args, **kwargs):
        time.sleep(0.1)
        return connect_signal(*args, **kwargs)

    monkeypatch.setattr(signals.before_task_publish, "connect", slow)
    accepted, rejected = [], []

    def claim(registry):
        try:
            instrument_celery(registry)
            accepted.append(registry)
        except ValueError:
            rejected.append(registry)

    threads = [Thread(target=claim, args=(Metrics(name),)) for name in ("one", "two")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(5)
    assert len(accepted) == len(rejected) == 1
    assert celery._metrics is accepted[0]
    assert not rejected[0].definitions


def test_instrumenting_after_connect_defines_from_the_options_in_use(unowned):
    registry, live, start, finish = fresh(), options(queue_backlog=[]), Mock(), Mock()
    connect(registry, live, start, finish)
    instrument_celery(registry, queue=False, queue_backlog=["ignored"])
    assert {"queue_job_duration_seconds", "schedule_task_runs_total"} <= set(registry.definitions)
    assert "queue_size" not in registry.definitions
    assert (celery._options, celery._on_start, celery._on_finish) == (live, start, finish)


def test_backlog_collectors_keep_their_registry_and_options(unowned, monkeypatch):
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.transport.driver_type = "redis"
    connection.channel.return_value.__enter__.return_value._size.return_value = 5
    monkeypatch.setattr(current_app, "connection_for_read", lambda: connection)
    monkeypatch.setattr(celery, "_oldest_age", lambda *args: 0)
    now = 1_800_000_000
    monkeypatch.setattr(time, "time", lambda: now)

    def sampled(registry):
        return {labels["queue"] for name in ("queue_size", "queue_oldest_pending_job_age_seconds", "queue_backlog_sample_up")
                for _, labels in registry.gauges[name].callback()}

    first, second = fresh(), fresh()
    live = options(queue_backlog=["first"])
    with monkeypatch.context() as patch:
        patch.setattr(signals.task_postrun, "connect", Mock(side_effect=RuntimeError))
        define(first, live)
        with pytest.raises(RuntimeError):
            connect(first, live)
    assert sampled(first) == {"first"}
    instrument_celery(second, queue_backlog=["second"])
    assert sampled(second) == {"second"}
    assert sampled(first) == {"first"}
    assert connection.__enter__.call_count == 2
    live.queue_backlog = ["changed"]
    now += 60
    assert sampled(first) == {"changed"}

    connection.__enter__.side_effect = ConnectionError
    now += 60
    second.guard.once("backlog:connection", 3600)
    sampled(first)
    assert "backlog:connection" in first.guard.until


def test_owner_can_connect_again(restore):
    before = receivers()
    live = options()
    connect(metrics, live)
    assert receivers() == before
    assert celery._options is live


def test_failed_define_leaves_celery_free(unowned):
    broken = fresh(strict=True)
    broken.counter("queue_size", "Taken")
    with pytest.raises(MetricsError):
        instrument_celery(broken, queue_backlog=["backlog"])
    assert celery._metrics is celery._options is None
    assert not any(receivers())
    assert not any(gauge.callback for gauge in broken.gauges.values())

    other = Metrics("other")
    instrument_celery(other)
    assert celery._metrics is other


def test_failed_connect_leaves_celery_free(unowned, monkeypatch):
    with monkeypatch.context() as patch:
        patch.setattr(signals.task_postrun, "connect", Mock(side_effect=RuntimeError))
        with pytest.raises(RuntimeError):
            instrument_celery(fresh(), buffer=True, on_start=Mock())
    assert celery._metrics is celery._options is celery._on_start is None
    t = task("early")
    sent = prerun(t)
    sent += signals.task_received.send(None, request=t.request)
    sent += signals.task_revoked.send(None, request=t.request)
    sent += signals.task_rejected.send(None, message=t.request)
    assert [response for _, response in sent] == [None] * 4
    assert not celery._running

    instrument_celery(metrics)
    assert celery._metrics is metrics
    assert postrun(t)[0][1] is None


def test_missing_celery(unowned, monkeypatch):
    for name in [name for name in sys.modules if name.partition(".")[0] == "celery"]:
        monkeypatch.setitem(sys.modules, name, None)
    registry = fresh()
    with pytest.raises(ImportError):
        instrument_celery(registry)
    assert registry.definitions == {}
    define(registry, options())
    assert {"queue_job_duration_seconds", "schedule_task_runs_total", "queue_size"} <= set(registry.definitions)
    with pytest.raises(ImportError):
        connect(registry, options())
    assert celery._metrics is None


def test_disabled_metrics(unowned, write):
    registry = fresh()
    registry._storage = metrics.storage()
    instrument_celery(registry, queue=False)
    assert registry.definitions == {}
    t = task("off")
    t.request.update(celery_beat_task=True, metrics_published_at=1.0)
    sent = signals.task_received.send(None, request=t.request) + prerun(t) + postrun(t)
    sent += signals.task_revoked.send(None, request=t.request) + signals.task_rejected.send(None, message=t.request)
    assert [response for _, response in sent] == [None] * 5
    assert write.call_count == 0
    assert registry.guard.take_pending() == {}


def test_finish_hook_runs_before_the_flush(restore, write):
    metrics.counter("hook_total", "Hook")
    finish = Mock(side_effect=lambda *args: metrics.inc("hook_total"))
    connect(metrics, options(buffer=True), lambda: "started", finish)
    t = task("hook")
    prerun(t)
    assert write.call_count == 0
    postrun(t)
    finish.assert_called_once_with("started", "tests.job")
    names = [names for names in written(write) if names != {"queue_jobs_in_progress"}]
    assert len(names) == 1
    assert {"hook_total", "queue_job_duration_seconds"} <= names[0]
    assert metrics._buffer.get() is None


@pytest.mark.parametrize("buffer", [False, True])
@pytest.mark.parametrize("failing", ["start", "finish"])
def test_failing_hook_keeps_the_job_metrics(restore, scrape, caplog, failing, buffer):
    start, finish = Mock(return_value="started"), Mock()
    {"start": start, "finish": finish}[failing].side_effect = RuntimeError("hook")
    connect(metrics, options(buffer=buffer), start, finish)
    for i in range(2):
        t = task(i)
        t.request.metrics_published_at = time.time()
        sent = prerun(t)
        assert celery._counts["batch"] == 1
        sent += postrun(t)
        assert [response for _, response in sent] == [None, None]
        assert celery._counts["batch"] == 0
    assert finish.call_count == (0 if failing == "start" else 2)
    assert metrics._buffer.get() is None
    assert not celery._running
    output = scrape()
    assert 'app_queue_job_duration_seconds_count{queue="batch",job_class="tests.job",status="processed"} 2' in output
    assert 'app_queue_job_wait_seconds_count{queue="batch",job_class="tests.job"} 2' in output
    assert caplog.text.count("Celery metrics hook failed.") == 1


def test_each_failing_hook_is_logged_once(restore, caplog):
    connect(metrics, options(), Mock(side_effect=[ValueError("first"), None, ValueError("second"), None]),
            Mock(side_effect=RuntimeError("finish")))
    for i in range(4):
        t = task(i)
        prerun(t)
        postrun(t)
    assert [r.exc_info[0] for r in caplog.records] == [ValueError, RuntimeError]


def test_postrun_in_another_context_sends_the_buffer(restore, scrape):
    metrics.counter("inside_total", "Inside")
    connect(metrics, options(buffer=True))
    t = task("context")
    opened = contextvars.copy_context()

    def start():
        prerun(t)
        metrics.inc("inside_total")

    opened.run(start)
    assert "app_inside_total" not in scrape()
    assert [response for _, response in contextvars.copy_context().run(postrun, t)] == [None]
    output = scrape()
    assert "app_inside_total 1\n" in output
    assert 'app_queue_job_duration_seconds_count{queue="batch",job_class="tests.job",status="processed"} 1' in output
    opened.run(metrics.inc, "inside_total")
    assert "app_inside_total 2\n" in scrape()


def test_job_buffer_restores_the_outer_one(restore):
    connect(metrics, options(buffer=True))
    with metrics.buffered() as outer:
        t = task("nested")
        prerun(t)
        assert metrics._buffer.get() is not outer
        postrun(t)
        assert metrics._buffer.get() is outer


def test_publisher_ignores_an_inherited_buffer(scrape, monkeypatch):
    if writer := celery._writer:
        writer.join(5)
    assert celery._writer is None
    monkeypatch.setitem(celery._counts, "inherited", 1)
    series = f'app_queue_jobs_in_progress{{process="{metrics.process_id()}",queue="inherited"}} 1'
    with metrics.buffered() as buffer:
        thread = Thread(target=contextvars.copy_context().run, args=(celery._publish_counts,), daemon=True)
        thread.start()
        assert series in settled(scrape, series)
        assert buffer.count == 0
        celery._counts["inherited"] = 0
        thread.join(5)
        assert not thread.is_alive()


def test_published_header_is_kept():
    headers = {"metrics_published_at": 1.0}
    signals.before_task_publish.send(sender="t", headers=headers)
    assert headers["metrics_published_at"] == 1.0


def test_retry_gets_a_new_published_header():
    headers = {"metrics_published_at": 1.0, "retries": 1}
    signals.before_task_publish.send(sender="job", headers=headers)
    assert abs(headers["metrics_published_at"] - time.time()) < 5


def test_published_header_is_added():
    headers = {}
    signals.before_task_publish.send(sender="t", headers=headers)
    assert abs(headers["metrics_published_at"] - time.time()) < 5


@requires_fork
def test_child_starts_with_no_running_jobs():
    run_script("""
        from tests.test_celery import celery, metrics, postrun, prerun, task

        prerun(task("parent"))
        writer = celery._writer
        assert writer.is_alive()
        celery._lock.acquire()
        pid = os.fork()
        if pid == 0:
            status = 1
            try:
                signal.alarm(10)
                assert not celery._running and not celery._counts and celery._writer is None
                assert celery._metrics is metrics
                t = task("child")
                prerun(t)
                assert celery._writer.is_alive()
                postrun(t)
                status = 0
            finally:
                os._exit(status)
        finish(pid)
        celery._lock.release()
        assert len(celery._running) == 1 and celery._writer is writer
    """)
    assert 'job_class="tests.job",status="processed"} 1' in metrics.render()


@requires_fork
@pytest.mark.parametrize("module, lock, call", [("celery", "_owner_lock", "instrument_celery"), ("http_clients", "_lock", "instrument_http_clients")])
def test_child_can_instrument_while_the_parent_does(module, lock, call):
    run_script(f"""
        from vennacor_metrics import {module} as module

        module._metrics = None
        locked, release = threading.Event(), threading.Event()

        def hold():
            with module.{lock}:
                locked.set()
                release.wait(10)

        holder = threading.Thread(target=hold)
        holder.start()
        assert locked.wait(5)
        pid = os.fork()
        if pid == 0:
            status = 1
            try:
                signal.alarm(5)
                module.{call}(registry)
                assert module._metrics is registry
                status = 0
            finally:
                os._exit(status)
        try:
            finish(pid)
        finally:
            release.set()
            holder.join(5)
    """)
