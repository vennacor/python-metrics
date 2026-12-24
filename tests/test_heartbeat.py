import contextvars
import time
from threading import Event, Thread
from unittest.mock import Mock

import pytest
from celery import signals
from celery.concurrency.prefork import TaskPool

from vennacor_metrics import process
from vennacor_metrics.process import instrument_process

from .conftest import metrics
from .test_background import run_in_thread

pytestmark = pytest.mark.usefixtures("unowned_process")


def enable(**options):
    instrument_process(metrics, **{"process": False, "heartbeat": True, **options})


def heartbeats():
    return next((f["series"] for f in metrics.storage().families() if f["name"] == "app_" + process.HEARTBEAT), [])


def sent(fake):
    return [(op, labels["role"]) for op, name, labels, _ in fake.records if name == process.HEARTBEAT]


def test_disabled(metrics_fake):
    enable(heartbeat=False)
    process.activity()
    process.heartbeat("web")
    signals.worker_process_init.send(sender=None)
    signals.beat_init.send(sender=None)
    signals.worker_shutdown.send(sender=None)
    metrics_fake.assert_nothing_recorded()
    assert process.HEARTBEAT not in metrics.definitions
    assert process._thread is None


def test_activity_joins_the_batch_and_expires(monkeypatch):
    enable()
    metrics.counter("requests_total", "Requests")
    storage = metrics.storage()
    write = Mock(wraps=storage.write)
    monkeypatch.setattr(storage, "write", write)
    for _ in range(50):
        with metrics.buffered():
            metrics.inc("requests_total")
            process.activity()
    batches = [[row[0].short_name for row in call.args[0]] for call in write.call_args_list]
    assert len(batches) == 50
    assert [batch.count(process.HEARTBEAT) for batch in batches] == [1] + [0] * 49
    assert "requests_total" in batches[0]
    assert process._thread is None
    assert metrics.definitions[process.HEARTBEAT].expires == 45
    monkeypatch.setattr(time, "time", lambda now=time.time(): now + 46)
    assert not heartbeats()


def test_idle_web_shares_sampler(monkeypatch):
    enable(process=True, process_interval=30, heartbeat_interval=5)
    tick = 100
    monkeypatch.setattr(time, "monotonic", lambda: tick)
    record = Mock(wraps=metrics.set)
    monkeypatch.setattr(metrics, "set", record)
    sample = Mock()
    monkeypatch.setattr(process, "refresh", sample)
    with process.web_request():
        pass

    def wait(seconds):
        nonlocal tick
        assert seconds == 5
        tick += seconds
        if tick == 135:
            process._stop.set()

    monkeypatch.setattr(process._stop, "wait", wait)
    contextvars.copy_context().run(process._run)
    assert sum(c.args[0] == process.HEARTBEAT for c in record.call_args_list) == 7
    assert sample.call_count == 2


def test_first_role_wins(metrics_fake):
    enable()
    now = time.monotonic()
    process.activity("worker")
    process._next_heartbeat = now
    process.activity("web")
    process._next_heartbeat = now
    process.other_start()
    process._next_heartbeat = now
    process.worker_start()
    assert sent(metrics_fake) == [("set", "worker")] * 3


def test_web_request_takes_the_role_first_and_reports_last(metrics_fake):
    enable()
    with pytest.raises(KeyError):
        with process.web_request():
            assert process._role == "web"
            assert not sent(metrics_fake)
            process.other_start()
            assert not sent(metrics_fake)
            raise KeyError
    assert sent(metrics_fake) == [("set", "web")]
    assert process._thread is None


def test_other_processes(monkeypatch, metrics_fake):
    enable()
    timer = Mock()
    monkeypatch.setattr(process, "start", timer)
    process.other_start(sender=None)
    process.other_start(sender=None)
    assert sent(metrics_fake) == [("set", "other")]
    assert timer.call_count == 2


@pytest.mark.parametrize("startup,role", [(signals.worker_ready, "celery_worker"), (signals.worker_process_init, "celery_worker"), (signals.beat_init, "celery_beat")])
def test_celery_lifecycle(monkeypatch, metrics_fake, startup, role):
    enable()
    sender = Mock()
    timer = Mock()
    monkeypatch.setattr(process, "start", timer)
    signals.worker_ready.send(sender=Mock(pool=Mock(spec=TaskPool)))
    timer.assert_not_called()
    startup.send(sender=sender)
    timer.assert_called_once()
    assert [(op, name, labels) for op, name, labels, _ in metrics_fake.records] == [
        ("set", process.HEARTBEAT, {"process": metrics.process_id(), "role": role})
    ]
    stop = signals.worker_shutdown if startup is signals.worker_ready else signals.worker_process_shutdown
    stop.send(sender=sender)
    if role == "celery_beat":
        assert not process._stop.is_set()
        return
    metrics_fake.assert_removed(process.HEARTBEAT, process=metrics.process_id(), role=role)
    stop.send(sender=sender)
    process._next_heartbeat = 0
    process.heartbeat()
    process.activity()
    with process.web_request():
        pass
    assert sent(metrics_fake) == [("set", role), ("remove", role)]


def test_worker_loss_without_shutdown(monkeypatch):
    enable()
    monkeypatch.setattr(process, "start", Mock())
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now)
    signals.worker_process_init.send(sender=None)
    now += 44
    assert heartbeats()
    now += 2
    assert not heartbeats()


def test_shutdown_waits_for_a_heartbeat_being_sent(monkeypatch):
    enable()
    process._role = "celery_worker"
    entered, release = Event(), Event()
    record = metrics.set

    def slow(*args, **labels):
        entered.set()
        assert release.wait(5)
        record(*args, **labels)

    monkeypatch.setattr(metrics, "set", slow)
    beat, stop = Thread(target=process.heartbeat), Thread(target=process.shutdown)
    beat.start()
    try:
        assert entered.wait(5)
        stop.start()
        stop.join(0.1)
        assert stop.is_alive()
    finally:
        release.set()
    for thread in (beat, stop):
        thread.join(5)
        assert not thread.is_alive()
    assert process._stop.is_set()
    assert not heartbeats()


def test_stalled_heartbeat_does_not_block_requests(monkeypatch):
    enable()
    process._adopt("web")
    sending, resume = Event(), Event()

    def stalled(*args, **labels):
        sending.set()
        assert resume.wait(5)

    monkeypatch.setattr(metrics, "set", stalled)
    sampler = Thread(target=process.heartbeat)
    sampler.start()
    assert sending.wait(5)
    request = Thread(target=process.activity)
    request.start()
    request.join(1)
    blocked = request.is_alive()
    resume.set()
    sampler.join(5)
    request.join(5)
    assert not blocked


def test_buffered_worker_heartbeat_cannot_outlive_shutdown(monkeypatch):
    enable()
    metrics.counter("tasks_total", "Tasks")
    storage = metrics.storage()
    write, locked = storage.write, []
    monkeypatch.setattr(storage, "write", lambda *args: locked.append(process._lock._is_owned()) or write(*args))
    process._role = "celery_worker"
    with metrics.buffered() as buffer:
        metrics.inc("tasks_total")
        process.activity()
        assert buffer.count == 1
        assert heartbeats()
        run_in_thread(contextvars.Context().run, process.shutdown)
        assert not heartbeats()
    assert not heartbeats()
    assert locked == [True, True, False]


def test_shutdown_inside_a_buffer_removes_the_heartbeat_at_once():
    enable()
    process.heartbeat("celery_worker")
    with metrics.buffered():
        process.shutdown()
        assert not heartbeats()


def test_shutdown_ends_a_running_sampler():
    enable()
    signals.worker_process_init.send(sender=None)
    assert process._thread.is_alive()
    assert heartbeats()
    signals.worker_process_shutdown.send(sender=None)
    process._thread.join(5)
    assert not process._thread.is_alive()
    assert not heartbeats()


def test_child_of_a_stopped_worker_reports_again(metrics_fake):
    enable()
    process.heartbeat("celery_worker")
    process.shutdown()
    process._after_fork()
    process.activity()
    assert sent(metrics_fake) == [("set", "celery_worker"), ("remove", "celery_worker"), ("set", "web")]


def test_overlapping_web_requests(monkeypatch):
    enable()
    now = 100
    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(time, "time", lambda: now)
    with metrics.buffered(), process.web_request():
        now += 20
        with metrics.buffered(), process.web_request():
            pass
        now += 1
    assert float(heartbeats()[0][1]) == 120


def test_failures_never_reach_the_app(monkeypatch, caplog):
    enable()
    now = 100
    monkeypatch.setattr(time, "monotonic", lambda: now)
    monkeypatch.setattr(metrics, "process_id", Mock(side_effect=ValueError("identity unavailable")))
    with process.web_request():
        pass
    now += 15
    process.activity()
    assert metrics.process_id.call_count == 2
    assert [r.message for r in caplog.records] == ["Could not record process heartbeat."]
    process._role = "celery_worker"
    process.shutdown()
    assert process._stop.is_set()
