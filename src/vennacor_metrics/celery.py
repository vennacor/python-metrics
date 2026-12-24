from __future__ import annotations

import contextlib
import json
import os
import threading
import time
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterable
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any
from weakref import WeakKeyDictionary

from .metrics import Buffer, Metrics, PartialSnapshot

STATUS = {"SUCCESS": "processed", "RETRY": "released", "FAILURE": "failed"}
_metrics: Metrics | None = None
_options: Any = None
_on_start: Callable[[], object] | None = None
_on_finish: Callable[[Any, str], None] | None = None
_running: OrderedDict[tuple[str, int], tuple[float, str]] = OrderedDict()
_limit = 10_000
_counts: Counter[str] = Counter()
_lock = threading.Lock()
_writer = None
_owner_lock = threading.RLock()
_sampled: WeakKeyDictionary[Metrics, tuple[int, Any, Any]] = WeakKeyDictionary()


def instrument_celery(metrics: Metrics, *, queue: bool = True, schedule: bool = False,
                      queue_backlog: Iterable[str] = (), buffer: bool = False,
                      on_start: Callable[[], object] | None = None,
                      on_finish: Callable[[Any, str], None] | None = None) -> None:
    import celery

    options = SimpleNamespace(queue=queue, schedule=schedule, queue_backlog=tuple(queue_backlog), buffer=buffer)
    with _owner_lock:
        if metrics is _metrics:
            define(metrics, _options)
            return
        define(metrics, options)
        connect(metrics, options, on_start, on_finish)


def _check_owner(metrics):
    if _metrics not in (None, metrics):
        raise ValueError("Another metrics registry already instruments Celery in this process.")


def define(metrics, options) -> None:
    with _owner_lock:
        _check_owner(metrics)
        long = [0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300, 900]
        if options.queue:
            metrics.gauge("queue_jobs_in_progress", "Celery tasks currently running", ["process", "queue"], expires=timedelta(seconds=30))
            metrics.counter("queue_jobs_rejected_total", "Rejected or unknown Celery messages", ["queue", "reason"])
            metrics.histogram("queue_job_duration_seconds", "Queue job duration", ["queue", "job_class", "status"], long)
            metrics.histogram("queue_job_wait_seconds", "Time from dispatch to the first attempt", ["queue", "job_class"], [1, 5, 10, 30, 60, 300, 900, 3600])
        if options.schedule:
            metrics.histogram("schedule_task_duration_seconds", "Scheduled task duration", ["task"], long)
            metrics.counter("schedule_task_runs_total", "Scheduled task runs", ["task", "status"])
            metrics.gauge("schedule_task_last_success_timestamp_seconds", "Unix time of the last successful run", ["task"])
        if options.queue_backlog:
            up = metrics.gauge("queue_backlog_sample_up", "Whether the queue backlog was sampled", ["connection", "queue"])
            size = metrics.gauge("queue_size", "Jobs on the queue", ["connection", "queue", "state"])
            age = metrics.gauge("queue_oldest_pending_job_age_seconds", "Age of the oldest pending job", ["connection", "queue"])
            up.collect(lambda: _backlog(metrics, options)[2])
            size.collect(lambda: _backlog(metrics, options)[0])
            age.collect(lambda: _backlog(metrics, options)[1])


def connect(metrics, options, on_start=None, on_finish=None) -> None:
    global _metrics, _options, _on_start, _on_finish
    from celery import signals

    with _owner_lock:
        _check_owner(metrics)
        signals.before_task_publish.connect(_published, dispatch_uid="vennacor_metrics")
        signals.task_prerun.connect(_prerun, dispatch_uid="vennacor_metrics")
        signals.task_received.connect(_received, dispatch_uid="vennacor_metrics")
        signals.task_failure.connect(_failure, dispatch_uid="vennacor_metrics")
        signals.task_revoked.connect(_revoked, dispatch_uid="vennacor_metrics")
        signals.task_rejected.connect(_rejected, dispatch_uid="vennacor_metrics")
        signals.task_unknown.connect(_rejected, dispatch_uid="vennacor_metrics")
        signals.task_postrun.connect(_postrun, dispatch_uid="vennacor_metrics")
        _options, _on_start, _on_finish = options, on_start, on_finish
        _metrics = metrics


def _published(headers=None, **_):
    if headers is not None and (headers.get("retries") or "metrics_published_at" not in headers):
        headers["metrics_published_at"] = time.time()


def _after_fork():
    global _lock, _owner_lock, _writer
    _running.clear()
    _counts.clear()
    _lock = threading.Lock()
    _owner_lock = threading.RLock()
    _writer = None


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def _publish_counts():
    global _writer
    _metrics._buffer.set(None)
    previous = {}
    refresh = 0
    while True:
        time.sleep(1)
        with _lock:
            counts = dict(_counts)
            for queue, count in counts.items():
                if not count:
                    del _counts[queue]
            if not counts:
                _writer = None
                return
        now = time.monotonic()
        for queue, count in counts.items():
            if previous.get(queue) != count or now >= refresh:
                _metrics.set("queue_jobs_in_progress", count, process=_metrics.process_id(), queue=queue)
        if now >= refresh:
            refresh = now + 10
        previous = counts


def _records_queue():
    return _metrics is not None and _options.queue


def _received(request, **_):
    if not _records_queue():
        return
    # Older Celery workers emit no failure signal for a hard timeout.
    original = request.on_timeout
    queue = _queue(request)
    name = request.name

    def on_timeout(soft, timeout):
        try:
            return original(soft, timeout)
        finally:
            if not soft:
                _metrics.observe("queue_job_duration_seconds", timeout, queue=queue, job_class=name, status="time_limit")

    request.on_timeout = on_timeout


def _end(task_id, request, *, revoked=False):
    with _lock:
        key = (task_id, id(request))
        if revoked and key not in _running:
            key = next((key for key in _running if key[0] == task_id), None)
        entry = _running.pop(key, None)
        if entry:
            _counts[entry[1]] -= 1
        return entry


def _failure(sender, task_id, exception, **_):
    from billiard.exceptions import SoftTimeLimitExceeded, TimeLimitExceeded

    entry = _end(task_id, sender.request)
    if entry:
        status = "time_limit" if isinstance(exception, (SoftTimeLimitExceeded, TimeLimitExceeded)) else "failed"
        _metrics.observe("queue_job_duration_seconds", time.perf_counter() - entry[0], queue=entry[1], job_class=sender.name, status=status)


def _revoked(request, **_):
    if _records_queue():
        entry = _end(request.id, request, revoked=True)
        duration = time.perf_counter() - entry[0] if entry else 0
        _metrics.observe("queue_job_duration_seconds", duration, queue=_queue(request), job_class=request.task, status="revoked")


def _rejected(signal, message, **_):
    from celery import signals

    if _records_queue():
        reason = "unknown" if signal is signals.task_unknown else "rejected"
        _metrics.inc("queue_jobs_rejected_total", queue=_queue(message), reason=reason)


def _prerun(task_id=None, task=None, **_):
    global _writer
    if _metrics is None:
        return
    request = task.request
    start = time.perf_counter()
    buffer = Buffer(_metrics) if _options.buffer else None
    token = _metrics._buffer.set(buffer) if buffer else None
    started, finish = None, _on_finish
    if _on_start:
        try:
            started = _on_start()
        except Exception:
            finish = None
            _report_hook("start")
    request._metrics_run = (start, buffer, token, started, finish)

    if _options.queue:
        queue = _queue(request)
        with _lock:
            key = (task_id, id(request))
            if key in _running:
                _counts[_running.pop(key)[1]] -= 1
            elif len(_running) >= _limit:
                _, (_, oldest_queue) = _running.popitem(last=False)
                _counts[oldest_queue] -= 1
                if _metrics.guard.once("queue:running-limit", 3600):
                    _metrics.logger.warning("Celery running task limit reached, dropping oldest task")
            _running[key] = (start, queue)
            _counts[queue] += 1
            if _writer is None or not _writer.is_alive():
                _writer = threading.Thread(target=_publish_counts, daemon=True)
                _writer.start()
    published = request.get("metrics_published_at")
    if not _options.queue or request.retries or published is None:
        return
    ready = published
    if request.eta:
        ready = max(ready, datetime.fromisoformat(request.eta).timestamp())
    _metrics.observe("queue_job_wait_seconds", max(time.time() - ready, 0), queue=_queue(request), job_class=task.name)


def _postrun(task_id=None, task=None, state=None, **_):
    if not hasattr(task.request, "_metrics_run"):
        return
    start, buffer, token, started, finish = task.request._metrics_run
    del task.request._metrics_run
    entry = _end(task_id, task.request)
    duration = time.perf_counter() - start
    try:
        if finish:
            try:
                finish(started, task.name)
            except Exception:
                _report_hook("finish")
        if entry and state in STATUS:
            _metrics.observe("queue_job_duration_seconds", duration, queue=_queue(task.request), job_class=task.name, status=STATUS[state])
        if _options.schedule and task.request.get("celery_beat_task") and state in ("SUCCESS", "FAILURE"):
            ok = state == "SUCCESS"
            _metrics.inc("schedule_task_runs_total", task=task.name, status="success" if ok else "failed")
            _metrics.observe("schedule_task_duration_seconds", duration, task=task.name)
            if ok:
                _metrics.set("schedule_task_last_success_timestamp_seconds", time.time(), task=task.name)
    finally:
        if buffer:
            with contextlib.suppress(ValueError):
                _metrics._buffer.reset(token)
            _metrics._close(buffer)


def _report_hook(hook):
    if _metrics.guard.once(f"celery:{hook}_hook", 3600):
        _metrics.logger.exception("Celery metrics hook failed.")


def _queue(request):
    return (request.delivery_info or {}).get("routing_key") or "celery"


def _backlog(metrics, options):
    from celery import current_app

    minute = int(time.time() // 60)
    cached = _sampled.get(metrics)
    if cached and cached[:2] == (minute, options):
        return cached[2]
    sizes, ages, sampled = [], [], set()
    queues = options.queue_backlog
    try:
        with current_app.connection_for_read() as connection:
            redis = connection.transport.driver_type == "redis"
            for queue in queues:
                labels = {"connection": "celery", "queue": queue}
                try:
                    with connection.channel() as channel:
                        size = channel._size(queue) if redis else channel.queue_declare(queue=queue, passive=True).message_count
                        if redis:
                            age = _oldest_age(channel, queue)
                    sizes.append((size, {**labels, "state": "pending"}))
                    if redis:
                        ages.append((age, labels))
                    sampled.add(queue)
                except Exception:
                    if metrics.guard.once(f"backlog:{queue}", 3600):
                        metrics.logger.exception("Could not read the backlog of queue [%s].", queue)
    except Exception:
        if metrics.guard.once("backlog:connection", 3600):
            metrics.logger.exception("Could not open the backlog connection.")
    if any(queue not in sampled for queue in queues):
        sizes, ages = PartialSnapshot(sizes), PartialSnapshot(ages)
    status = [(int(queue in sampled), {"connection": "celery", "queue": queue}) for queue in queues]
    rows = sizes, ages, status
    _sampled[metrics] = minute, options, rows
    return rows


def _oldest_age(channel, queue):
    published = []
    for key in {channel._q_for_pri(queue, p) for p in channel.priority_steps}:
        # kombu's key prefix does not cover LINDEX.
        raw = channel.client.lindex(f"{channel.global_keyprefix}{key}", -1)
        if raw:
            headers = json.loads(raw).get("headers") or {}
            published.append(headers.get("metrics_published_at", time.time()))
    return max(time.time() - min(published), 0) if published else 0
