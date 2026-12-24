from __future__ import annotations

import gc
import os
import platform
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from .metrics import Metrics

PROC = Path("/proc")
GAUGES = {
    "process_cpu_seconds_total": "Total user and system CPU time in seconds",
    "process_resident_memory_bytes": "Resident memory size in bytes",
    "process_virtual_memory_bytes": "Virtual memory size in bytes",
    "process_open_fds": "Number of open file descriptors",
    "process_max_fds": "Soft limit on open file descriptors",
    "process_start_time_seconds": "Unix time when the process started",
    "python_gc_collections_total": "Garbage collections per generation",
    "python_info": "Python runtime information",
}
HEARTBEAT = "process_last_seen_timestamp_seconds"
_metrics: Metrics | None = None
_options: Any = None
# Reentrant: a signal handler can report activity while its own thread holds it.
_lock = threading.RLock()
_thread: threading.Thread | None = None
_role: str | None = None
_next_heartbeat: float = 0
_stop = threading.Event()


def _after_fork():
    global _lock, _thread, _role, _next_heartbeat, _stop
    _lock = threading.RLock()
    _thread = _role = None
    _next_heartbeat = 0
    _stop = threading.Event()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def instrument_process(metrics: Metrics, *, process: bool = True, process_interval: float = 15,
                       heartbeat: bool = False, heartbeat_interval: float = 15) -> None:
    options = SimpleNamespace(process=process, process_interval=process_interval,
                              heartbeat=heartbeat, heartbeat_interval=heartbeat_interval)
    _expiries(options)
    with _lock:
        connect(metrics, _options if metrics is _metrics else options)


def connect(metrics: Metrics, options: Any) -> None:
    global _metrics, _options
    with _lock:
        if _metrics not in (None, metrics):
            raise ValueError("Another metrics registry already instruments this process.")
        _define(metrics, *_expiries(options))
        with suppress(ImportError):
            from celery import signals

            uid = "vennacor_metrics.process"
            signals.task_prerun.connect(task_start, dispatch_uid=uid)
            signals.worker_process_init.connect(worker_start, dispatch_uid=uid)
            signals.worker_ready.connect(worker_ready, dispatch_uid=uid)
            signals.beat_init.connect(beat_start, dispatch_uid=uid)
            signals.worker_process_shutdown.connect(shutdown, dispatch_uid=uid)
            signals.worker_shutdown.connect(shutdown, dispatch_uid=uid)
        _options = options
        _metrics = metrics


def _interval(options, name):
    interval = getattr(options, name)
    with suppress(OverflowError, ValueError):
        if isinstance(interval, (int, float)) and not isinstance(interval, bool) and timedelta(seconds=3 * interval) > timedelta(0):
            return interval
    raise ValueError(f"{name} must be a positive number of seconds.")


def _expiries(options):
    return [timedelta(seconds=3 * _interval(options, f"{part}_interval")) if getattr(options, part) else None
            for part in ("process", "heartbeat")]


def _define(metrics, process, heartbeat):
    if process:
        labels = {"python_gc_collections_total": ["generation"], "python_info": ["implementation", "version"]}
        for name, help_text in GAUGES.items():
            metrics.gauge(name, help_text, ["process", *labels.get(name, [])], expires=process)
    if heartbeat:
        metrics.gauge(HEARTBEAT, "Unix time of the last process heartbeat", ["process", "role"], expires=heartbeat)


@contextmanager
def _logged(key, message):
    try:
        yield
    except Exception:
        if _metrics.guard.once(key, 60):
            _metrics.logger.exception(message)


_reported = _logged("process_activity", "Could not report process activity.")


def _adopt(role):
    global _role
    if _role is None and _metrics is not None:
        with _lock:
            _role = _role or role


@_reported
def activity(role: str = "web") -> None:
    if _metrics is None:
        return
    _adopt(role)
    if _options.process:
        start()
    heartbeat()


@contextmanager
def web_request() -> Iterator[None]:
    _adopt("web")
    try:
        yield
    finally:
        heartbeat()


@_logged("heartbeat", "Could not record process heartbeat.")
def heartbeat(role: str | None = None) -> None:
    global _next_heartbeat
    due = None
    with _lock:
        if _metrics is None or _stop.is_set() or not _options.heartbeat:
            return
        _adopt(role)
        now = time.monotonic()
        if _role and now >= _next_heartbeat:
            _next_heartbeat = now + _interval(_options, "heartbeat_interval")
            if _role != "celery_worker":
                due = _role
            else:
                # A request's buffer could send a worker's heartbeat after shutdown removed it.
                with _metrics.buffered():
                    _metrics.set(HEARTBEAT, time.time(), process=_metrics.process_id(), role=_role)
    if due:
        _metrics.set(HEARTBEAT, time.time(), process=_metrics.process_id(), role=due)


@_reported
def task_start(**kwargs):
    if _metrics is not None and _options.process:
        start()


@_reported
def worker_start(**kwargs):
    if _metrics is not None and _options.heartbeat:
        heartbeat("celery_worker")
        start()


@_reported
def worker_ready(sender, **kwargs):
    if _metrics is None or not _options.heartbeat:
        return
    from celery.concurrency.prefork import TaskPool

    if not isinstance(sender.pool, TaskPool):
        worker_start()


@_reported
def beat_start(**kwargs):
    if _metrics is not None and _options.heartbeat:
        heartbeat("celery_beat")
        start()


@_reported
def other_start(**kwargs: Any) -> None:
    if _metrics is not None and (_options.process or _options.heartbeat) and _role in (None, "other"):
        heartbeat("other")
        start()


@_logged("heartbeat_removal", "Could not remove process heartbeat.")
def shutdown(**kwargs):
    with _lock:
        if _metrics is not None and _options.heartbeat and _role == "celery_worker" and not _stop.is_set():
            _stop.set()
            with _metrics.buffered():
                _metrics.remove(HEARTBEAT, process=_metrics.process_id(), role=_role)


@_logged("process_thread", "Could not start the process metrics thread.")
def start(**kwargs: Any) -> None:
    global _thread
    if _metrics is None or _thread is not None:
        return
    with _lock:
        if _thread is None:
            _thread = threading.Thread(target=_run, name="vennacor-metrics-process", daemon=True)
            try:
                _thread.start()
            except Exception:
                _thread = None
                raise


def _run():
    _metrics._buffer.set(None)
    next_sample = 0
    while not _stop.is_set():
        now = time.monotonic()
        next_beat = next_check = now + 1
        with _logged("heartbeat", "Could not record process heartbeat."):
            if _options.heartbeat:
                heartbeat()
                next_beat = _next_heartbeat if _next_heartbeat > now else now + _interval(_options, "heartbeat_interval")
            else:
                next_beat = now + 60
        with _logged("process_sample", "Could not sample process metrics."):
            if _options.process:
                if now >= next_sample:
                    next_sample = now + _interval(_options, "process_interval")
                    refresh()
                next_check = next_sample
            else:
                next_check = now + 60
        _stop.wait(max(0, min(next_beat, next_check, now + 60) - time.monotonic()))


def refresh() -> None:
    metrics: Any = _metrics
    process = metrics.process_id()
    with metrics.buffered():
        metrics.set("process_cpu_seconds_total", time.process_time(), process=process)
        with suppress(ImportError, OSError, ValueError):
            import resource

            limit, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
            if limit != resource.RLIM_INFINITY:
                metrics.set("process_max_fds", limit, process=process)
        with suppress(OSError, ValueError, IndexError):
            stat = (PROC / "self/stat").read_bytes().rsplit(b")", 1)[1].split()
            metrics.set("process_virtual_memory_bytes", int(stat[20]), process=process)
            metrics.set("process_resident_memory_bytes", int(stat[21]) * os.sysconf("SC_PAGE_SIZE"), process=process)
            with (PROC / "stat").open() as system:
                for line in system:
                    if line.startswith("btime "):
                        start_time = int(line.split()[1]) + int(stat[19]) / os.sysconf("SC_CLK_TCK")
                        metrics.set("process_start_time_seconds", start_time, process=process)
                        break
        with suppress(OSError):
            metrics.set("process_open_fds", len(os.listdir(PROC / "self/fd")) - 1, process=process)
        for generation, stats in enumerate(gc.get_stats()):
            metrics.set("python_gc_collections_total", stats["collections"], process=process, generation=generation)
        metrics.set("python_info", 1, process=process, implementation=platform.python_implementation(), version=platform.python_version())
