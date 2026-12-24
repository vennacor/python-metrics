import asyncio
import contextvars
import os
import subprocess
import sys
import textwrap
import threading
import time
import weakref
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import BoundedSemaphore, Event, Thread, get_ident

import pytest

from vennacor_metrics import MetricsError

from .conftest import fresh, metrics

SLOTS = 16
requires_fork = pytest.mark.skipif(not hasattr(os, "fork"), reason="requires fork")


@pytest.fixture
def registry():
    registry = fresh()
    yield registry
    registry.background.executor.shutdown()


def drain(registry):
    registry.background.executor.submit(lambda: None).result(5)


def free_slots(registry):
    return registry.background.slots._value


def fail_to_start(thread):
    raise RuntimeError("can't start new thread")


@contextmanager
def blocked(registry):
    entered, release = Event(), Event()

    def block():
        entered.set()
        release.wait(5)

    registry.background.executor.submit(block)
    try:
        assert entered.wait(5)
        yield
    finally:
        release.set()
        drain(registry)


def run_in_thread(fn, *args):
    thread = Thread(target=fn, args=args, daemon=True)
    thread.start()
    thread.join(5)
    assert not thread.is_alive()


def run_script(code):
    prelude = """
        import os, signal, sys, threading
        from tests.conftest import fresh

        signal.alarm(20)
        registry = fresh()
        for name in ("child", "parent", "open", "script"):
            registry.counter(f"{name}_total", name)

        def record(name):
            with registry.buffered(background=True):
                registry.inc(f"{name}_total")

        def finish(pid):
            assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
    """
    result = subprocess.run([sys.executable, "-c", textwrap.dedent(prelude) + textwrap.dedent(code)],
                            cwd=Path(__file__).parents[1], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr


def test_batches_are_written_by_the_worker(registry):
    registry.counter("a_total", "A")
    with blocked(registry):
        with registry.buffered(background=True) as buffer:
            registry.inc("a_total")
            assert not buffer.closed
        assert buffer.closed
        assert free_slots(registry) == SLOTS - 1
        assert "app_a_total" not in registry.render()
    assert "app_a_total 1\n" in registry.render()
    assert free_slots(registry) == SLOTS


def test_full_queue_drops_and_counts(registry, caplog):
    registry.counter("a_total", "A")
    for _ in range(SLOTS):
        assert registry.background.slots.acquire(blocking=False)
    start = time.perf_counter()
    with registry.buffered(background=True):
        for _ in range(3):
            registry.inc("a_total")
    elapsed = time.perf_counter() - start
    assert elapsed < 0.05
    assert registry.guard.pending["asgi_overload"] == 3
    assert free_slots(registry) == 0
    assert "queue is full" in caplog.text


def test_busy_worker_accepts_a_bounded_backlog(registry):
    registry.counter("a_total", "A")
    with blocked(registry):
        for _ in range(SLOTS + 1):
            with registry.buffered(background=True):
                registry.inc("a_total")
        assert free_slots(registry) == 0
        assert registry.guard.pending["asgi_overload"] == 1
    assert free_slots(registry) == SLOTS
    output = registry.render()
    assert f"app_a_total {SLOTS}\n" in output
    assert 'app_metrics_dropped_writes_total{reason="asgi_overload"} 1\n' in output


def test_shut_down_worker_drops_and_counts(registry, caplog):
    registry.counter("a_total", "A")
    executor = registry.background.executor
    executor.shutdown()
    for _ in range(2):
        with registry.buffered(background=True):
            registry.inc("a_total")
    assert registry.background.executor is executor
    assert registry.guard.pending["asgi_overload"] == 2
    assert free_slots(registry) == SLOTS
    assert caplog.text.count("shutting down") == 1
    assert "could not start" not in caplog.text


def test_interpreter_shutdown_is_not_reported_as_a_failed_start(registry, monkeypatch, caplog):
    registry.counter("a_total", "A")
    monkeypatch.setattr("concurrent.futures.thread._shutdown", True)
    with registry.buffered(background=True):
        registry.inc("a_total")
    assert "shutting down" in caplog.text
    assert "could not start" not in caplog.text


def test_worker_that_cannot_start_never_writes_the_dropped_batch(registry, monkeypatch, caplog):
    registry.counter("lost_total", "Lost")
    registry.counter("kept_total", "Kept")

    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", fail_to_start)
        with registry.buffered(background=True):
            registry.inc("lost_total")
    assert "could not start" in caplog.text
    assert "shutting down" not in caplog.text
    assert registry.guard.pending["asgi_overload"] == 1
    assert free_slots(registry) == SLOTS

    with registry.buffered(background=True):
        registry.inc("kept_total")
    drain(registry)
    output = registry.render()
    assert "app_kept_total 1\n" in output
    assert "app_lost_total" not in output
    assert free_slots(registry) == SLOTS


def test_batches_dropped_while_no_worker_can_start_are_freed(registry, monkeypatch):
    class Hook:
        def __call__(self, rows):
            raise AssertionError("a dropped batch was written")

    registry.counter("a_total", "A")
    hooks = []
    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", fail_to_start)
        for _ in range(100):
            hook = Hook()
            hooks.append(weakref.ref(hook))
            with registry.buffered(background=True, write=hook):
                registry.inc("a_total")
    del hook
    assert not [ref for ref in hooks if ref() is not None]
    assert registry.guard.pending["asgi_overload"] == 100
    assert free_slots(registry) == SLOTS

    for _ in range(2):
        with registry.buffered(background=True):
            registry.inc("a_total")
    drain(registry)
    output = registry.render()
    assert "app_a_total 2\n" in output
    assert 'app_metrics_dropped_writes_total{reason="asgi_overload"} 100\n' in output
    assert free_slots(registry) == SLOTS


@pytest.mark.parametrize("worker_runs_first", [False, True])
def test_worker_started_by_another_batch_after_a_failed_start(registry, monkeypatch, worker_runs_first):
    registry.counter("events_total", "Events", ["batch"])
    submit, start = ThreadPoolExecutor.submit, threading.Thread.start
    first = registry.background.executor
    workers = []

    def record(batch):
        with registry.buffered(background=True):
            registry.inc("events_total", batch=batch)

    def interrupted(executor, fn):
        try:
            return submit(executor, fn)
        except RuntimeError:
            patch.undo()
            with monkeypatch.context() as inner:
                if not worker_runs_first:
                    inner.setattr(threading.Thread, "start", lambda thread: workers.append(thread))
                record("second")
            if worker_runs_first:
                drain(registry)
            raise

    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", fail_to_start)
        patch.setattr(ThreadPoolExecutor, "submit", interrupted)
        record("first")

    assert (registry.background.executor is first) == worker_runs_first
    del first
    for worker in workers:
        start(worker)
        worker.join(5)
        assert not worker.is_alive()
    record("third")
    drain(registry)
    output = registry.render()
    assert 'app_events_total{batch="second"} 1\n' in output
    assert 'app_events_total{batch="third"} 1\n' in output
    assert ('app_events_total{batch="first"} 1\n' in output) == worker_runs_first
    assert ('reason="asgi_overload"} 1\n' in output) != worker_runs_first
    assert free_slots(registry) == SLOTS


def test_failed_write_releases_its_slot_and_keeps_the_worker(registry, caplog):
    registry.counter("a_total", "A")

    def fail(rows):
        raise OSError("broken")

    for _ in range(SLOTS + 1):
        with registry.buffered(background=True, write=fail):
            registry.inc("a_total")
        drain(registry)
    assert free_slots(registry) == SLOTS
    assert "ASGI metrics flush failed." in caplog.text
    with registry.buffered(background=True):
        registry.inc("a_total")
    drain(registry)
    assert "app_a_total 1\n" in registry.render()


@pytest.mark.parametrize("background", [False, True])
def test_write_hook_replaces_the_writer(registry, background, caplog):
    registry.options.strict = True
    registry.counter("a_total", "A")
    calls = []

    def write(rows):
        calls.append((get_ident(), [(row[0].short_name, row[2], row[-1]) for row in rows]))
        return [MetricsError("from the hook")]

    with registry.buffered(background=background, write=write):
        registry.inc("a_total", 2)
        registry.inc("a_total", 3)
    drain(registry)
    [(thread, rows)] = calls
    assert rows == [("a_total", 5, 2)]
    assert (thread != get_ident()) == background
    assert "from the hook" in caplog.text
    assert "app_a_total" not in registry.render()


def test_buffered_drops_count_original_calls(registry):
    registry.options.max_series = 1
    registry.counter("events_total", "Events", ["kind"])
    registry.inc("events_total", kind="accepted")
    with registry.buffered():
        for _ in range(7):
            registry.inc("events_total", 12, kind="rejected")
    gauge = fresh().gauge("events_total", "Events", ["kind"]).definition
    with registry.buffered() as buffer:
        buffer.add(gauge, ("accepted",), 8, "set")
        buffer.add(gauge, ("accepted",), 9, "set")
        buffer.add(gauge, ("accepted",), 1, "inc")
    for _ in range(SLOTS):
        assert registry.background.slots.acquire(blocking=False)
    with registry.buffered(background=True) as buffer:
        for _ in range(4):
            buffer.add(gauge, ("accepted",), 2, "inc")
    registry.counter("healthy_total", "Healthy")
    registry.inc("healthy_total")
    output = registry.render()
    assert 'app_metrics_dropped_writes_total{reason="series_limit"} 7\n' in output
    assert 'app_metrics_dropped_writes_total{reason="schema_conflict"} 3\n' in output
    assert 'app_metrics_dropped_writes_total{reason="asgi_overload"} 4\n' in output


@pytest.mark.asyncio
@pytest.mark.parametrize("overload", [False, True])
async def test_batches_survive_cancellation_and_bound_backlog(registry, monkeypatch, overload, caplog):
    registry.histogram("background_seconds", "Background duration")
    entered, release = Event(), Event()
    recorded = asyncio.Event()
    batches = []
    loop_thread = get_ident()

    def write(rows):
        assert get_ident() != loop_thread
        entered.set()
        assert release.wait(5)
        batches.append(len(rows))
        return []

    async def request():
        with registry.buffered(background=True):
            for _ in range(2001):
                registry.observe("background_seconds", 1)
            recorded.set()
            await asyncio.Future()

    monkeypatch.setattr(registry.writer, "write", write)
    monkeypatch.setattr(registry.background, "slots", BoundedSemaphore(2 if overload else 3))
    task = asyncio.create_task(request())
    try:
        await asyncio.wait_for(recorded.wait(), 5)
        assert await asyncio.to_thread(entered.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not batches
    finally:
        release.set()
        await asyncio.to_thread(drain, registry)
    assert batches == ([1000, 1000] if overload else [1000, 1000, 1])
    assert ("queue is full" in caplog.text) == overload
    assert free_slots(registry) == (2 if overload else 3)


@pytest.mark.parametrize("background", [False, True])
def test_write_after_the_buffer_closed(registry, background):
    registry.counter("late_total", "Late")
    with registry.buffered(background=background):
        context = contextvars.copy_context()
    for total in (1, 2):
        context.run(registry.inc, "late_total")
        drain(registry)
        assert f"app_late_total {total}\n" in registry.render()


@pytest.mark.parametrize("background", [False, True])
@pytest.mark.parametrize("failure", [None, KeyError("body")])
def test_scope_closed_in_another_context(registry, background, failure):
    registry.counter("a_total", "A")

    def dependency():
        with registry.buffered(background=background):
            registry.inc("a_total")
            yield

    generator = dependency()
    opened = contextvars.copy_context()
    opened.run(next, generator)
    closing = contextvars.copy_context()
    if failure:
        with pytest.raises(KeyError) as raised:
            closing.run(generator.throw, failure)
        assert raised.value is failure
    else:
        closing.run(next, generator, None)
    drain(registry)
    assert "app_a_total 1\n" in registry.render()

    opened.run(registry.inc, "a_total")
    drain(registry)
    assert "app_a_total 2\n" in registry.render()


def test_late_write_raises_only_when_strict(registry):
    registry.counter("late_total", "Late", ["kind"])
    registry.options.max_series = 1
    with registry.buffered():
        context = contextvars.copy_context()
    context.run(registry.inc, "late_total", kind="a")
    context.run(registry.inc, "late_total", kind="b")
    registry.options.strict = True
    with pytest.raises(MetricsError, match="limit of 1 series"):
        context.run(registry.inc, "late_total", kind="b")


@pytest.mark.parametrize("moment", ["before add", "after add", "before flush"])
def test_write_racing_the_close_is_sent_once(registry, monkeypatch, moment):
    registry.counter("late_total", "Late")
    batches = []
    scope = registry.buffered(write=lambda rows: batches.append(sum(row[-1] for row in rows)) or [])
    buffer = scope.__enter__()
    context = contextvars.copy_context()

    def close():
        scope.__exit__(None, None, None)

    def interrupted(*args):
        patch.undo()
        if moment == "before flush":
            context.run(registry.inc, "late_total")
            return buffer.flush()
        if moment == "before add":
            close()
        result = buffer.add(*args)
        if moment == "after add":
            close()
        return result

    with monkeypatch.context() as patch:
        patch.setattr(buffer, moment.split()[1], interrupted)
        if moment == "before flush":
            close()
        else:
            registry.inc("late_total")
    assert batches == [1]


def test_threads_sharing_a_buffer_lose_and_repeat_nothing(registry):
    registry.counter("shared_total", "Shared")
    registry.histogram("shared_seconds", "Shared", buckets=[1])
    sent = Counter()
    lock = threading.Lock()

    def write(rows):
        with lock:
            for row in rows:
                sent[row[0].short_name] += row[-1]
        return []

    def work(halfway):
        for i in range(3000):
            if i == 1500:
                halfway.set()
            registry.inc("shared_total")
            registry.observe("shared_seconds", 1)

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        with registry.buffered(write=write):
            halfway = [Event() for _ in range(4)]
            threads = [Thread(target=contextvars.copy_context().run, args=(work, event), daemon=True) for event in halfway]
            for thread in threads:
                thread.start()
            for event in halfway:
                assert event.wait(20)
        for thread in threads:
            thread.join(20)
            assert not thread.is_alive()
    finally:
        sys.setswitchinterval(interval)
    assert sent == {"shared_total": 12000, "shared_seconds": 12000}


def test_late_write_does_not_wait_for_the_closing_batch(registry):
    registry.counter("first_total", "First")
    registry.counter("late_total", "Late")
    entered, release = Event(), Event()
    batches = []

    def write(rows):
        names = [row[0].short_name for row in rows]
        if names == ["first_total"]:
            entered.set()
            release.wait(5)
        batches.append(names)
        return []

    contexts = []

    def close():
        with registry.buffered(write=write):
            registry.inc("first_total")
            contexts.append(contextvars.copy_context())

    closer = Thread(target=close, daemon=True)
    closer.start()
    try:
        assert entered.wait(5)
        contexts[0].run(registry.inc, "late_total")
        assert batches == [["late_total"]]
    finally:
        release.set()
        closer.join(5)
    assert batches == [["late_total"], ["first_total"]]


def test_write_interrupting_a_buffer_on_its_own_thread(registry):
    registry.counter("signal_total", "Signal")

    def interrupted():
        with registry.buffered() as buffer, buffer.lock:
            registry.inc("signal_total")

    run_in_thread(interrupted)
    assert "app_signal_total 1\n" in registry.render()


def test_nested_scopes_close_on_their_own(registry):
    registry.counter("outer_total", "Outer")
    registry.counter("inner_total", "Inner")
    with registry.buffered() as outer:
        registry.inc("outer_total")
        with registry.buffered(background=True) as inner:
            registry.inc("inner_total")
            context = contextvars.copy_context()
        assert (inner.closed, outer.closed) == (True, False)
        context.run(registry.inc, "inner_total")
        registry.inc("outer_total")
        drain(registry)
        output = registry.render()
        assert "app_inner_total 2\n" in output
        assert "app_outer_total" not in output
    assert "app_outer_total 2\n" in registry.render()


def test_flush_keeps_a_background_scope_open(registry):
    registry.counter("a_total", "A")
    with registry.buffered(background=True) as buffer:
        registry.inc("a_total")
        registry.flush()
        drain(registry)
        assert not buffer.closed
        registry.inc("a_total")
        drain(registry)
        assert "app_a_total 1\n" in registry.render()
    drain(registry)
    assert "app_a_total 2\n" in registry.render()


@requires_fork
def test_child_gets_a_fresh_writer():
    run_script("""
        entered, release = threading.Event(), threading.Event()
        background = registry.background
        background.executor.submit(lambda: (entered.set(), release.wait(10)))
        assert entered.wait(5)
        record("parent")
        held = 0
        while background.slots.acquire(blocking=False):
            held += 1
        assert held == 15
        pid = os.fork()
        if pid == 0:
            status = 1
            try:
                signal.alarm(10)
                assert background.slots._value == 16
                record("child")
                background.executor.submit(lambda: None).result(5)
                assert background.slots._value == 16
                status = 0
            finally:
                os._exit(status)
        finish(pid)
        assert "app_child_total 1\\n" in registry.render()
        assert "app_parent_total" not in registry.render()
        release.set()
        background.executor.submit(lambda: None).result(5)
        background.slots.release(held)
        assert background.slots._value == 16
    """)
    output = metrics.render()
    assert "app_child_total 1\n" in output
    assert "app_parent_total 1\n" in output


@requires_fork
def test_child_leaves_the_open_buffer_to_the_parent():
    run_script("""
        locked, release = threading.Event(), threading.Event()

        def hold(lock):
            with lock:
                locked.set()
                release.wait(10)

        with registry.buffered() as buffer:
            registry.inc("open_total")
            holder = threading.Thread(target=hold, args=(buffer.lock,))
            holder.start()
            assert locked.wait(5)
            pid = os.fork()
            if pid == 0:
                status = 1
                try:
                    signal.alarm(10)
                    registry.inc("child_total")
                    registry.flush()
                    status = 0
                finally:
                    os._exit(status)
            finish(pid)
            release.set()
            holder.join(5)
    """)
    output = metrics.render()
    assert "app_child_total 1\n" in output
    assert "app_open_total 1\n" in output


@requires_fork
def test_child_exit_writes_its_last_batch():
    run_script("""
        record("parent")
        registry.background.executor.submit(lambda: None).result(5)
        pid = os.fork()
        if pid:
            finish(pid)
        else:
            signal.alarm(10)
            record("child")
    """)
    output = metrics.render()
    assert "app_child_total 1\n" in output
    assert "app_parent_total 1\n" in output


def test_script_exit_writes_the_last_batch():
    run_script('record("script")')
    assert "app_script_total 1\n" in metrics.render()
