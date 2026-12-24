from __future__ import annotations

import contextlib
import contextvars
import logging
import math
import numbers
import os
import socket
import sys
import time
from collections import Counter
from collections.abc import Callable, Container, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import timedelta
from functools import wraps
from threading import Lock, RLock
from typing import Any, Literal, Self, SupportsFloat, TypeVar, overload
from weakref import WeakSet

import redis
from redis.exceptions import RedisClusterException

from . import exemplars as exemplar_capture
from . import exposition
from .background import BackgroundWriter
from .definition import NAME, Definition, MetricsError, cast
from .options import NO_ENTRIES, REDIS_URL, SERIES_LIMITS, Options
from .storage import TYPES, Storage, without_retries

if sys.version_info >= (3, 12):
    from inspect import iscoroutinefunction
else:
    from asyncio import iscoroutinefunction


Func = TypeVar("Func", bound=Callable[..., Any])
Value = TypeVar("Value")


def sample_value(name, value):
    if isinstance(value, numbers.Number) and not isinstance(value, (bool, complex)):
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            pass
        else:
            if math.isfinite(number):
                return value if isinstance(value, int) else number
    raise MetricsError(f"Metric [{name}] requires a finite numeric value.")


class Guard:
    COOLDOWN = 30
    instances: WeakSet[Guard] = WeakSet()

    def __init__(self, logger):
        self.logger = logger
        self.reset()
        self.instances.add(self)

    def reset(self):
        self.until = {}
        self.pending = Counter()
        self.lock = Lock()

    def count(self, reason, amount=1):
        with self.lock:
            self.pending[reason] += amount

    def take_pending(self):
        with self.lock:
            pending = self.pending
            if not pending:
                return {}
            self.pending = Counter()
            return pending

    def run(self, fn, errors=Exception):
        if self.until.get("cooldown", 0) > time.time():
            return None
        try:
            return fn()
        except errors as error:
            self.pause(error)
            return None

    def pause(self, error):
        if isinstance(error, (redis.ConnectionError, redis.TimeoutError)):
            self.count("storage_errors")
        if self.once("cooldown", self.COOLDOWN):
            self.logger.error("Metrics storage failed; recording pauses for %s seconds.", self.COOLDOWN, exc_info=error)

    def once(self, key, seconds):
        now = time.time()
        if self.until.get(key, 0) > now:
            return False
        self.until[key] = now + seconds
        return True


def _reset_guards():
    for guard in Guard.instances:
        guard.reset()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_guards)


class Writer:
    def __init__(self, metrics):
        self.metrics = metrics

    def write(self, writes, *, errors=Exception):
        now = time.time()
        dropped = []
        options = self.metrics.options
        limits = options.series_limits
        rows = [(d, labels, value, command, limits.get(d.short_name, options.max_series), *extra)
                for d, labels, value, command, *extra, _ in writes]
        guard = self.metrics.guard

        def flush():
            pending = guard.take_pending()
            try:
                for reason, amount in pending.items():
                    if reason == "storage_errors":
                        name, help, labels = "metrics_storage_errors_total", "Redis connection errors and timeouts", {}
                    else:
                        name, help, labels = "metrics_dropped_writes_total", "Dropped metric writes", {"reason": reason}
                    defaults = {k: v for k, v in options.default_labels.items() if k not in labels}
                    d = Definition.make("counter", options.namespace, name, help, list(labels), defaults)
                    rows.append((d, d.label_values(labels), amount, "inc", 0))
                results = self.metrics.storage().write(rows, now)
            except Exception:
                with guard.lock:
                    guard.pending.update(pending)
                raise
            for (reason, amount), result in zip(pending.items(), results[len(writes):]):
                if result != 1:
                    guard.count(reason, amount)
                    if isinstance(result, redis.RedisError):
                        guard.pause(result)
            return results

        results = guard.run(flush, errors)
        if results is None:
            guard.count("redis_unavailable", sum(row[-1] for row in writes))
            return dropped
        for (d, _, _, _, limit, *_), write, result in zip(rows, writes, results):
            if isinstance(result, redis.RedisError):
                guard.pause(result)
                guard.count("redis_unavailable", write[-1])
            elif result == -1:
                guard.count("schema_conflict", write[-1])
                dropped.append(MetricsError(f"Metric [{d.name}] conflicts with its stored schema."))
            elif result == 0:
                guard.count("series_limit", write[-1])
                e = MetricsError(f"Metric [{d.short_name}] reached its limit of {limit} series, so new label combinations are dropped.")
                dropped.append(e)
        return dropped


class Buffer:
    MAX = 1000
    instances: WeakSet[Buffer] = WeakSet()

    def __init__(self, metrics, write=None):
        self.metrics = metrics
        self.write = write or metrics.writer.write
        self.closed = False
        self.reset()
        self.instances.add(self)

    def reset(self):
        self.pending = []
        self.totals = {}
        self.observations = []
        self.count = 0
        # Reentrant: a signal handler can record while its own thread holds it.
        self.lock = RLock()

    def add(self, d, labels, value, command, *extra):
        with self.lock:
            writes = self._add(d, labels, value, command, *extra)
        return self.write(writes) if writes else []

    def _add(self, d, labels, value, command, *extra):
        key = (d.schema, labels)
        if command in ("remove", "clear", "init"):
            self.pending.extend(self._rows())
            self.pending.append((d, labels, value, command, 1))
            self.count += 1
        elif command == "observe":
            self.observations.append((d, labels, value, command, *extra, 1))
            self.count += 1
        else:
            if key not in self.totals:
                self.count += 1
            row = self.totals.setdefault(key, [d, labels, None, 0.0, 0])
            if command == "set":
                row[:4] = [d, labels, value, 0.0]
            else:
                delta = row[3] + value
                if not math.isfinite(delta) or (row[2] is not None and not math.isfinite(row[2] + delta)):
                    writes = self._take()
                    self.totals[key] = [d, labels, None, value, 1]
                    self.count = 1
                    return writes
                row[0], row[3] = d, delta
            row[4] += 1
        return self._take() if self.count >= self.MAX else []

    def _rows(self):
        writes = [
            (d, labels, delta, "inc", calls) if set is None else (d, labels, set + delta, "set", calls)
            for d, labels, set, delta, calls in self.totals.values()
        ]
        writes.extend(self.observations)
        self.totals, self.observations = {}, []
        return writes

    def _take(self):
        writes = self.pending + self._rows()
        self.pending, self.count = [], 0
        return writes

    def flush(self):
        with self.lock:
            writes = self._take()
        return self.write(writes) if writes else []


def _reset_buffers():
    for buffer in Buffer.instances:
        buffer.reset()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reset_buffers)


class MetricContext(contextlib.ContextDecorator):
    async def __aenter__(self):
        return self.__enter__()

    async def __aexit__(self, *exc):
        return self.__exit__(*exc)

    def __call__(self, func: Func) -> Func:
        if not iscoroutinefunction(func):
            return super().__call__(func)

        @wraps(func)
        async def timed(*args, **kwargs):
            with self._recreate_cm():
                return await func(*args, **kwargs)

        return timed  # type: ignore[return-value]


class Timer(MetricContext):
    def __init__(self, record: Callable[[float], None]) -> None:
        self.record = record

    def _recreate_cm(self) -> Timer:
        return Timer(self.record)

    def __enter__(self) -> Self:
        self.start = time.perf_counter()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, *_: object) -> Literal[False]:
        try:
            self.record(time.perf_counter() - self.start)
        except MetricsError:
            if exc_type is None:
                raise
        return False


class PartialSnapshot(list):
    """Rows successfully sampled by a collector that also encountered errors."""


@dataclass(frozen=True)
class CounterHandle(Definition):
    _registry: Metrics = field(repr=False, compare=False, kw_only=True)

    def inc(self, by: SupportsFloat = 1, /, **labels: object) -> None:
        self._registry.inc(self.short_name, by, **labels)


@dataclass(frozen=True)
class HistogramHandle(Definition):
    _registry: Metrics = field(repr=False, compare=False, kw_only=True)

    def observe(self, value: SupportsFloat, /, **labels: object) -> None:
        self._registry.observe(self.short_name, value, **labels)

    def time(self, /, **labels: object) -> Timer:
        return self._registry.time(self.short_name, **labels)


GaugeCollector = Callable[[], SupportsFloat | Iterable[tuple[SupportsFloat, Mapping[str, object]]]]


class PendingGauge:
    def __init__(self, registry: Metrics, definition: Definition):
        self._registry = registry
        self.definition = definition
        self.callback: GaugeCollector | None = None
        self.every = 1

    def inc(self, by: SupportsFloat = 1, /, **labels: object) -> None:
        self._registry.inc(self.definition.short_name, by, **labels)

    def dec(self, by: SupportsFloat = 1, /, **labels: object) -> None:
        self._registry.dec(self.definition.short_name, by, **labels)

    def set(self, value: SupportsFloat, /, **labels: object) -> None:
        self._registry.set(self.definition.short_name, value, **labels)

    def collect(self, callback: GaugeCollector,
                every: timedelta = timedelta(minutes=1)) -> PendingGauge:
        minutes = every.total_seconds() / 60
        if minutes < 1 or not minutes.is_integer():
            raise MetricsError("Scheduled gauges run every whole number of minutes.")
        self.callback, self.every = callback, int(minutes)
        return self


class Fake:
    def __init__(self, metrics: Metrics) -> None:
        self.metrics = metrics
        self.records: list[tuple[str, str, dict[str, str], Any]] = []

    def __enter__(self) -> Self:
        self.metrics._fake = self
        return self

    def __exit__(self, *_: object) -> None:
        self.metrics._fake = None

    def _matching(self, command, name, labels):
        if name not in self.metrics.definitions:
            raise AssertionError(f"Metric [{name}] is not defined.")
        wanted = {k: cast(v) for k, v in labels.items()}
        return [r for r in self.records if r[0] == command and r[1] == name and wanted.items() <= r[2].items()]

    def assert_incremented(self, name: str, by: float | None = None, /, **labels: object) -> None:
        matches = self._matching("inc", name, labels)
        assert matches, f"Metric [{name}] was not incremented with {labels or 'any labels'}."
        if by is not None:
            total = sum(r[3] for r in matches)
            assert total == by, f"Metric [{name}] was incremented by {total}, not {by}."

    def assert_set(self, name: str, value: float, /, **labels: object) -> None:
        values = [r[3] for r in self._matching("set", name, labels)]
        assert value in values, f"Metric [{name}] was not set to {value}; it was set to {values}."

    def assert_observed(self, name: str, times: int | None = None, /, **labels: object) -> None:
        matches = self._matching("observe", name, labels)
        assert matches, f"Metric [{name}] was not observed with {labels or 'any labels'}."
        if times is not None:
            assert len(matches) == times, f"Metric [{name}] was observed {len(matches)} times, not {times}."

    def assert_removed(self, name: str, /, **labels: object) -> None:
        assert self._matching("remove", name, labels), f"Metric [{name}] was not removed with {labels or 'any labels'}."

    def assert_nothing_recorded(self) -> None:
        assert not self.records, f"Expected no metrics, recorded {[r[1] for r in self.records]}."


class Metrics:
    options: Options
    logger: logging.Logger

    def __init__(
        self,
        namespace: str,
        *,
        prefix: str | None = None,
        redis_url: str = REDIS_URL,
        redis_client: Callable[[], Any] | None = None,
        default_labels: Mapping[str, object] = NO_ENTRIES,
        process_id: str | Callable[[], str] | None = None,
        exemplars: Callable[[], dict[str, str] | None] | None = None,
        histogram_buckets: Iterable[float] | None = None,
        buckets: Mapping[str, Iterable[float]] = NO_ENTRIES,
        max_series: int = 1000,
        series_limits: Mapping[str, int] = SERIES_LIMITS,
        strict: bool = False,
        logger: logging.Logger | None = None,
    ) -> None:
        if not NAME.fullmatch(namespace):
            raise ValueError(f"Invalid metrics namespace [{namespace}].")
        options = Options(
            namespace=namespace, prefix=prefix, redis_url=redis_url, redis_client=redis_client,
            default_labels=default_labels, process_id=process_id, exemplars=exemplars,
            histogram_buckets=histogram_buckets, buckets=buckets, max_series=max_series,
            series_limits=series_limits, strict=strict,
        )
        self._setup(options, logger or logging.getLogger("vennacor_metrics"))

    def _setup(self, options: Any, logger: logging.Logger) -> None:
        self.options = options
        self.logger = logger
        self.definitions: Any = {}
        self.gauges: dict[str, Any] = {}
        self.guard = Guard(logger)
        self.writer = Writer(self)
        self.background = BackgroundWriter(self)
        self._buffer: contextvars.ContextVar[Buffer | None] = contextvars.ContextVar("vennacor_metrics_buffer", default=None)
        self._storage: Storage | None = None
        self._fake: Fake | None = None

    def storage(self):
        if self._storage is None:
            factory = self.options.redis_client
            client = without_retries(factory()) if factory is not None else redis.Redis.from_url(
                self.options.redis_url, socket_timeout=0.1, socket_connect_timeout=0.1
            )
            self._storage = Storage(client, self.options.prefix)
        return self._storage

    def render(self, *, scope: str | None = None, openmetrics: bool = False, prometheus_client: bool = False) -> str:
        return "".join(self.iter_render(scope=scope, openmetrics=openmetrics, prometheus_client=prometheus_client))

    def iter_render(self, *, scope: str | None = None, openmetrics: bool = False,
                    prometheus_client: bool = False) -> Iterator[str]:
        if scope not in (None, "shared", "local"):
            raise ValueError(f"Unknown metrics scope [{scope}].")
        include_client = prometheus_client and scope == "local"
        if include_client:
            from .prometheus import render_registry
        store = self.storage()

        def chunks():
            families = store.families(exemplars=openmetrics, scope=scope)
            local_names = set()
            empty = True
            for family in families:
                local_names.add(family["name"])
                empty = False
                yield exposition.render(family, openmetrics)
            if include_client:
                ending = render_registry(local_names, openmetrics, self.logger).decode()
            else:
                ending = "# EOF\n" if openmetrics else ""
            if ending or empty:
                yield ending or "\n"

        return chunks()

    def prune(self, older_than: timedelta) -> int:
        if older_than <= timedelta(0):
            raise ValueError("The prune window must be positive.")
        return self.storage().prune(int(time.time() - older_than.total_seconds()))

    def forget(self, name: str) -> bool:
        return self.storage().forget(self._stored_name(name))

    def wipe(self) -> None:
        self.storage().wipe()

    def _stored_name(self, name: str) -> str:
        namespace = self.options.namespace
        prefix = f"{namespace}_" if namespace else ""
        if prefix and name.startswith(prefix) and any(name == stored for stored, _, _ in self.storage().metric_keys()):
            return name
        return prefix + name

    @staticmethod
    def bounded(value: Value, allowed: Container[Any] | Callable[[Value], object], other: str = "other") -> Value | str:
        accepted = allowed(value) if callable(allowed) else value in allowed
        return value if accepted else other

    def counter(self, name: str, help: str, labels: Iterable[str] = ()) -> CounterHandle:
        return self._define("counter", name, help, labels, factory=CounterHandle, _registry=self)

    def process_id(self) -> str:
        identity = self.options.process_id
        if identity is None:
            return f"{socket.gethostname()}:{os.getpid()}"
        return identity() if callable(identity) else identity

    def gauge(self, name: str, help: str, labels: Iterable[str] = (), *, expires: timedelta | None = None) -> PendingGauge:
        definition = self._define("gauge", name, help, labels, expires=expires)
        if self.definitions.get(name) is not definition:
            return PendingGauge(self, definition)
        gauge = self.gauges.setdefault(name, PendingGauge(self, definition))
        gauge.definition = definition
        return gauge

    def info(self, name: str, help: str, /, **labels: object) -> None:
        name = f"{name}_info"
        d = self._define("gauge", name, help, sorted(labels))
        if self.definitions.get(name) is not d:
            self.guard.count("invalid")
            return
        if self._fake:
            self.set(name, 1, **labels)
            return
        try:
            values = d.label_values(labels)
        except MetricsError as e:
            if not self.options.strict:
                self.guard.count("invalid")
            self._fail(e)
            return
        for error in self.writer.write([(d, values, 1, "replace", 1)], errors=(redis.RedisError, RedisClusterException, MetricsError)):
            self._fail(error)

    def histogram(self, name: str, help: str, labels: Iterable[str] = (), buckets: Iterable[float] | None = None) -> HistogramHandle:
        return self._define("histogram", name, help, labels, self.options.buckets.get(name) or buckets or self.options.histogram_buckets,
                            factory=HistogramHandle, _registry=self)

    def inc(self, name: str, by: SupportsFloat = 1, /, **labels: object) -> None:
        self._record(name, ("counter", "gauge"), labels, by, "inc")

    def dec(self, name: str, by: SupportsFloat = 1, /, **labels: object) -> None:
        self._record(name, ("gauge",), labels, by, "dec")

    def set(self, name: str, value: SupportsFloat, /, **labels: object) -> None:
        self._record(name, ("gauge",), labels, value, "set")

    def observe(self, name: str, value: SupportsFloat, /, **labels: object) -> None:
        self._record(name, ("histogram",), labels, value, "observe")

    def remove(self, name: str, /, **labels: object) -> None:
        self._record(name, TYPES, labels, None, "remove")

    def clear(self, name: str, /) -> None:
        self._record(name, TYPES, {}, None, "clear")

    def time(self, name: str, /, **labels: object) -> Timer:
        return Timer(lambda duration: self.observe(name, duration, **labels))

    def fake(self) -> Fake:
        return Fake(self)

    @contextlib.contextmanager
    def buffered(self, *, background: bool = False,
                 write: Callable[[list[Any]], Iterable[Exception]] | None = None) -> Iterator[Buffer]:
        buffer = Buffer(self, (lambda writes: self.background.submit(writes, write)) if background else write)
        token = self._buffer.set(buffer)
        try:
            yield buffer
        finally:
            with contextlib.suppress(ValueError):
                self._buffer.reset(token)
            self._close(buffer)

    def flush(self) -> None:
        if (buffer := self._buffer.get()) is not None:
            self._flush(buffer)

    def _close(self, buffer):
        buffer.closed = True
        self._flush(buffer)

    def _flush(self, buffer):
        for e in buffer.flush():
            self._report(e)

    def define_collection_metrics(self):
        self.gauge("metrics_collect_last_run_timestamp_seconds", "Unix time of the last scheduler invocation")
        success = self.gauge("metrics_collect_last_success_timestamp_seconds", "Unix time of the last successful gauge collection", ["gauge"])
        self.counter("metrics_collect_failures_total", "Failed gauge collections", ["gauge"])
        return success

    def _prune_expired(self, at):
        try:
            self.storage().prune_expired(at)
        except MetricsError as error:
            return error

    @overload
    def collect(self, at: float | None = None, *, strict: Literal[False] = False) -> list[str]: ...

    @overload
    def collect(self, at: float | None = None, *, strict: bool) -> list[str] | None: ...

    def collect(self, at: float | None = None, *, strict: bool = False) -> list[str] | None:
        at = time.time() if at is None else at
        minute = int(at // 60)
        due = {name: g for name, g in self.gauges.items() if g.callback and minute % g.every == 0}
        if not self._fake:
            if strict:
                self.storage().prune_expired(at)
            elif refused := self.guard.run(lambda: self._prune_expired(at)):
                self.guard.pause(refused)
                self.define_collection_metrics()
                for name in due:
                    self.logger.error("Scheduled gauge [%s] failed to collect.", name, exc_info=refused)
                    self.inc("metrics_collect_failures_total", gauge=name)
                return list(due)
        if not any(g.callback for g in self.gauges.values()):
            return []
        if due and not self._fake:
            def lock():
                return self.storage().lock(f"collect:{minute}", 120)

            if not (lock() if strict else self.guard.run(lock)):
                return None if strict else []
        success = self.define_collection_metrics()
        heartbeat = "metrics_collect_last_run_timestamp_seconds"
        if strict and not self._fake:
            d = self.definitions[heartbeat]
            limit = self.options.series_limits.get(heartbeat, self.options.max_series)
            if self.storage().write([(d, d.label_values({}), at, "set", limit)], int(at)) != [1]:
                raise MetricsError("Could not record the collection heartbeat.")
        else:
            self.set(heartbeat, at)
        failed = []
        for name, g in due.items():
            try:
                result = g.callback()
                complete = not isinstance(result, PartialSnapshot)
                if isinstance(result, numbers.Number):
                    result = [(result, {})]
                if self._fake:
                    for value, labels in result:
                        self.set(name, value, **labels)
                    if complete:
                        self.set(success.definition.short_name, time.time(), gauge=name)
                else:
                    rows = ((g.definition.label_values(labels), sample_value(name, value)) for value, labels in result)
                    limits = self.options.series_limits
                    cap = self.options.max_series
                    self.storage().replace_gauge(g.definition, rows, minute, time.time(), success.definition,
                                                 (limits.get(name, cap), limits.get(success.definition.short_name, cap)), complete)
                if not complete:
                    failed.append(name)
                    self.inc("metrics_collect_failures_total", gauge=name)
            except Exception:
                if self._fake:
                    raise
                failed.append(name)
                if not strict:
                    self.logger.exception("Scheduled gauge [%s] failed to collect.", name)
                self.inc("metrics_collect_failures_total", gauge=name)
        if strict and failed:
            raise MetricsError(f"Failed to collect: {', '.join(failed)}.")
        return list(due)

    def _define(self, type, name, help, labels, buckets=None, expires=None, *, factory=Definition, **kwargs):
        try:
            d = factory.make(type, self.options.namespace, name, help, list(labels), self.options.default_labels, buckets, expires, **kwargs)
            return self._register(name, d)
        except MetricsError as e:
            self._fail(e)
            invalid = factory.make(type, "invalid", "dropped", "", [], {}, **kwargs)
            return replace(invalid, short_name="")

    def _register(self, name, d):
        first = self.definitions.setdefault(name, d)
        if first.schema != d.schema:
            raise MetricsError(f"Metric [{name}] is already defined differently.")
        if first.expires != d.expires:
            first = self.definitions[name] = replace(first, expires=d.expires)
        return first

    def _record(self, name, types, labels, value, command, *, definition=None):
        try:
            d = definition or self.definitions.get(name)
            if d is None:
                raise MetricsError(f"Unknown metric [{name}].")
            if d.type not in types:
                raise MetricsError(f"Metric [{name}] is a {d.type}, which does not support this operation.")
            if command not in ("remove", "clear"):
                value = sample_value(name, value)
                if d.type == "counter" and value < 0:
                    raise MetricsError(f"Counter [{name}] cannot be decremented.")
            if command == "dec":
                command, value = "inc", -value
            values = () if command == "clear" else d.label_values(labels)
        except MetricsError as e:
            if not self._fake and not self.options.strict:
                self.guard.count("invalid")
            self._fail(e)
            return
        if self._fake:
            self._fake.records.append((command, name, dict(zip(d.label_names, values)), value))
            return
        buffer = None if d.compat and d.own_labels else self._buffer.get()
        row = (d, values, value, command)
        if command == "observe" and (provider := self.options.exemplars):
            if exemplar := exemplar_capture.capture(provider, value):
                row += (exemplar,)
        if buffer:
            dropped = [*buffer.add(*row), *(buffer.flush() if buffer.closed else ())]
        else:
            dropped = self.writer.write([(*row, 1)])
        for error in dropped:
            self._fail(error)

    def _fail(self, e):
        if self._fake or self.options.strict:
            raise e
        self._report(e)

    def _report(self, e):
        if self.guard.once(f"reported:{e}", 3600):
            self.logger.error(str(e))
