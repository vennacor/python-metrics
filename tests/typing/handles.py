from datetime import timedelta
from typing import assert_type

from vennacor_metrics import Metrics
from vennacor_metrics.celery import instrument_celery
from vennacor_metrics.exemplars import opentelemetry, sentry
from vennacor_metrics.http_clients import instrument_http_clients
from vennacor_metrics.metrics import PendingGauge
from vennacor_metrics.process import activity, instrument_process

metrics = Metrics("shop", default_labels={"environment": "test"}, exemplars=opentelemetry, strict=True)
Metrics("shop", exemplars=sentry, process_id=lambda: "web-1", buckets={"duration_seconds": [0.1, 1]})

orders = metrics.counter("orders_total", "Orders placed", ["channel"])
orders.inc(channel="web")

depth = metrics.gauge("depth", "Waiting jobs")
depth.set(2)
depth.inc()
depth.dec()
assert_type(depth.collect(lambda: 1), PendingGauge)
depth.collect(lambda: [(1, {"queue": "mail"})], every=timedelta(minutes=5))

duration = metrics.histogram("duration_seconds", "Job duration")
duration.observe(0.2)
with duration.time():
    pass


@duration.time()
def double(value: int) -> int:
    return value * 2


@metrics.time("duration_seconds")
async def triple(value: int) -> int:
    async with duration.time():
        return value * 3


async def total() -> int:
    return assert_type(double(1), int) + assert_type(await triple(1), int)


def scheduled(strict: bool) -> None:
    assert_type(metrics.collect(), list[str])
    assert_type(metrics.collect(0.0, strict=False), list[str])
    assert_type(metrics.collect(strict=True), list[str] | None)
    assert_type(metrics.collect(strict=strict), list[str] | None)


metrics.info("build", "Build information", version="1.2.0")
metrics.inc("orders_total", channel=metrics.bounded("web", {"web", "api"}))
metrics.bounded("web", lambda channel: channel.startswith("w"), other="unknown")
metrics.remove("orders_total", channel="web")
metrics.clear("orders_total")
with metrics.buffered(background=True):
    metrics.set("depth", 1)
    metrics.flush()

assert_type(metrics.process_id(), str)
assert_type(metrics.render(scope="local", openmetrics=True, prometheus_client=True), str)
assert_type("".join(metrics.iter_render()), str)
assert_type(metrics.prune(timedelta(days=90)), int)
assert_type(metrics.forget("orders_total"), bool)
metrics.wipe()

with metrics.fake() as fake:
    fake.assert_incremented("orders_total", 1, channel="web")
    fake.assert_set("depth", 2)
    fake.assert_observed("duration_seconds", 1)
    fake.assert_removed("orders_total", channel="web")
    fake.assert_nothing_recorded()

instrument_celery(metrics, queue_backlog=["celery"], on_start=lambda: 1, on_finish=lambda started, name: None)
instrument_http_clients(metrics)
instrument_process(metrics, heartbeat=True)
activity()
