# Vennacor Metrics for Python

Prometheus metrics for Python, shared across every process through Redis. Web workers, Celery workers and scripts write to one Redis, and any of them can serve the totals.

## Requirements

- Python 3.11+
- Redis 7+
- Celery 5.4+ for task metrics, 5.7+ for beat metrics

## Quick start

```bash
pip install vennacor-metrics
```

```python
from vennacor_metrics import Metrics

metrics = Metrics("shop", redis_url="redis://localhost:6379/5")

orders = metrics.counter("orders_total", "Orders placed", ["channel"])
orders.inc(channel="web")

print(metrics.render())
```

```
# HELP shop_orders_total Orders placed
# TYPE shop_orders_total counter
shop_orders_total{channel="web"} 1
```

Create one `Metrics` per app, in a module that every process imports. Serve `metrics.render()` from [one route](#fastapi) and scrape it as a single target. Every process returns the same totals, so scraping each one counts everything several times.

## Options

`Metrics(namespace, **options)`. The namespace starts every metric name.

| Option | Default |
| --- | --- |
| `prefix` | `"<namespace>_metrics_"`; starts every Redis key |
| `redis_url` | `"redis://localhost:6379/0"`; connect and read timeouts are 0.1 s |
| `redis_client` | `None`; a function that returns a redis-py client. Used instead of `redis_url`. |
| `default_labels` | `{}`; labels added to every metric, such as `{"environment": "production"}` |
| `process_id` | `None`, which gives `<hostname>:<pid>`; a string or a function that returns one |
| `exemplars` | `None`; see [Exemplars](#exemplars) |
| `histogram_buckets` | `None`, which gives 14 buckets from 0.005 to 10 |
| `buckets` | `{}`; buckets per metric name. These win over buckets in the definition. |
| `max_series` | `1000` label combinations per metric; `0` turns the limit off |
| `series_limits` | `{"http_request_duration_seconds": 10000}`; limits per metric name |
| `strict` | `False`; `True` raises on [recording mistakes](#errors) |
| `logger` | `None`, which gives the `vennacor_metrics` logger |

### Redis Sentinel and Cluster

Pass a function that returns a synchronous client with byte responses, which is the redis-py default. Keep the timeouts short, because writes run in your request.

Use that client for metrics only. vennacor-metrics turns its retries off, for scrapes too, because sending a write again after a lost reply can count it twice.

```python
from redis.sentinel import Sentinel

timeouts = {"socket_timeout": 0.1, "socket_connect_timeout": 0.1}


def sentinel_client():
    return Sentinel([("sentinel-1", 26379), ("sentinel-2", 26379)], **timeouts).master_for("mymaster")


metrics = Metrics("shop", redis_client=sentinel_client)
```

For Cluster, return `redis.cluster.RedisCluster(host="redis-1", port=6379, **timeouts)`.

Use a Redis instance for metrics alone and set `maxmemory-policy noeviction`. A cache policy can evict a whole metric.

## Recording

```python
orders = metrics.counter("orders_total", "Orders placed", ["channel"])
depth = metrics.gauge("queue_depth", "Jobs waiting", ["queue"])
checkout = metrics.histogram("checkout_seconds", "Checkout duration", ["method"], [0.1, 0.5, 1, 5])

orders.inc(channel="web")
orders.inc(5, channel="api")
depth.set(42, queue="default")
depth.dec(queue="default")
checkout.observe(0.42, method="card")

with checkout.time(method="card"):
    ...


@checkout.time(method="card")
async def run_checkout(): ...
```

`time()` works on sync and async functions.

You can also record by name, from code that does not hold the handle:

```python
metrics.inc("orders_total", channel="web")
metrics.set("queue_depth", 42, queue="default")
metrics.observe("checkout_seconds", 0.42, method="card")
metrics.remove("queue_depth", queue="default")
metrics.clear("queue_depth")
```

`remove` deletes one label combination. `clear` deletes all of them and keeps the definition.

Label values become strings: `True` is `true`, `None` is empty, and an enum uses its value. They are cut at 200 characters. Keep values from outside to a known set:

```python
metrics.inc("webhook_events_total", event=metrics.bounded(event, {"push", "issues"}))
```

An unknown event counts as `other`.

`metrics.info("build", "Build information", version="1.2.0")` publishes `shop_build_info` with the value 1 and replaces the labels published before.

### Errors

Recording does not raise when Redis is down. The first failure is logged, and recording pauses for 30 seconds. Definition and label errors, writes over the series limit and conflicts with the schema in Redis are logged once an hour per message, and the call is dropped.

With `strict=True`, or inside `fake()`, definition and label errors raise `MetricsError`. With `strict=True`, a write outside a buffer also raises for the series limit and for schema conflicts. A buffer logs those two when it closes, but a write that sends it early, at 1,000 entries, can still raise. `fake()` does not check them.

Dropped writes are counted in `shop_metrics_dropped_writes_total{reason}` and Redis connection errors in `shop_metrics_storage_errors_total`, sent with the next write that works. The reasons are `redis_unavailable`, `series_limit`, `schema_conflict`, `invalid` and `asgi_overload`.

A metric keeps its type, label names and buckets in Redis. To change them, stop the old writers, call `metrics.forget("orders_total")` and start the new ones, or use a new name.

### Buffers

Each write is one round trip to Redis. A buffer collects writes and sends them together:

```python
with metrics.buffered():
    for order in batch:
        orders.inc(channel=order.channel)
```

It also sends after every 1,000 entries. `metrics.flush()` sends what the current buffer holds.

`metrics.buffered(background=True)` sends from a thread, for code that must not block an event loop. Each process holds up to 16 unsent batches. After that, new batches are dropped and counted as `asgi_overload`.

- Do not fork while a background batch is being written.
- A forked child leaves rows that were already in an open buffer to its parent.
- Do not open a background buffer in a raw signal handler.

### Per-process gauges

```python
from datetime import timedelta

active = metrics.gauge("active_jobs", "Jobs running", ["process"], expires=timedelta(seconds=30))
active.set(3, process=metrics.process_id())
```

A series disappears once its last write is older than `expires`, so write it again before then.

## Scheduled gauges

Some values are better read once a minute than on every change:

```python
metrics.gauge("invoices_unpaid", "Unpaid invoices").collect(count_unpaid_invoices)

metrics.gauge("jobs_waiting", "Jobs waiting", ["queue"]).collect(
    lambda: [(12, {"queue": "default"}), (3, {"queue": "mail"})],
    every=timedelta(minutes=5),
)
```

`every` is a whole number of minutes. Call `metrics.collect()` once a minute, from cron, Celery beat or your own scheduler:

```python
@app.on_after_configure.connect
def schedule(sender, **kwargs):
    sender.add_periodic_task(60, collect_metrics)


@app.task
def collect_metrics():
    metrics.collect()
```

A lock in Redis makes each minute run once, however many processes call it. Each result replaces the gauge's previous series. `collect()` logs a failed gauge and counts it in `shop_metrics_collect_failures_total{gauge}`. It returns the names of the gauges that were due, or an empty list when another process already took the minute or Redis is unavailable.

For a cron script, `metrics.collect(strict=True)` raises `MetricsError` when a gauge fails and lets Redis errors through. It returns `None` when another process already took the minute.

Alert when `shop_metrics_collect_last_run_timestamp_seconds` stops moving. `shop_metrics_collect_last_success_timestamp_seconds{gauge}` gives the last success of each gauge.

## Celery

```bash
pip install "vennacor-metrics[celery]"
```

```python
from vennacor_metrics.celery import instrument_celery

instrument_celery(metrics, schedule=True, queue_backlog=["celery", "emails"])
```

Call it where you create the Celery app, so that workers, beat and the processes that send tasks all run it.

| Option | Default | Metrics |
| --- | --- | --- |
| `queue` | `True` | `queue_job_duration_seconds{queue,job_class,status}`, `queue_job_wait_seconds{queue,job_class}`, `queue_jobs_in_progress{process,queue}`, `queue_jobs_rejected_total{queue,reason}` |
| `schedule` | `False` | `schedule_task_runs_total{task,status}`, `schedule_task_duration_seconds{task}`, `schedule_task_last_success_timestamp_seconds{task}` |
| `queue_backlog` | `()` | `queue_size{connection,queue,state}`, `queue_backlog_sample_up{connection,queue}`, `queue_oldest_pending_job_age_seconds{connection,queue}` |

- The `status` of a job is `processed`, `released` (retried), `failed`, `revoked` or `time_limit`.
- `queue_backlog` is read by `metrics.collect()`, so call that [once a minute](#scheduled-gauges). The age of the oldest job needs a Redis broker.
- `buffer=True` sends the metrics of each task together when the task ends.
- `on_start()` runs before each task. `on_finish(started, task_name)` runs after it, before the buffer is sent. `started` is what `on_start` returned.

## HTTP clients

```python
from vennacor_metrics.http_clients import instrument_http_clients

instrument_http_clients(metrics)
```

This times requests made with `requests` and `httpx`, sync and async. Install them before the call.

- `http_client_request_duration_seconds{host,method,status}`
- `http_client_connection_failures_total{host,method}` counts requests that failed to connect or timed out. They have no duration.

A request that follows redirects is recorded once, with the host it was sent to first, the last status and the total time.

## Process metrics

```python
from vennacor_metrics.process import activity, instrument_process

instrument_process(metrics, heartbeat=True)
```

| Option | Default |
| --- | --- |
| `process` | `True`; CPU, memory, file descriptors, garbage collections and the Python version of each process |
| `process_interval` | `15` seconds between samples |
| `heartbeat` | `False`; `process_last_seen_timestamp_seconds{process,role}` |
| `heartbeat_interval` | `15` seconds between heartbeats |

In a web process, call `activity()` on each request, as in the [FastAPI example](#fastapi). Celery needs no calls:

| Process | Starts reporting |
| --- | --- |
| Web | at the first `activity()` in each process, also after a fork |
| Celery worker | at startup with `heartbeat=True`, otherwise at its first task |
| Celery beat | at startup, only with `heartbeat=True` |

Series expire after three intervals without a write. With `process=True`, a thread keeps writing between requests. With only `heartbeat=True`, a web process that gets no requests for three intervals looks dead.

Linux has every gauge; other systems have some of them.

One registry per process owns Celery, HTTP clients and process metrics. Repeating a call with the same registry changes nothing. A call with another registry raises `ValueError`.

## FastAPI

```python
import os
import time

from fastapi import FastAPI, Response
from starlette.requests import ClientDisconnect

from vennacor_metrics import Metrics
from vennacor_metrics.process import activity, instrument_process

METHODS = {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT"}

metrics = Metrics("shop", redis_url=os.environ["REDIS_URL"])
request_seconds = metrics.histogram("http_request_duration_seconds", "HTTP request duration", ["method", "route", "status"])
instrument_process(metrics)


def route_template(scope):
    route = scope.get("fastapi", {}).get("effective_route_context") or scope.get("route")
    return getattr(route, "path", "unmatched")


class MetricsMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        start = time.perf_counter()
        status = None
        recorded = False

        def record():
            nonlocal recorded
            if recorded:
                return
            recorded = True
            method = metrics.bounded(scope["method"], METHODS, "OTHER")
            request_seconds.observe(time.perf_counter() - start, method=method, route=route_template(scope), status=status or 500)

        async def send_timed(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
            try:
                await send(message)
            except OSError:
                record()
                raise
            if message["type"] == "http.response.body" and not message.get("more_body"):
                record()

        with metrics.buffered(background=True):
            activity()
            try:
                await self.app(scope, receive, send_timed)
            except ClientDisconnect:
                status = status or 499
                raise
            except Exception:
                status = 500
                raise
            finally:
                record()


app = FastAPI()
app.add_middleware(MetricsMiddleware)


@app.get("/users/{user_id}")
def user(user_id: int):
    return {"id": user_id}


@app.get("/orders/{order_id}")
async def order(order_id: int):
    return {"id": order_id}


@app.get("/metrics", include_in_schema=False)
def show_metrics():
    return Response(metrics.render(), media_type="text/plain; version=0.0.4")
```

**Keep `/metrics` private.** It has no access check. Block it at your proxy, or serve it on an internal port only.

- Add this middleware last, so that it wraps the others.
- `/metrics` is a plain `def` route because `render()` blocks on Redis.
- `route` is the path template. Only FastAPI path operations have one. Everything else counts as `unmatched`, including `/docs`, static files and unknown URLs, so a URL cannot create a series. A mounted sub-app gives its own path, without the mount path.
- A request that raises counts as status 500, and the exception still reaches the server. If the client disconnects, the status already sent counts, or 499 when no response had started. FastAPI answers 400 itself when the client leaves while it reads a declared body.
- The duration ends with the last byte of the response, so it includes streaming and leaves out background tasks. Metrics recorded in a background task are sent when the task ends.
- FastAPI does not document `effective_route_context`. Without it, a route from `include_router` loses its prefix on recent versions.

## Rendering

`metrics.render()` returns the Prometheus text format. `metrics.iter_render()` takes the same options and yields it in parts. Both raise when Redis fails, so the scrape fails too.

| Option | Default |
| --- | --- |
| `scope` | `None` for everything. `"local"` gives expiring gauges with a `process` label that this host wrote. `"shared"` gives the rest. |
| `openmetrics` | `False`; `True` gives OpenMetrics text. Serve it as `application/openmetrics-text; version=1.0.0; charset=utf-8`. |
| `prometheus_client` | `False`; `True` adds the default registry of `prometheus_client` |

To see which pod a process gauge came from, scrape `scope="shared"` once and `scope="local"` on each pod. Each pod needs its own hostname.

`prometheus_client=True` needs `pip install "prometheus-client>=0.26"` and works only with `scope="local"`. That registry covers only the process that answers.

### Exemplars

```python
from vennacor_metrics.exemplars import opentelemetry

metrics = Metrics("shop", exemplars=opentelemetry)
```

This links histogram observations to traces. `vennacor_metrics.exemplars.sentry` does the same for Sentry. You can pass your own function that returns a dictionary of strings or `None`. Exemplars appear only in OpenMetrics output.

## Sharing Redis with laravel-metrics and php-metrics

laravel-metrics, [php-metrics](https://github.com/vennacor/php-metrics) and django-metrics use the same [Redis layout](https://github.com/vennacor/metrics-spec/blob/main/redis-layout.md). Apps in different languages can write to the same series when these match:

- the Redis database, the namespace and the prefix
- for each metric: type, label names in the same order, and buckets
- the names and order of the default labels
- the series limits

Laravel adds its own prefix to every Redis key. Set `REDIS_PREFIX=` in the Laravel app.

The key `{<prefix>}layout` holds the layout version. If this package does not know the version, writes stop with a logged error, and `render()`, `prune()` and `forget()` raise `MetricsError`. Upgrade the package, or stop all writers and call `metrics.wipe()`.

## Maintenance

```python
from datetime import timedelta

metrics.prune(timedelta(days=90))
metrics.forget("orders_total")
metrics.wipe()
```

- `prune` deletes series with no write in that time and returns how many. Run it once a day.
- `forget` deletes one metric with its definition and returns whether it existed.
- `wipe` deletes every metric under the prefix.

To add, remove or reorder default labels, stop all writers, call `wipe()`, then start them with the new labels.

## Testing

`fake()` records in memory, without Redis:

```python
def test_checkout_counts_an_order():
    with metrics.fake() as fake:
        checkout()

    fake.assert_incremented("orders_total", channel="web")
    fake.assert_incremented("orders_total", 1, channel="web")
```

There are also `assert_set(name, value, **labels)`, `assert_observed(name, times=None, **labels)`, `assert_removed(name, **labels)` and `assert_nothing_recorded()`. You can leave labels out. The metric must be defined.

## Licence

MIT. See [LICENSE.md](https://github.com/vennacor/python-metrics/blob/main/LICENSE.md).
