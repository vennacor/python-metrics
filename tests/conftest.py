import os

import pytest
from celery import Celery, signals
from redis.cluster import RedisCluster
from redis.sentinel import Sentinel

from vennacor_metrics import Metrics, celery, process

REDIS = os.environ.get("REDIS_URL", "redis://127.0.0.1:6390")


def cluster():
    return RedisCluster(host=os.environ["REDIS_TEST_HOST"], port=7000, socket_timeout=0.5)


def sentinel():
    return Sentinel([(os.environ["REDIS_TEST_HOST"], 26379)], socket_timeout=0.5)


def sentinel_client():
    return sentinel().master_for("mymaster")


topology = os.environ.get("REDIS_TOPOLOGY")
metrics = Metrics(
    namespace="app",
    redis_url=f"{REDIS}/15",
    redis_client={"cluster": cluster, "sentinel": sentinel_client}[topology] if topology else None,
    prefix=os.environ["METRICS_TEST_PREFIX"] if topology else None,
)
app = Celery("tests", broker=f"{REDIS}/14", backend=f"{REDIS}/13")
celery.instrument_celery(metrics, schedule=True, queue_backlog=["backlog"])


def fresh(**options):
    return Metrics(**{**vars(metrics.options), **options})


def clean_storage():
    store = metrics.storage()
    if topology:
        for key in store.redis.scan_iter(match=store.prefix + "*"):
            store.redis.delete(key)
    else:
        store.redis.flushdb()


@pytest.fixture(autouse=True)
def clean():
    clean_storage()
    metrics.guard.until.clear()
    metrics.guard.take_pending()
    celery._sampled.clear()
    registry = [(live, dict(live)) for live in (metrics.definitions, metrics.gauges)]
    yield
    for live, saved in registry:
        live.clear()
        live.update(saved)
    clean_storage()


@pytest.fixture
def configure(monkeypatch):
    def configure(**options):
        for name, value in options.items():
            monkeypatch.setattr(metrics.options, name, value)

    return configure


@pytest.fixture
def fixture_store(configure, monkeypatch):
    configure(prefix="metrics:")
    monkeypatch.setattr(metrics, "_storage", None)
    store = metrics.storage()
    yield store
    store.wipe()
    store.redis.delete(store.prefix + "layout")


@pytest.fixture
def scrape():
    return metrics.render


@pytest.fixture
def metrics_fake():
    with metrics.fake() as fake:
        yield fake


@pytest.fixture
def unowned_process(monkeypatch):
    for signal in (signals.worker_process_init, signals.worker_ready, signals.beat_init, signals.task_prerun,
                   signals.worker_process_shutdown, signals.worker_shutdown):
        monkeypatch.setattr(signal, "receivers", [])
    monkeypatch.setattr(process, "_metrics", None)
    monkeypatch.setattr(process, "_options", None)
    process._after_fork()
    yield
    process._stop.set()
    if process._thread:
        process._thread.join(timeout=5)
        assert not process._thread.is_alive()
    process._after_fork()
