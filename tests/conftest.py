import os

import pytest

from vennacor_metrics import Metrics

REDIS = os.environ.get("REDIS_URL", "redis://127.0.0.1:6390")

metrics = Metrics(namespace="app", redis_url=f"{REDIS}/15")


def fresh(**options):
    return Metrics(**{**vars(metrics.options), **options})


def clean_storage():
    store = metrics.storage()
    if os.environ.get("REDIS_TOPOLOGY"):
        for key in store.redis.scan_iter(match=store.prefix + "*"):
            store.redis.delete(key)
    else:
        store.redis.flushdb()


@pytest.fixture(autouse=True)
def clean():
    clean_storage()
    metrics.guard.until.clear()
    metrics.guard.take_pending()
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
