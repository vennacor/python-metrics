import contextlib
import os
import socket
import threading
import time

import pytest
from redis import BlockingConnectionPool, Redis, ResponseError
from redis.backoff import NoBackoff
from redis.cluster import RedisCluster
from redis.exceptions import ClusterError, RedisClusterException, TimeoutError, TryAgainError
from redis.retry import Retry
from redis.sentinel import MasterNotFoundError

from vennacor_metrics import Metrics

from .conftest import REDIS, fresh, metrics, sentinel


def test_default_timeouts():
    options = Metrics("app").storage().redis.connection_pool.connection_kwargs
    assert options["socket_timeout"] == options["socket_connect_timeout"] == 0.1


def test_storage_keys_and_wipe(monkeypatch):
    monkeypatch.setattr(metrics, "gauges", {})
    store = metrics.storage()
    registry = fresh(prefix=store.prefix.strip("{}") + "_neighbor")
    registry.counter("neighbor", "Neighbor")
    registry.inc("neighbor")

    metrics.counter("tag_count", "Tagged")
    metrics.inc("tag_count")
    metrics.histogram("tag_duration", "Duration")
    metrics.observe("tag_duration", 1)
    metrics.gauge("tag_sample", "Sample").collect(lambda: 2)
    metrics.collect()
    keys = list(store.redis.scan_iter())
    other = registry.storage()
    assert keys and all(k.startswith((store.prefix.encode(), other.prefix.encode())) for k in keys)
    legacy = store.prefix + "otlp_start"
    store.redis.set(legacy, 1)
    metrics.wipe()
    assert not store.redis.exists(legacy)
    assert list(other.families())[0]["series"] == [([], "1")]
    other.wipe()


@pytest.mark.skipif(os.environ.get("REDIS_TOPOLOGY") != "sentinel", reason="requires disposable Sentinel")
def test_sentinel_failover(scrape):
    monitor = sentinel()
    admin = monitor.sentinels[0]
    original = monitor.discover_master("mymaster")
    metrics.gauge("failover_value", "Failover probe")
    metrics.set("failover_value", 1)
    deadline = time.monotonic() + 30
    while not (metrics.storage().redis.wait(1, 100) and monitor.discover_slaves("mymaster")):
        assert time.monotonic() < deadline
        time.sleep(0.1)
    admin.sentinel_failover("mymaster")
    while time.monotonic() < deadline:
        try:
            host, port = monitor.discover_master("mymaster")
            if (host, port) != original:
                break
        except MasterNotFoundError:
            pass
        time.sleep(0.1)
    else:
        pytest.fail("Sentinel did not report a new primary")
    promoted = Redis(host=host, port=port)
    key = metrics.storage().key("gauge", "app_failover_value")
    assert promoted.hget(key, "[]") == b"1"
    deadline = time.monotonic() + 60
    while promoted.hget(key, "[]") != b"2":
        metrics.set("failover_value", 2)
        assert time.monotonic() < deadline
        time.sleep(0.2)
    assert "app_failover_value 2" in scrape()


TIMEOUTS = {"socket_timeout": 0.1, "socket_connect_timeout": 0.1}
on_cluster = pytest.mark.skipif(os.environ.get("REDIS_TOPOLOGY") != "cluster", reason="requires disposable Cluster")


@contextlib.contextmanager
def lost_replies(address, marker):
    """A proxy that forwards everything, but drops the replies on a connection once it has seen the marker."""
    listener = socket.create_server(("127.0.0.1", 0))
    sockets = [listener]

    def forward(source, target, lost, watch):
        with contextlib.suppress(OSError):
            while data := source.recv(65536):
                if watch and marker in data:
                    lost.set()
                if watch or not lost.is_set():
                    target.sendall(data)
        for side in (source, target):
            with contextlib.suppress(OSError):
                side.shutdown(socket.SHUT_RDWR)

    def accept():
        with contextlib.suppress(OSError):
            while True:
                client, _ = listener.accept()
                server = socket.create_connection(address)
                sockets.extend((client, server))
                lost = threading.Event()
                threading.Thread(target=forward, args=(client, server, lost, True), daemon=True).start()
                threading.Thread(target=forward, args=(server, client, lost, False), daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    try:
        yield listener.getsockname()
    finally:
        listener.shutdown(socket.SHUT_RDWR)
        for open_socket in sockets:
            open_socket.close()


def assert_stored_once(registry, caplog, reader=metrics):
    registry.counter("lost_reply_total", "Lost reply")
    registry.histogram("lost_reply_seconds", "Lost reply", buckets=[1])
    for record in (lambda: registry.inc("lost_reply_total"), lambda: registry.observe("lost_reply_seconds", 0.5)):
        registry.guard.reset()
        caplog.clear()
        started = time.monotonic()
        record()
        assert time.monotonic() - started < 1
        assert registry.guard.until["cooldown"] > time.time() + 25
        assert caplog.text.count("Metrics storage failed") == 1
    time.sleep(0.3)
    stored = {family["name"]: family["series"] for family in reader.storage().families()}
    assert stored["app_lost_reply_total"] == [([], "1")]
    assert stored["app_lost_reply_seconds"] == [([], [1, 1], "0.5")]


def single_redis(url):
    return {"redis_url": url, "redis_client": None}


@pytest.mark.parametrize("connect", [
    lambda url: single_redis(url),
    lambda url: single_redis(url + "?retry_on_timeout=true"),
    lambda url: {"redis_client": lambda: Redis.from_url(url, **TIMEOUTS, retry=Retry(NoBackoff(), 3))},
    lambda url: {"redis_client": lambda: Redis.from_url(url, **TIMEOUTS, retry_on_timeout=True)},
    lambda url: {"redis_client": lambda: used(Redis(connection_pool=BlockingConnectionPool.from_url(
        url, **TIMEOUTS, retry=Retry(NoBackoff(), 3))))},
], ids=["url", "url with retries", "retry", "retry_on_timeout", "blocking pool"])
def test_a_write_whose_reply_is_lost_is_stored_once(connect, caplog):
    host, port = REDIS.removeprefix("redis://").split(":")
    reader = fresh(**single_redis(f"{REDIS}/15"))
    try:
        with lost_replies((host, int(port)), b"lost_reply") as (proxy, proxy_port):
            assert_stored_once(fresh(**connect(f"redis://{proxy}:{proxy_port}/15")), caplog, reader)
    finally:
        reader.wipe()


def used(client):
    client.ping()
    return client


@pytest.mark.skipif(os.environ.get("REDIS_TOPOLOGY") != "sentinel", reason="requires disposable Sentinel")
def test_a_sentinel_write_whose_reply_is_lost_is_stored_once(monkeypatch, caplog):
    with lost_replies(sentinel().discover_master("mymaster"), b"lost_reply") as proxy:
        monitor = sentinel()
        monkeypatch.setattr(monitor, "discover_master", lambda _: proxy)
        registry = fresh(redis_client=lambda: monitor.master_for("mymaster", **TIMEOUTS, retry=Retry(NoBackoff(), 3)))
        assert_stored_once(registry, caplog)


@on_cluster
@pytest.mark.parametrize("options", [{}, {"retry": Retry(NoBackoff(), 3)}])
def test_a_cluster_write_whose_reply_is_lost_is_stored_once(options, caplog):
    host = os.environ["REDIS_TEST_HOST"]
    with contextlib.ExitStack() as stack:
        proxies = {(host, port): stack.enter_context(lost_replies((host, port), b"lost_reply")) for port in range(7000, 7006)}
        registry = fresh(redis_client=lambda: RedisCluster(
            host=host, port=7000, address_remap=lambda address: proxies.get(address, address), **TIMEOUTS, **options,
        ))
        assert_stored_once(registry, caplog)


@on_cluster
def test_writes_reach_a_promoted_replica():
    metrics.counter("promoted_total", "Promoted")
    metrics.inc("promoted_total")
    store = metrics.storage()
    source = store.redis.get_node_from_key(store.layout_key)
    node = Redis(host=source.host, port=source.port, socket_timeout=30)
    assert node.wait(1, 5000) == 1
    pause = threading.Thread(target=lambda: node.execute_command("DEBUG", "SLEEP", 10))
    pause.start()
    time.sleep(0.2)
    metrics.inc("promoted_total")
    assert metrics.guard.until
    deadline = time.monotonic() + 9
    while metrics.guard.until:
        assert time.monotonic() < deadline
        time.sleep(0.2)
        metrics.guard.reset()
        metrics.inc("promoted_total")
    assert store.redis.get_node_from_key(store.layout_key).name != source.name
    assert pause.is_alive()
    pause.join()


class SlotMoves:
    """Moves the slot of the test keys from the master that has it to another one."""

    def __init__(self):
        store = metrics.storage()
        self.slot = store.redis.keyslot(store.layout_key)
        self.nodes = [Redis(host=node.host, port=node.port) for node in store.redis.get_nodes()]
        self.settle()
        primaries = [Redis(host=node.host, port=node.port) for node in store.redis.get_primaries()]
        self.source = next(node for node in primaries if self.owns(node, store.layout_key))
        self.target = next(node for node in primaries if node is not self.source)
        self.others = [node for node in primaries if node not in (self.source, self.target)]

    def owns(self, node, key):
        try:
            node.exists(key)
        except ResponseError:
            return False
        return True

    def settle(self):
        """Waits until the nodes agree on the epoch. A move made before that can be reverted."""
        deadline = time.monotonic() + 10
        while True:
            infos = [node.execute_command("CLUSTER INFO") for node in self.nodes]
            infos = [info if isinstance(info, dict) else dict(line.split(":") for line in info.decode().split()) for info in infos]
            if len({(info["cluster_state"], info["cluster_current_epoch"]) for info in infos}) == 1:
                return
            assert time.monotonic() < deadline
            threading.Event().wait(0.05)

    def set_slot(self, node, *args):
        node.execute_command("CLUSTER SETSLOT", self.slot, *args)

    def id(self, node):
        return node.execute_command("CLUSTER MYID").decode()

    def migrate(self):
        self.set_slot(self.target, "IMPORTING", self.id(self.source))
        self.set_slot(self.source, "MIGRATING", self.id(self.target))

    def cancel(self):
        for node in (self.source, self.target):
            self.set_slot(node, "STABLE")

    def finish(self):
        for node in (self.target, self.source, *self.others):
            self.set_slot(node, "NODE", self.id(self.target))

    def clear(self, node):
        for key in node.execute_command("CLUSTER GETKEYSINSLOT", self.slot, 1000):
            node.delete(key)

    def undo(self):
        self.settle()
        self.clear(self.target)
        self.source, self.target = self.target, self.source
        self.migrate()
        self.finish()


@on_cluster
def test_writes_follow_a_moved_slot():
    metrics.counter("moved_total", "Moved")
    moves = SlotMoves()
    moves.clear(moves.source)
    moves.migrate()
    moves.finish()
    try:
        for _ in range(4):
            metrics.inc("moved_total")
        assert not metrics.guard.until
        assert moves.target.hget(metrics.storage().key("counter", "app_moved_total"), "[]") == b"4"
    finally:
        moves.undo()


@on_cluster
def test_a_write_answered_with_ask_is_applied_once(monkeypatch):
    metrics.counter("asked_total", "Asked")
    moves = SlotMoves()
    moves.clear(moves.source)
    moves.migrate()
    # Redis answers TRYAGAIN to scripts with several keys until the slot has moved, and redis-py then sleeps.
    monkeypatch.setattr("redis.cluster.time.sleep", lambda _: moves.finish())
    try:
        metrics.inc("asked_total")
        assert not metrics.guard.until
        assert moves.target.hget(metrics.storage().key("counter", "app_asked_total"), "[]") == b"1"
        metrics.inc("asked_total")
        assert "app_asked_total 2" in metrics.render()
    finally:
        moves.finish()
        moves.undo()


@on_cluster
def test_a_write_answered_with_tryagain_is_applied_once(monkeypatch):
    metrics.counter("first_total", "First")
    metrics.counter("again_total", "Again")
    metrics.inc("first_total")
    moves = SlotMoves()
    moves.migrate()
    monkeypatch.setattr("redis.cluster.time.sleep", lambda _: moves.cancel())
    try:
        metrics.inc("again_total")
    finally:
        moves.cancel()
    assert not metrics.guard.until
    assert moves.source.hget(metrics.storage().key("counter", "app_again_total"), "[]") == b"1"


@on_cluster
@pytest.mark.parametrize("error, storage_errors", [
    (TimeoutError("lost"), {"storage_errors": 1}), (ClusterError("TTL exhausted."), {}), (RedisClusterException("no nodes"), {}),
])
def test_a_failed_redirect_keeps_the_other_results_and_stops(error, storage_errors, monkeypatch):
    counter = metrics.counter("redirected_total", "Redirected")
    sent = []

    def fail(*args):
        sent.append(args)
        raise error

    monkeypatch.setattr("redis.client.Pipeline.execute", lambda *_, **__: [1, TryAgainError(), TryAgainError(), 1])
    monkeypatch.setattr(metrics.storage().redis, "execute_command", fail)
    metrics.writer.write([(counter, (), 1, "inc", 1)] * 4)
    assert len(sent) == 1
    assert metrics.guard.take_pending() == {"redis_unavailable": 2, **storage_errors}
    assert metrics.guard.until
    assert metrics.storage().refresh_slots
