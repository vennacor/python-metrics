import hashlib
import json
from dataclasses import replace
from datetime import timedelta

import pytest

from vennacor_metrics import definition
from vennacor_metrics.storage import encode

from .conftest import fresh, metrics
from .contract import CASES, CONTRACT, configure, dump, expected_store, play


def make_histogram(buckets):
    return definition.Definition.make("histogram", "app", "h", "", [], {}, buckets)


def stored(type, name):
    store = metrics.storage()
    return {k.decode(): v.decode() for k, v in store.redis.hgetall(store.key(type, name)).items()}


@pytest.fixture
def no_default_labels(configure):
    configure(default_labels={})


def layout_key():
    return metrics.storage().prefix + "layout"


def set_layout(value):
    redis = metrics.storage().redis
    redis.delete(layout_key())
    if value == "hash":
        redis.hset(layout_key(), "version", 1)
    else:
        redis.set(layout_key(), value)


def reports(caplog):
    return [r.getMessage() for r in caplog.records if r.name == "vennacor_metrics"]


def test_copies_match_their_source():
    files = json.loads((CONTRACT / "source.json").read_text())["files"]
    assert files
    for name, source in files.items():
        assert hashlib.sha256((CONTRACT / name).read_bytes()).hexdigest() == source["sha256"]


def test_numbers():
    for value, text in json.loads((CONTRACT / "numbers.json").read_text()):
        assert definition.number(value) == text


def test_whole_number_bounds_share_a_field(no_default_labels):
    for buckets in ([1, 2.5], [1.0, 2.5]):
        registry = fresh()
        registry.histogram("h", "H", buckets=buckets)
        registry.observe("h", 0.5)
    fields = stored("histogram", "app_h")
    assert fields['{"b":1,"labelValues":[]}'] == "2"
    assert [f for f in fields if f.startswith('{"b":1')] == ['{"b":1,"labelValues":[]}']


def test_label_values():
    assert len(definition.cast("a" * 201)) == 200
    assert definition.cast(1.0) == "1"
    assert definition.cast("\ud800") == "?"


def test_delete_character_is_written_raw():
    assert encode(["\x7f"]) == '["\x7f"]'
    assert encode(["\\u007f"]) == '["\\\\u007f"]'
    assert encode(["\\\x7f/"]) == '["\\\\\x7f\\/"]'


@pytest.mark.parametrize("bound", [float("inf"), float("-inf"), float("nan"), "x", None, 10**400])
def test_bounds_must_be_finite(bound):
    with pytest.raises(definition.MetricsError):
        make_histogram([1, bound])


def test_wipe_repairs_an_old_store(no_default_labels, scrape):
    store = metrics.storage()
    key = store.key("histogram", "app_h")
    meta = '{"name":"app_h","help":"H","type":"histogram","labelNames":[],"buckets":[1.0]}'
    store.redis.hset(key, mapping={"__meta": meta, '{"b":1.0,"labelValues":[]}': 7})
    store.redis.sadd(store.keyset("histogram"), key)
    store.wipe()
    metrics.histogram("h", "H", buckets=[1.0])
    metrics.observe("h", 0.9)
    metrics.observe("h", 0.9)
    assert "app_h_count 2\n" in scrape()
    fields = stored("histogram", "app_h")
    assert fields['{"b":1,"labelValues":[]}'] == "2"
    assert not [f for f in fields if f.startswith('{"b":1.0')]


def test_fake_matches_labels_as_stored():
    metrics.counter("c", "C", ["a"])
    with metrics.fake() as fake:
        metrics.inc("c", a=1.0)
        fake.assert_incremented("c", a=1.0)
        fake.assert_incremented("c", a="1")


def test_overflow_bucket_stays_text(no_default_labels, scrape):
    metrics.histogram("h", "H", buckets=[1])
    metrics.observe("h", 5)
    assert stored("histogram", "app_h")['{"b":"+Inf","labelValues":[]}'] == "1"
    assert 'app_h_bucket{le="+Inf"} 1\n' in scrape()


@pytest.mark.parametrize("order", [("1.0", "1"), ("1", "1.0"), ('"1"', "1"), ("1", '"1"')])
def test_other_spellings_of_a_bound_are_not_counted(no_default_labels, order):
    store = metrics.storage()
    key, examples = store.key("histogram", "app_h"), store.key("exemplars", "app_h")
    meta = '{"name":"app_h","help":"H","type":"histogram","labelNames":[],"buckets":[1]}'
    store.redis.hset(key, "__meta", meta)
    for bound in order:
        field = f'{{"b":{bound},"labelValues":[]}}'
        store.redis.hset(key, field, 1 if bound == "1" else 7)
        example = {"labels": {"spelled": bound}, "value": 0.5, "ts": 1}
        store.redis.hset(examples, field, json.dumps(example))
    store.redis.sadd(store.keyset("histogram"), key)
    body = metrics.render(openmetrics=True)
    assert 'app_h_bucket{le="1"} 1 # {spelled="1"} 0.5 1\n' in body
    assert "app_h_count 1\n" in body


def test_numbers_are_stored_as_text(no_default_labels, monkeypatch):
    monkeypatch.setattr("time.time", lambda: 120.0)
    registry = fresh()
    registry.histogram("h", "H", buckets=[1.0, 2.5, 1e17])
    registry.observe("h", 2.0)
    registry.gauge("level", "Level")
    registry.set("level", 2.0)
    registry.gauge("depth", "Depth").collect(lambda: 2.0)
    registry.collect(120)
    fields = stored("histogram", "app_h")
    assert fields['{"b":2.5,"labelValues":[]}'] == "1"
    assert '"buckets":[1,2.5,1.0e+17]' in fields["__meta"]
    assert stored("gauge", "app_level")["[]"] == "2"
    assert stored("gauge", "app_depth")["[]"] == "2"
    assert stored("gauge", "app_metrics_collect_last_success_timestamp_seconds")['["depth"]'] == "120"


def test_store_renders_as_expected(fixture_store, scrape):
    for line in (CONTRACT / "store.jsonl").read_text().splitlines():
        fixture_store.redis.execute_command(*json.loads(line))
    assert sorted(scrape().splitlines()) == sorted((CONTRACT / "expected.txt").read_text().splitlines())


@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_write_cases(fixture_store, case):
    redis = fixture_store.redis
    for command in case["before"]:
        redis.execute_command(*command)
    writers = {step["writer"]: configure(metrics.options, case) for step in case["steps"]}
    for step in case["steps"]:
        before = dump(redis)
        play(case, step, writers)
        if step.get("refused"):
            assert dump(redis) == before
    assert dump(redis) == expected_store(case)


def registry():
    registry = fresh()
    registry.counter("c", "C")
    registry.gauge("g", "G")
    registry.histogram("h", "H")
    registry.gauge("depth", "Depth").collect(lambda: 2)
    return registry


@pytest.mark.parametrize("layout, shown", [("2", "2"), (b"\xff", r"\\xff"), ("hash", "not a string")])
def test_unknown_layout_stops_everything(layout, shown):
    writer = registry()
    writer.inc("c")
    writer.set("g", 1)
    writer.observe("h", 1)
    writer.info("build", "Build", version="1")
    writer.collect(60)
    set_layout(layout)
    store = metrics.storage()
    before = dump(store.redis)

    for call in (
        lambda r: r.inc("c"),
        lambda r: r.set("g", 2),
        lambda r: r.observe("h", 2),
        lambda r: r.remove("c"),
        lambda r: r.remove("h"),
        lambda r: r.clear("g"),
        lambda r: r.info("build", "Build", version="2"),
        lambda r: r.collect(120),
    ):
        call(registry())
        assert dump(store.redis) == before

    with pytest.raises(definition.MetricsError, match="layout"):
        store.replace_gauge(writer.definitions["depth"], [((), 3)], 3, 180)
    for read in (
        lambda: list(store.families()),
        lambda: list(store.families(scope="local")),
        lambda: store.prune(2**40),
        lambda: store.prune_expired(2**40),
        lambda: store.forget("app_c"),
        lambda: registry().collect(120, strict=True),
    ):
        with pytest.raises(definition.MetricsError, match=f"{shown}.* 1\\b"):
            read()
    assert dump(store.redis) == before


def test_unknown_layout_fails_a_scrape(scrape):
    set_layout("2")
    with pytest.raises(definition.MetricsError, match=r"\b2\b.*\b1\b"):
        scrape()


@pytest.mark.parametrize("debug", [False, True])
@pytest.mark.parametrize("record", [lambda r: r.inc("c"), lambda r: r.info("build", "Build", version="1")], ids=["inc", "info"])
def test_unknown_layout_pauses_recording(configure, monkeypatch, caplog, debug, record):
    configure(strict=debug)
    monkeypatch.setattr("time.time", lambda: 1000.0)
    set_layout("2")
    writer = registry()
    record(writer)
    record(writer)
    assert reports(caplog) == ["Metrics storage failed; recording pauses for 30 seconds."]
    assert "layout" in str(caplog.records[-1].exc_info[1])
    assert writer.guard.until["cooldown"] == 1030
    assert writer.guard.pending == {"redis_unavailable": 2}
    set_layout("1")
    monkeypatch.setattr("time.time", lambda: 1031.0)
    record(writer)
    assert stored("counter", "app_metrics_dropped_writes_total") == {
        "__meta": stored("counter", "app_metrics_dropped_writes_total")["__meta"], '["redis_unavailable"]': "2",
    }


@pytest.mark.parametrize("debug", [False, True])
def test_unknown_layout_in_scheduled_gauges(configure, caplog, debug):
    configure(strict=debug)
    set_layout("2")
    calls = []
    writer = fresh()
    writer.gauge("depth", "Depth").collect(lambda: calls.append(1))
    assert writer.collect(120) == ["depth"]
    assert reports(caplog) == [
        "Metrics storage failed; recording pauses for 30 seconds.", "Scheduled gauge [depth] failed to collect.",
    ]
    assert calls == []
    assert writer.guard.pending == {"redis_unavailable": 1}
    assert dump(metrics.storage().redis) == {layout_key(): "2"}


def test_unknown_layout_is_reported_when_no_gauge_is_due(caplog):
    set_layout("2")
    writer = fresh()
    writer.gauge("depth", "Depth").collect(lambda: 1, every=timedelta(minutes=2))
    assert writer.collect(60) == []
    assert reports(caplog) == ["Metrics storage failed; recording pauses for 30 seconds."]


def test_refused_scheduled_gauge_is_counted(no_default_labels, monkeypatch, caplog):
    writer = fresh()
    writer.gauge("depth", "Depth").collect(lambda: 1)
    replace_gauge = writer.storage().replace_gauge

    def refused(*args):
        set_layout("2")
        try:
            replace_gauge(*args)
        finally:
            set_layout("1")

    monkeypatch.setattr(writer.storage(), "replace_gauge", refused)
    assert writer.collect(120) == ["depth"]
    assert reports(caplog) == ["Scheduled gauge [depth] failed to collect."]
    assert stored("counter", "app_metrics_collect_failures_total")['["depth"]'] == "1"
    assert stored("gauge", "app_depth") == {}


@pytest.mark.parametrize("command", ["inc", "set", "observe", "clear", "info", "collect"])
def test_a_stored_change_sets_the_layout_key(command):
    writer = registry()
    {
        "inc": lambda: writer.inc("c"),
        "set": lambda: writer.set("g", 1),
        "observe": lambda: writer.observe("h", 1),
        "clear": lambda: writer.clear("c"),
        "info": lambda: writer.info("build", "Build", version="1"),
        "collect": lambda: writer.storage().replace_gauge(writer.definitions["depth"], [((), 1)], 1, 60),
    }[command]()
    assert writer.storage().redis.get(layout_key()) == b"1"


def test_a_refused_change_does_not_set_the_layout_key(configure):
    configure(max_series=1)
    writer, other = registry(), fresh()
    store = writer.storage()
    writer.remove("c")
    assert dump(store.redis) == {}

    writer.counter("limited", "Limited", ["a"])
    writer.inc("limited", a=1)
    writer.inc("c")
    success = writer.gauge("success", "Success", ["gauge"]).definition
    depth = writer.definitions["depth"]
    store.replace_gauge(depth, [((), 1)], 2, 120, success, (1, 1))
    store.redis.delete(layout_key())
    before = dump(store.redis)

    writer.inc("limited", a=2)
    other.counter("c", "C", ["a"])
    other.inc("c", a=1)
    other.guard.take_pending()
    other.clear("c")
    store.replace_gauge(depth, [((), 5)], 1, 60, success, (1, 1))
    full = writer.gauge("full", "Full").definition
    conflict = other.gauge("success", "Success", ["gauge", "b"]).definition
    with pytest.raises(definition.MetricsError, match="limit"):
        store.replace_gauge(full, [((), 1)], 3, 180, success, (1, 1))
    with pytest.raises(definition.MetricsError, match="conflicts"):
        store.replace_gauge(full, [((), 1)], 3, 180, replace(conflict, own_labels=1, default_values=("x",)), (1, 1))
    with pytest.raises(definition.MetricsError, match="conflicts"):
        store.replace_gauge(replace(depth, name="app_c"), [((), 1)], 3, 180)
    assert dump(store.redis) == before


@pytest.mark.parametrize("layout", ["1", "2", "hash"])
def test_wipe_removes_the_layout_key(layout):
    registry().inc("c")
    set_layout(layout)
    metrics.storage().wipe()
    assert dump(metrics.storage().redis) == {}


def test_an_interrupted_wipe_can_be_repeated(monkeypatch):
    writer = registry()
    for i in range(120):
        writer.counter(f"c{i}", "").inc()
    set_layout("2")
    store = metrics.storage()
    unlink, calls = store.redis.unlink, []

    def fail_second(*keys):
        calls.append(keys)
        if len(calls) == 2:
            raise ConnectionError
        return unlink(*keys)

    monkeypatch.setattr(store.redis, "unlink", fail_second)
    with pytest.raises(ConnectionError):
        store.wipe()
    assert store.redis.get(layout_key()) == b"2"
    assert len(store.redis.smembers(store.keyset("counter"))) == 120
    store.wipe()
    assert dump(store.redis) == {}


def test_a_lone_surrogate_in_help_is_replaced():
    fresh().counter("bad", "bad \udcff").inc()
    assert json.loads(stored("counter", "app_bad")["__meta"])["help"] == "bad ?"


def test_an_emptied_store_is_rebuilt():
    writer = registry()
    redis = writer.storage().redis
    writer.inc("c")
    for key in list(redis.scan_iter(match=writer.storage().prefix + "*")):
        redis.delete(key)
    assert dump(redis) == {}
    writer.inc("c")
    assert redis.get(layout_key()) == b"1"
    fields = stored("counter", "app_c")
    assert fields["[]"] == "1"
    assert json.loads(fields["__meta"])["name"] == "app_c"
