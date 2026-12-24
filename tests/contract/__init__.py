import json
from pathlib import Path
from unittest.mock import patch

from vennacor_metrics import Metrics, MetricsError

CONTRACT = Path(__file__).parent
CASES = json.loads((CONTRACT / "writes.json").read_text())


def configure(options, case):
    return Metrics(**{**vars(options), **case["settings"]})


def expected_store(case):
    return {key: sorted(value) if isinstance(value, list) else value for key, value in case["store"].items()}


def play(case, step, writers):
    writer = writers[step["writer"]]
    op, name = getattr(writer, step["op"]), step["name"]
    with patch("time.time", return_value=case["now"]), patch.object(writer.logger, "error") as report:
        try:
            if step["op"] in ("inc", "observe"):
                op(name, step["value"], **step["labels"])
            else:
                op(name, step["help"], step["labels"], *([step["buckets"]] if "buckets" in step else []))
            refused = report.called
        except MetricsError:
            refused = True
    assert refused == step.get("refused", False), (case["name"], step, report.call_args)
    if refused:
        writer.guard.take_pending()


def dump(redis):
    def text(value):
        return value.decode(errors="surrogateescape")

    store = {}
    for key in redis.scan_iter():
        type = redis.type(key)
        if type == b"string":
            value = text(redis.get(key))
        elif type == b"set":
            value = sorted(map(text, redis.smembers(key)))
        elif type == b"zset":
            value = {text(member): score for member, score in redis.zrange(key, 0, -1, withscores=True)}
        else:
            value = {text(field): text(content) for field, content in redis.hgetall(key).items()}
            if "__meta" in value:
                value["__meta"] = json.loads(value["__meta"])
        store[text(key)] = value
    return store
