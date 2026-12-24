import json
import os
import subprocess
from itertools import cycle
from pathlib import Path

import pytest

from tests.conftest import metrics
from tests.contract import CASES, CONTRACT, configure, dump, expected_store, play
from vennacor_metrics import MetricsError

PHP_METRICS = Path(os.environ.get("PHP_METRICS", "")).resolve()

pytestmark = pytest.mark.skipif(not os.environ.get("PHP_METRICS"), reason="PHP_METRICS is not set")


@pytest.fixture(scope="module")
def php_process():
    command = [
        "docker", "run", "--rm", "-i", "--network", "host",
        "-v", f"{PHP_METRICS}:/php-metrics:ro", "-v", f"{Path(__file__).parent}:/interop:ro",
        "-e", "REDIS_URL", "php:8.4-cli", "php", "-d", "display_errors=stderr", "/interop/play.php",
    ]
    env = {**os.environ, "REDIS_URL": metrics.options.redis_url}
    with subprocess.Popen(command, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
        yield process


@pytest.fixture
def php(php_process):
    def ask(**request):
        print(json.dumps(request), file=php_process.stdin, flush=True)
        line = php_process.stdout.readline()
        assert line, "play.php stopped"
        reply = json.loads(line)
        assert "error" not in reply, reply["error"]
        return reply

    ask(reset=True)
    return ask


def play_php(php, case, step):
    php(settings=case["settings"], now=case["now"], writer=step["writer"], step=step)


def test_shared_histogram(fixture_store, php):
    case = {
        "settings": {"namespace": "app", "prefix": "metrics:", "default_labels": {}, "max_series": 1000},
        "now": 1700000000,
    }
    define = {"writer": 1, "op": "histogram", "name": "wait_seconds", "help": "Wait", "labels": []}
    observe = {"writer": 1, "op": "observe", "name": "wait_seconds", "labels": {}, "value": 0.9}
    play_php(php, case, {**define, "buckets": [0.5, 1, 2.5]})
    play_php(php, case, observe)
    registry = configure(metrics.options, case)
    registry.histogram("wait_seconds", "Wait", buckets=[0.5, 1.0, 2.5])
    registry.observe("wait_seconds", 0.9)

    for text in (php(render=True)["text"], registry.render()):
        lines = [line for line in text.splitlines() if line.startswith(("app_wait_seconds_count", "app_wait_seconds_sum"))]
        assert sorted(lines) == ["app_wait_seconds_count 2", "app_wait_seconds_sum 1.8"]


@pytest.mark.parametrize("first", ["php", "python"])
@pytest.mark.parametrize("case", CASES, ids=lambda case: case["name"])
def test_cases_with_mixed_writers(fixture_store, php, case, first):
    reader = configure(metrics.options, case)
    redis = fixture_store.redis
    for command in case["before"]:
        redis.execute_command(*command)
    writers = {step["writer"]: configure(metrics.options, case) for step in case["steps"]}
    recorders = cycle(["php", "python"] if first == "php" else ["python", "php"])
    for step in case["steps"]:
        languages = [next(recorders)] if step["op"] in ("inc", "observe") else ["php", "python"]
        before = dump(redis)
        for language in languages:
            if language == "php":
                play_php(php, case, step)
            else:
                play(case, step, writers)
            if step.get("refused"):
                assert dump(redis) == before
    assert dump(redis) == expected_store(case)

    if case["store"]["{metrics:}layout"] != "1":
        with pytest.raises(AssertionError, match="layout"):
            php(render=True)
        with pytest.raises(MetricsError, match="layout"):
            reader.render()
        return
    lines = sorted(php(render=True)["text"].splitlines())
    assert any(lines)
    assert sorted(reader.render().splitlines()) == lines


def test_copies_match_the_checkout():
    fixtures = PHP_METRICS / "tests/Fixtures"
    source = json.loads((CONTRACT / "source.json").read_text())
    assert source["files"]
    for name, file in source["files"].items():
        assert (CONTRACT / name).read_bytes() == (fixtures / file["path"].removeprefix("fixtures/")).read_bytes()
    assert json.loads((fixtures / "source.json").read_text())["commit"] == source["commit"]
