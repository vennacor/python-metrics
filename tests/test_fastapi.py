import asyncio
import re
from pathlib import Path

import pytest
from fastapi import APIRouter, BackgroundTasks
from fastapi.responses import StreamingResponse
from fastapi.testclient import TestClient
from starlette.requests import ClientDisconnect

from tests.conftest import REDIS
from vennacor_metrics import process

README = (Path(__file__).parent.parent / "README.md").read_text()


@pytest.fixture
def example(monkeypatch, unowned_process):
    monkeypatch.setenv("REDIS_URL", f"{REDIS}/15")
    code = re.search(r"^## FastAPI$.*?^```python\n(.*?)^```$", README, re.S | re.M)
    assert code, "README.md has no FastAPI example."
    namespace = {"__name__": "example"}
    exec(code[1], namespace)
    yield namespace
    namespace["metrics"].background.executor.shutdown()


@pytest.fixture
def scrape(example):
    def scrape(client):
        example["metrics"].background.executor.submit(lambda: None).result()
        response = client.get("/metrics")
        assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
        return response.text

    return scrape


def test_routes_unmatched_paths_and_background_writes(example, scrape):
    app, metrics = example["app"], example["metrics"]
    metrics.counter("from_background_total", "Background writes")
    buffered = []

    @app.get("/background")
    def background(tasks: BackgroundTasks):
        tasks.add_task(lambda: (metrics.inc("from_background_total"), buffered.append(metrics._buffer.get())))

    client = TestClient(app)
    assert client.get("/users/1").status_code == 200
    assert client.get("/orders/1").status_code == 200
    assert client.get("/background").status_code == 200
    assert client.get("/missing").status_code == 404
    assert client.post("/users/1").status_code == 405
    assert client.request("BREW", "/users/1").status_code == 405

    body = scrape(client)
    count = "shop_http_request_duration_seconds_count"
    assert f'{count}{{method="GET",route="/users/{{user_id}}",status="200"}} 1' in body
    assert f'{count}{{method="GET",route="/orders/{{order_id}}",status="200"}} 1' in body
    assert f'{count}{{method="GET",route="unmatched",status="404"}} 1' in body
    assert f'{count}{{method="POST",route="/users/{{user_id}}",status="405"}} 1' in body
    assert f'{count}{{method="OTHER",route="/users/{{user_id}}",status="405"}} 1' in body
    assert "shop_from_background_total 1" in body
    assert process._thread is not None
    assert "/missing" not in body
    assert buffered[0] is not None


def test_exceptions_count_as_500_and_still_raise(example, scrape):
    app = example["app"]

    @app.get("/broken")
    def broken():
        raise RuntimeError("broken")

    client = TestClient(app)
    with pytest.raises(RuntimeError, match="broken"):
        client.get("/broken")
    assert TestClient(app, raise_server_exceptions=False).get("/broken").status_code == 500

    assert 'count{method="GET",route="/broken",status="500"} 2' in scrape(client)


def test_streams_are_timed_to_the_last_chunk(example, scrape):
    app, metrics = example["app"], example["metrics"]
    metrics.counter("chunks_total", "Chunks sent")

    @app.get("/stream")
    async def stream():
        async def chunks():
            for chunk in ("a", "b"):
                metrics.inc("chunks_total")
                yield chunk

        return StreamingResponse(chunks())

    @app.get("/cut")
    async def cut():
        async def chunks():
            yield "a"
            raise RuntimeError("cut")

        return StreamingResponse(chunks())

    client = TestClient(app)
    assert client.get("/stream").text == "ab"
    with pytest.raises(RuntimeError, match="cut"):
        client.get("/cut")

    body = scrape(client)
    assert 'count{method="GET",route="/stream",status="200"} 1' in body
    assert 'count{method="GET",route="/cut",status="500"} 1' in body
    assert "shop_chunks_total 2" in body


def test_client_disconnect_keeps_the_sent_status(example, scrape):
    app = example["app"]

    @app.get("/left")
    async def left():
        async def chunks():
            yield "a"
            yield "b"

        return StreamingResponse(chunks())

    scope = {
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"}, "http_version": "1.1", "method": "GET",
        "scheme": "http", "path": "/left", "raw_path": b"/left", "query_string": b"", "root_path": "", "headers": [],
        "client": ("test", 1), "server": ("test", 80), "state": {},
    }

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        if message["type"] == "http.response.body":
            raise OSError("client left")

    with pytest.raises(ClientDisconnect):
        asyncio.run(app(scope, receive, send))

    assert 'count{method="GET",route="/left",status="200"} 1' in scrape(TestClient(app))


def test_failed_background_task_keeps_the_sent_status(example, scrape):
    app = example["app"]

    @app.get("/late")
    def late(tasks: BackgroundTasks):
        def fail():
            raise RuntimeError("late")

        tasks.add_task(fail)

    client = TestClient(app)
    with pytest.raises(RuntimeError, match="late"):
        client.get("/late")

    body = scrape(client)
    assert 'count{method="GET",route="/late",status="200"} 1' in body
    assert 'route="/late",status="500"' not in body


def test_included_routers_keep_their_prefix(example, scrape):
    router = APIRouter()

    @router.get("/{item_id}")
    def item(item_id: int):
        return {}

    app = example["app"]
    app.include_router(router, prefix="/items")
    app.include_router(router, prefix="/parts")
    client = TestClient(app)
    assert client.get("/items/1").status_code == 200
    assert client.get("/parts/1").status_code == 200

    body = scrape(client)
    assert 'count{method="GET",route="/items/{item_id}",status="200"} 1' in body
    assert 'count{method="GET",route="/parts/{item_id}",status="200"} 1' in body
