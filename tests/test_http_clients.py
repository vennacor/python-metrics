import asyncio
import sys
import threading
import time
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import pytest
import requests

from vennacor_metrics import Metrics, MetricsError, http_clients
from vennacor_metrics.http_clients import connect, instrument_http_clients

from .conftest import fresh, metrics


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/slow":
            time.sleep(0.5)
        redirect = {"/moved": "/missing", "/gone": "http://127.0.0.1:1/"}.get(self.path)
        self.send_response(302 if redirect else 404 if self.path == "/missing" else 200)
        if redirect:
            self.send_header("Location", redirect)
        self.end_headers()

    def log_message(self, *args):
        pass


@pytest.fixture(scope="module")
def server():
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://localhost:{httpd.server_port}"
    httpd.shutdown()
    httpd.server_close()


def sends():
    return requests.Session.send, httpx.Client.send, httpx.AsyncClient.send


@pytest.fixture(autouse=True)
def unowned(monkeypatch):
    monkeypatch.setattr(http_clients, "_metrics", None)
    for cls in (requests.Session, httpx.Client, httpx.AsyncClient):
        monkeypatch.setattr(cls, "send", cls.send)
    monkeypatch.setattr(requests.Session, "resolve_redirects", requests.Session.resolve_redirects)


def test_requests(server, scrape):
    instrument_http_clients(metrics)
    requests.get(f"{server}/ok")
    requests.get(f"{server}/missing")
    with pytest.raises(requests.ConnectionError):
        requests.get("http://127.0.0.1:1/")
    with pytest.raises(requests.Timeout):
        requests.get(f"{server}/slow", timeout=0.05)

    output = scrape()
    assert 'app_http_client_request_duration_seconds_count{host="localhost",method="GET",status="200"} 1' in output
    assert 'app_http_client_request_duration_seconds_count{host="localhost",method="GET",status="404"} 1' in output
    assert 'app_http_client_connection_failures_total{host="127.0.0.1",method="GET"} 1' in output
    assert 'app_http_client_connection_failures_total{host="localhost",method="GET"} 1' in output


def test_httpx(server, scrape):
    instrument_http_clients(metrics)
    httpx.get(f"{server}/ok")

    async def fetch():
        async with httpx.AsyncClient() as client:
            await client.post(f"{server}/missing")
            with pytest.raises(httpx.ConnectError):
                await client.put("http://127.0.0.1:1/")

    asyncio.run(fetch())
    with pytest.raises(httpx.ConnectError):
        httpx.get("http://127.0.0.1:1/")

    output = scrape()
    assert 'app_http_client_request_duration_seconds_count{host="localhost",method="GET",status="200"} 1' in output
    assert 'app_http_client_request_duration_seconds_count{host="localhost",method="POST",status="501"} 1' in output
    assert 'app_http_client_connection_failures_total{host="127.0.0.1",method="GET"} 1' in output
    assert 'app_http_client_connection_failures_total{host="127.0.0.1",method="PUT"} 1' in output


@pytest.mark.parametrize("get, error", [(requests.get, requests.ConnectionError), (partial(httpx.get, follow_redirects=True), httpx.ConnectError)])
def test_redirects_count_as_one_request(get, error, server):
    instrument_http_clients(metrics)
    with metrics.fake() as fake:
        assert get(f"{server}/moved").status_code == 404
        with pytest.raises(error):
            get(f"{server}/gone")
        get(f"{server}/ok")
    assert [(name.split("_")[2], labels["host"], labels.get("status")) for _, name, labels, _ in fake.records] == [
        ("request", "localhost", "404"), ("connection", "localhost", None), ("request", "localhost", "200")
    ]


@pytest.mark.parametrize("path", ["/ok", "/moved"])
def test_requests_from_response_hooks_are_counted(path, server):
    instrument_http_clients(metrics)
    session = requests.Session()

    def refresh(response, **_):
        if not response.is_redirect and "127.0.0.1" not in response.url:
            session.get(server.replace("localhost", "127.0.0.1") + "/moved")

    session.hooks["response"].append(refresh)
    with metrics.fake() as fake:
        session.get(f"{server}{path}")
    assert [labels["host"] for _, _, labels, _ in fake.records] == ["127.0.0.1", "localhost"]


def test_redirects_followed_by_the_caller_are_counted(server):
    instrument_http_clients(metrics)
    session = requests.Session()
    with metrics.fake() as fake:
        response = session.get(f"{server}/moved", allow_redirects=False)
        list(session.resolve_redirects(response, response.request))
    assert [labels["status"] for _, _, labels, _ in fake.records] == ["302", "404"]


def test_unknown_methods_share_one_label(server, scrape):
    instrument_http_clients(metrics)
    requests.request("PURGE", f"{server}/ok")

    assert 'method="OTHER",status="501"} 1' in scrape()


def test_metric_errors_never_reach_the_caller(server, configure):
    configure(strict=True, series_limits={"http_client_request_duration_seconds": 1})
    instrument_http_clients(metrics)
    requests.get(f"{server}/ok")

    assert requests.get(f"{server}/missing").status_code == 404
    assert httpx.get(f"{server}/missing").status_code == 404

    async def fetch():
        async with httpx.AsyncClient() as client:
            return await client.get(f"{server}/missing")

    assert asyncio.run(fetch()).status_code == 404


def test_unparsable_url_keeps_the_client_error(scrape):
    instrument_http_clients(metrics)
    request = requests.Request("GET", "http://localhost/").prepare()
    request.url = "foo://[bad"
    with pytest.raises(requests.exceptions.InvalidSchema):
        requests.Session().send(request, proxies={})

    assert 'app_http_client_connection_failures_total{host="",method="GET"} 1' in scrape()


@pytest.mark.parametrize("client, error", [(requests.Session, requests.ConnectionError), (httpx.Client, httpx.ConnectError)])
def test_client_errors_propagate_unchanged(client, error, monkeypatch):
    raised = error("boom")

    def send(self, request, **kwargs):
        raise raised

    monkeypatch.setattr(client, "send", send)
    instrument_http_clients(metrics)
    with pytest.raises(error) as caught:
        client().get("http://localhost/")

    assert caught.value is raised


def test_repeat_calls_patch_once(server, scrape):
    instrument_http_clients(metrics)
    patched = sends()
    instrument_http_clients(metrics)
    connect(metrics)
    assert sends() == patched
    requests.get(server)

    assert 'app_http_client_request_duration_seconds_count{host="localhost",method="GET",status="200"} 1' in scrape()


def test_instrumenting_after_connect_defines_the_metrics(server, scrape):
    connect(metrics)
    patched = sends()
    instrument_http_clients(metrics)
    assert sends() == patched
    requests.get(server)

    assert 'app_http_client_request_duration_seconds_count{host="localhost",method="GET",status="200"} 1' in scrape()


def test_another_registry_is_rejected_before_anything_happens():
    instrument_http_clients(metrics)
    patched = sends()
    other = Metrics("other")
    for call in (instrument_http_clients, connect):
        with pytest.raises(ValueError):
            call(other)

    assert not other.definitions
    assert sends() == patched
    assert http_clients._metrics is metrics


def test_only_one_of_two_racing_registries_is_accepted(monkeypatch):
    define = http_clients._define

    def slow_define(registry):
        define(registry)
        time.sleep(0.1)

    monkeypatch.setattr(http_clients, "_define", slow_define)
    accepted, rejected = [], []

    def claim(registry):
        try:
            instrument_http_clients(registry)
            accepted.append(registry)
        except ValueError:
            rejected.append(registry)

    threads = [threading.Thread(target=claim, args=(Metrics(name),)) for name in ("one", "two")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(accepted) == len(rejected) == 1
    assert http_clients._metrics is accepted[0]
    assert not rejected[0].definitions


def test_patches_without_an_owner_only_call_through(server, monkeypatch):
    instrument_http_clients(metrics)
    monkeypatch.setattr(http_clients, "_metrics", None)

    async def fetch():
        async with httpx.AsyncClient() as client:
            return await client.get(f"{server}/ok")

    with metrics.fake() as fake:
        assert requests.get(f"{server}/ok").status_code == 200
        assert httpx.get(f"{server}/ok").status_code == 200
        assert asyncio.run(fetch()).status_code == 200
        with pytest.raises(requests.ConnectionError):
            requests.get("http://127.0.0.1:1/")
        with pytest.raises(httpx.ConnectError):
            httpx.get("http://127.0.0.1:1/")
        fake.assert_nothing_recorded()


def test_failed_define_leaves_the_clients_free():
    broken = fresh(strict=True)
    broken.counter("http_client_request_duration_seconds", "Taken")
    before = sends()
    with pytest.raises(MetricsError):
        instrument_http_clients(broken)

    assert http_clients._metrics is None
    assert sends() == before


@pytest.mark.parametrize("missing", [["requests"], ["httpx"], ["requests", "httpx"]])
def test_missing_clients_are_skipped(missing, monkeypatch):
    for name in missing:
        monkeypatch.setitem(sys.modules, name, None)
    before = sends()
    instrument_http_clients(metrics)

    assert http_clients._metrics is metrics
    patched = [old is not new for old, new in zip(before, sends())]
    assert patched == ["requests" not in missing, "httpx" not in missing, "httpx" not in missing]
