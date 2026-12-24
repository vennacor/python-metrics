from __future__ import annotations

import contextvars
import os
import threading
import time
from urllib.parse import urlsplit

from .definition import MetricsError
from .metrics import Metrics

METHODS = {"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "TRACE", "CONNECT"}
_metrics: Metrics | None = None
_lock = threading.RLock()
_sending: contextvars.ContextVar = contextvars.ContextVar("vennacor_metrics_sending", default=None)
_redirecting: contextvars.ContextVar = contextvars.ContextVar("vennacor_metrics_redirecting", default=None)


def _after_fork():
    global _lock
    _lock = threading.RLock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def instrument_http_clients(metrics: Metrics) -> None:
    with _lock:
        _check_owner(metrics)
        _define(metrics)
        connect(metrics)


def connect(metrics: Metrics) -> None:
    global _metrics
    with _lock:
        if metrics is _metrics:
            return
        _check_owner(metrics)
        _instrument_requests()
        _instrument_httpx()
        _metrics = metrics


def _check_owner(metrics):
    if _metrics not in (None, metrics):
        raise ValueError("Another metrics registry already instruments HTTP clients in this process.")


def _define(metrics):
    metrics.histogram("http_client_request_duration_seconds", "Outgoing HTTP request duration", ["host", "method", "status"])
    metrics.counter("http_client_connection_failures_total", "Outgoing HTTP requests that failed to connect or timed out", ["host", "method"])


def _quietly(record, *args, **labels):
    try:
        record(*args, **labels)
    except MetricsError:
        pass


def _labels(url, method):
    try:
        host = urlsplit(str(url)).hostname or ""
    except ValueError:
        host = ""
    return {"host": host, "method": method if method in METHODS else "OTHER"}


def _observe(url, method, start, status):
    _quietly(_metrics.observe, "http_client_request_duration_seconds", time.perf_counter() - start, status=status, **_labels(url, method))


def _failed(url, method):
    _quietly(_metrics.inc, "http_client_connection_failures_total", **_labels(url, method))


def _instrument_requests():
    try:
        import requests
    except ImportError:
        return
    original = requests.Session.send
    if getattr(original, "_vennacor_metrics", False):
        return

    follow = requests.Session.resolve_redirects

    def resolve_redirects(self, *args, **kwargs):
        hops = follow(self, *args, **kwargs)
        if _sending.get() is not self:
            yield from hops
            return
        while True:
            token = _redirecting.set(self)
            try:
                hop = next(hops, None)
            finally:
                _redirecting.reset(token)
            if hop is None:
                return
            yield hop

    def send(self, request, **kwargs):
        if _metrics is None:
            return original(self, request, **kwargs)
        if _redirecting.get() is self:
            # A response hook on the redirect can send requests of its own.
            token = _redirecting.set(None)
            try:
                return original(self, request, **kwargs)
            finally:
                _redirecting.reset(token)
        token = _sending.set(self)
        start = time.perf_counter()
        try:
            response = original(self, request, **kwargs)
        except requests.RequestException:
            _failed(request.url, request.method)
            raise
        finally:
            _sending.reset(token)
        _observe(request.url, request.method, start, response.status_code)
        return response

    send._vennacor_metrics = True
    requests.Session.send, requests.Session.resolve_redirects = send, resolve_redirects


def _instrument_httpx():
    try:
        import httpx
    except ImportError:
        return
    sync, asynchronous = httpx.Client.send, httpx.AsyncClient.send
    if getattr(sync, "_vennacor_metrics", False):
        return

    def send(self, request, **kwargs):
        if _metrics is None:
            return sync(self, request, **kwargs)
        start = time.perf_counter()
        try:
            response = sync(self, request, **kwargs)
        except httpx.TransportError:
            _failed(request.url, request.method)
            raise
        _observe(request.url, request.method, start, response.status_code)
        return response

    async def asend(self, request, **kwargs):
        if _metrics is None:
            return await asynchronous(self, request, **kwargs)
        start = time.perf_counter()
        try:
            response = await asynchronous(self, request, **kwargs)
        except httpx.TransportError:
            _failed(request.url, request.method)
            raise
        _observe(request.url, request.method, start, response.status_code)
        return response

    send._vennacor_metrics = asend._vennacor_metrics = True
    httpx.Client.send, httpx.AsyncClient.send = send, asend
