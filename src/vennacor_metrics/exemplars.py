import re
import time
from collections.abc import Callable

from .definition import LABEL
from .storage import encode


def opentelemetry() -> dict[str, str] | None:
    from opentelemetry import trace

    context = trace.get_current_span().get_span_context()
    if context.is_valid:
        return {"trace_id": format(context.trace_id, "032x")}
    return None


def sentry() -> dict[str, str] | None:
    import sentry_sdk

    span = sentry_sdk.get_current_span()
    if span and re.fullmatch(r"[0-9a-fA-F]{32}", span.trace_id):
        return {"trace_id": span.trace_id.lower()}
    return None


def capture(provider: Callable[[], dict[str, str] | None], value) -> str | None:
    try:
        labels = provider()
        if not isinstance(labels, dict) or not labels:
            return None
        for key, label in labels.items():
            if not LABEL.fullmatch(key) or key.startswith("__") or not isinstance(label, str):
                return None
            label.encode("utf-8")
        if sum(len(key) + len(label) for key, label in labels.items()) <= 128:
            return encode({"labels": labels, "value": value, "ts": time.time()})
        return None
    except Exception:
        return None
