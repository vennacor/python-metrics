from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

REDIS_URL = "redis://localhost:6379/0"
NO_ENTRIES: Mapping[str, Any] = MappingProxyType({})
SERIES_LIMITS: Mapping[str, int] = MappingProxyType({"http_request_duration_seconds": 10000})


def _frozen(bounds: Any) -> Any:
    try:
        values = iter(bounds)
    except TypeError:
        return bounds
    try:
        return tuple(values)
    except (TypeError, ValueError, OverflowError):
        return (None,)


@dataclass
class Options:
    namespace: str
    prefix: str | None = None
    redis_url: str = REDIS_URL
    redis_client: Callable[[], Any] | None = None
    default_labels: Mapping[str, object] = field(default_factory=lambda: NO_ENTRIES)
    process_id: str | Callable[[], str] | None = None
    exemplars: Callable[[], dict[str, str] | None] | None = None
    histogram_buckets: Iterable[float] | None = None
    buckets: Mapping[str, Iterable[float]] = field(default_factory=lambda: NO_ENTRIES)
    max_series: int = 1000
    series_limits: Mapping[str, int] = field(default_factory=lambda: SERIES_LIMITS)
    strict: bool = False

    def __post_init__(self) -> None:
        if self.prefix is None:
            self.prefix = f"{self.namespace}_metrics_"
        self.histogram_buckets = _frozen(self.histogram_buckets)
        self.buckets = {name: _frozen(bounds) for name, bounds in self.buckets.items()}
