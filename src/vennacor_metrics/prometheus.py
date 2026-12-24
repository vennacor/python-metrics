from threading import Lock

import prometheus_client
from prometheus_client.openmetrics import exposition

_warned: set[str] = set()
_lock = Lock()
_suffixes = {
    "counter": ("_total", "_created"),
    "histogram": ("_bucket", "_count", "_sum", "_created"),
    "gaugehistogram": ("_bucket", "_gcount", "_gsum"),
    "summary": ("_count", "_sum", "_created"),
    "info": ("_info",),
}


class _LocalRegistry:
    def __init__(self, local_names, logger):
        self.local_names = local_names
        self.logger = logger

    def collect(self):
        for family in prometheus_client.REGISTRY.collect():
            names = {family.name, *(family.name + suffix for suffix in _suffixes.get(family.type, ()))}
            names.update(sample.name for sample in family.samples)
            if self.local_names.isdisjoint(map(exposition.escape_metric_name, names)):
                yield family
                continue
            with _lock:
                if family.name not in _warned:
                    _warned.add(family.name)
                    self.logger.warning("Skipping prometheus_client family %s because it overlaps a local metric", family.name)


def render_registry(local_names, openmetrics, logger):
    encode = exposition.generate_latest if openmetrics else prometheus_client.generate_latest
    return encode(_LocalRegistry(local_names, logger))
