import enum
import math
import re
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal

NAME = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
LABEL = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
DEFAULT_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)


class MetricsError(Exception):
    pass


def number(value):
    text = repr(float(value) + 0.0)
    mantissa, _, exponent = text.partition("e")
    if not exponent:
        return text.removesuffix(".0")
    if exponent == "+16":
        return format(Decimal(text), "f")
    return f"{mantissa if '.' in mantissa else mantissa + '.0'}e{int(exponent):+d}"


def cast(value):
    if isinstance(value, enum.Enum):
        value = value.value
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return ""
    if isinstance(value, (list, tuple, dict, set, bytes)):
        raise MetricsError(f"Label values must be scalar, got {type(value).__name__}.")
    if isinstance(value, float):
        value = number(value)
    return str(value).encode("utf-8", "replace").decode()[:200]


@dataclass(frozen=True)
class Definition:
    type: str
    name: str
    short_name: str
    help: str
    label_names: tuple
    own_labels: int
    default_values: tuple
    buckets: tuple | None
    expires: float | None = None
    compat: bool = False

    @classmethod
    def make(cls, type, namespace, name, help, labels, default_labels, buckets=None, expires=None, **kwargs):
        full = f"{namespace}_{name}" if namespace else name
        if not NAME.fullmatch(name) or not NAME.fullmatch(full):
            raise MetricsError(f"Invalid metric name [{full}].")
        for label in [*labels, *default_labels]:
            if not LABEL.fullmatch(label) or label.startswith("__"):
                raise MetricsError(f"Invalid label name [{label}].")
        if len(set(labels)) != len(labels):
            raise MetricsError(f"Metric [{full}] repeats a label.")
        if collisions := set(labels) & set(default_labels):
            raise MetricsError(f"Label [{sorted(collisions)[0]}] collides with a default label.")
        if type == "histogram":
            if "le" in labels or "le" in default_labels:
                raise MetricsError(f"Histogram [{full}] cannot use the label [le].")
            try:
                buckets = tuple(float(b) for b in buckets or DEFAULT_BUCKETS)
                if not all(map(math.isfinite, buckets)):
                    raise ValueError
            except (TypeError, ValueError, OverflowError) as e:
                raise MetricsError(f"Histogram [{full}] buckets must be finite numbers.") from e
            if list(buckets) != sorted(set(buckets)):
                raise MetricsError(f"Histogram [{full}] buckets must be non-empty and strictly ascending.")
        if expires is not None:
            if not isinstance(expires, timedelta) or expires <= timedelta(0):
                raise MetricsError("Gauge expiry must be a positive timedelta.")
            expires = expires.total_seconds()
        return cls(
            type,
            full,
            name,
            help.encode("utf-8", "replace").decode().replace("\\", "\\\\").replace("\n", "\\n"),
            (*labels, *default_labels),
            len(labels),
            tuple(cast(v) for v in default_labels.values()),
            buckets if type == "histogram" else None,
            expires,
            **kwargs,
        )

    @property
    def schema(self):
        return self.type, self.name, self.label_names, self.buckets, self.compat

    def label_values(self, labels):
        own = self.label_names[: self.own_labels]
        if missing := [n for n in own if n not in labels]:
            raise MetricsError(f"Missing label [{missing[0]}] for metric [{self.name}].")
        if unknown := [n for n in labels if n not in own]:
            raise MetricsError(f"Unknown label [{unknown[0]}] for metric [{self.name}].")
        return (*(cast(labels[n]) for n in own), *self.default_values)

    def meta(self):
        meta = {"name": self.name, "help": self.help, "type": self.type, "labelNames": list(self.label_names)}
        if self.buckets is not None:
            meta["buckets"] = list(self.buckets)
        if self.compat:
            meta["compat"] = True
        if self.expires is not None:
            meta["expires"] = self.expires
        return meta
