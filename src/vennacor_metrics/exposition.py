from .definition import number


def render(family, openmetrics=False):
    name, names = family["name"], family["labelNames"]
    counter = openmetrics and family["type"] == "counter"
    if counter:
        name = name.removesuffix("_total")
    out = [f"# HELP {name} {family['help']}\n# TYPE {name} {family['type']}\n"]
    compat = family.get("compat")
    created = family.get("created", {})
    for series in family["series"]:
        if openmetrics and tuple(series[0]) in created:
            out.append(_sample(name + "_created", names, series[0], created[tuple(series[0])]))
        if family["type"] != "histogram":
            out.append(_sample(name + "_total" if counter else name, names, series[0], series[1]))
            continue
        for le, count in zip(family["buckets"], series[1]):
            bound = _compat_bound(le) if compat else le if le == "+Inf" else number(le)
            sample = _sample(f"{name}_bucket", [*names, "le"], [*series[0], bound], count)
            if openmetrics and (example := family.get("exemplars", {}).get((tuple(series[0]), le))):
                labels = example["labels"]
                sample = sample.rstrip("\n") + f' # {{{_labels(labels, labels.values())}}} {example["value"]} {example["ts"]}\n'
            out.append(sample)
        if openmetrics and (float(family["buckets"][0]) < 0 or float(series[2] or 0) < 0):
            continue
        out.append(_sample(f"{name}_count", names, series[0], series[1][-1]))
        if compat and float(family["buckets"][0]) < 0:
            continue
        out.append(_sample(f"{name}_sum", names, series[0], series[2] or 0))
    if created and not openmetrics:
        base = family["name"].removesuffix("_total") if family["type"] == "counter" else name
        out.append(f"# HELP {base}_created {family['help']}\n# TYPE {base}_created gauge\n")
        for values, timestamp in sorted(created.items()):
            out.append(_sample(base + "_created", names, values, timestamp))
    return "".join(out)


def _compat_bound(value):
    if value == "+Inf":
        return value
    digits = str(float(value))
    dot = digits.find(".")
    if value > 0 and dot > 6:
        mantissa = (digits[0] + "." + digits[1:dot] + digits[dot + 1:]).rstrip("0.")
        return f"{mantissa}e+{dot - 1:02d}"
    return digits


def _sample(name, names, values, value):
    if not names:
        return f"{name} {value}\n"
    return f"{name}{{{_labels(names, values)}}} {value}\n"


def _labels(names, values):
    return ",".join(f'{label}="{_escape(v)}"' for label, v in zip(names, values))


def _escape(value):
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')
