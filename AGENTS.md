# Working on python-metrics

This library follows [metrics-spec](https://github.com/vennacor/metrics-spec),
the standard shared by Vennacor's metrics libraries. It writes a Redis layout that PHP and Python apps share.

- Before changing metric behavior or stored data, read its
  [AGENTS.md](https://github.com/vennacor/metrics-spec/blob/main/AGENTS.md) and
  [redis-layout.md](https://github.com/vennacor/metrics-spec/blob/main/redis-layout.md).
- Change the standard there first, then this library.
- The files listed in `tests/contract/source.json` are copies from there. Do not edit them here.
- django-metrics builds on parts that are not public API. Within a minor
  version, do not rename them, remove them or change what they take or return:
  - `Metrics`: `_setup`, `_register`, `_record`, `_fail`, `_report`, `_fake`, `_stored_name`, `buffered(write=...)` and its row tuples.
  - `http_clients._quietly`, and every name in the `celery`, `process`, `definition`, `metrics`, `options` and `exemplars` modules without a leading underscore.
  - Errors about an interval start with the option name, such as `process_interval`.
- Give a new option a default in `Options`. An app that depends on an older django-metrics has no setting for it.
