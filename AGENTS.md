# Working on python-metrics

This library follows [metrics-spec](https://github.com/vennacor/metrics-spec),
the standard shared by Vennacor's metrics libraries. It writes a Redis layout that PHP and Python apps share.

- Before changing metric behavior or stored data, read its
  [AGENTS.md](https://github.com/vennacor/metrics-spec/blob/main/AGENTS.md) and
  [redis-layout.md](https://github.com/vennacor/metrics-spec/blob/main/redis-layout.md).
- Change the standard there first, then this library.
- The files listed in `tests/contract/source.json` are copies from there. Do not edit them here.
