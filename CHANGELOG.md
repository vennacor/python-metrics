# Changelog

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [semantic versioning](https://semver.org/). Metric names, types and labels count as public API.

## [0.1.0] - Unreleased

### Added

- Counters, gauges, histograms and info metrics that every process shares through Redis, including Sentinel and Cluster.
- Prometheus and OpenMetrics output, with shared and local scopes and trace exemplars.
- Write buffers, with an optional background thread for async apps.
- Gauges collected on a schedule, and gauges that expire per process.
- A series limit per metric, and counters for dropped writes and Redis errors.
- Metrics for Celery tasks, beat and queue backlogs.
- Metrics for requests made with `requests` and `httpx`.
- Process metrics and heartbeats.
- `prune`, `forget` and `wipe` to delete stored metrics.
- `fake()` to test recorded metrics without Redis.
- The Redis layout shared with laravel-metrics, php-metrics and django-metrics.
