# Changelog

## Unreleased

- Added per-destination timeout, retries, gzip, bounded queue size, safe headers and mutual TLS,
  with destination → signal → shared → default fallback.

## 0.1.0 — Unreleased

- Added fan-out to up to four independent Loki, Tempo or Mimir destinations per signal, with
  per-destination credentials, CA bundles, bounded queues and endpoint-labelled self metrics.

- Fixed the OTLP metrics that Mimir rejected: workload metrics now have the ScopeMetrics level, and
  self metrics have timestamps. Found by the new end-to-end test with real Loki, Tempo and Mimir.
- Added an end-to-end test on kind (`test/e2e`) and its results (`docs/validation.md`).
- Fixed self-metric gauge types, queue metrics, Prometheus label escaping and namespace onboarding output.
- Added capacity measurements, OpenShift alert rules and operations runbooks.
- Added self-metrics, workload metrics, authenticated OTLP traces, OTLP/gRPC, trace sampling,
  and log filters.
- Added OpenShift example manifests and namespace onboarding output.
- Added reproducible multi-architecture release packaging.
