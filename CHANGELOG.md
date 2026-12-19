# Changelog

## Unreleased

- Added Alloy-style time-based retries for 429, 5xx and connection errors, gzip and 30s timeout
  defaults, parallel destination senders, newest-batch queue refusal, and destination → signal →
  shared → default fallback. `MAX_RETRIES` was never released and is not accepted.
- Added optional per-destination disk queues with bounded CRC-32C segments, replay after restart,
  corruption accounting, secure permissions and an exclusive queue-root lock.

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
