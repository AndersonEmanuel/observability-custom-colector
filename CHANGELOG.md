# Changelog

## Unreleased

### Container log startup

- A new readable container run in a log namespace requests urgent discovery publication. Urgent
  requests, including initial lists and permission revocations, publish immediately after an idle
  gap of 250 ms and share one snapshot during that gap. The periodic ticker keeps its schedule.
  The first follow stream reads while the bounded Kubernetes version check runs.
- Standalone log export waits up to 200 ms instead of 1 second to group records before queue
  admission. The central log batch timer and each destination's `BATCH_WAIT` are unchanged.

### Senior review: medium and low fixes

- Logs: the minimum level applies to the level the processor resolves (fields, numeric formats);
  sampling keeps its ordinal across calls; a cancelled recovery keeps the previous run; one bounded
  version lookup no longer serializes stream starts; the positions file limit is checked while
  decoding; a dotted JSON key cannot stand in for a nested path; tiny rates cannot overflow a wait;
  a destination answering 404 or 415 drops the batch once instead of retrying every line; identity
  and limits are prepared once per container; item limits count across all collections; the
  reconnect guarantee (lines older than the last timestamp are skipped, as in Alloy) is documented.
- Self metrics: fixed counters are atomic handles, sorting happens outside the lock, duplicate label
  names are rejected and labels keep one order.
- Export: reservations no longer miss a wake-up; a cancelled submission fails before encoding;
  shutdown keeps a final batch and `Close` respects the drain deadline; dialing has the destination
  timeout (at most 30 s); one metric series always goes through the same sender, like Alloy's
  `prometheus.remote_write`; central OTLP JSON keeps the numeric severity; protobuf encoding copies
  less (1,000 records: 56% less time, 39% fewer allocations). Fan-out atomicity and the disk writes
  of non-blocking offers are documented.
- Kubernetes: disabled state metrics take no point budget; excluding pods removes pod state
  families only; usage from a previous pod UID is rejected; container measurements are bounded;
  readiness uses the same freshness as the inventory; a 404 no longer disables a source for good;
  truncated watches relist when capacity returns; per-kind object limits hold with many
  namespaces; the central sender admits and evicts atomically; delivery age includes the pending
  wait.
- Traces and health: the receiver waits for its handlers on stop; admission has an 8 s budget; a
  retryable failure wins over a permanent one in split batches; gRPC deadlines cover reading and
  decoding; truncated strings release their storage and numeric attributes are validated;
  oversized or trailing compressed bodies are rejected; the health server caps connections at 32
  and waits for cleanup; a parser dependency cycle of any length fails at start; log rate-limit
  waits end as soon as shutdown starts.
- Settings: a queue item limit below the number of senders fails at start; export memory accepts
  up to 4 GiB.
### Senior review: high-severity fixes

- Logs: a nested JSON source path is masked when any of its parts names a credential; escapes and
  controls are removed before the private-key checks; a restarted container's new run is read
  from its start; a configured replacement cannot grow a record past the 16 KiB masking bound.
- Export: a cancelled admission releases the reservations of every destination; a record whose
  file cannot be removed stays charged and is retried; Loki's HTTP 260 (ingestion blocked) is a
  retried failure for logs; the admission time is taken after any wait; an interrupted manifest
  write no longer blocks the next start; Loki's envelope counts toward `BATCH_SIZE`;
  `QUEUE_DRAIN_TIMEOUT=0s` is kept.
- Central delivery: an HTTP 101 answer is closed unread and retried.
- Kubernetes: sampling no longer swallows a pending inventory publication; concurrent lists and
  watches share the cache byte budget; usage reads have one sampling interval as deadline; an
  object over 1 MiB or 32,768 elements is skipped before typed decoding; short empty watches no
  longer keep pods fresh; partial lists are not published; a bad timestamp skips one object;
  a list without `items` is an error.
- Traces: JSON is decoded incrementally with limits before allocation; sampling releases the
  discarded spans; credential-named attributes are dropped; key-value store statements are cut
  at any whitespace; shutdown of the batcher is bounded to 5 s; standalone traces require
  `QUEUE_BLOCK_ON_OVERFLOW=true`.
- The pipeline profile test drains the exporter and counts the self metrics.
### Logs: finished containers, attributes, health

- Logs of init and ephemeral containers are followed, and a finished container (a Job or CronJob
  pod) is read once to the end, remembered in the positions and kept 15 s after its pod is gone.
- Fields extracted by the processor become OTLP log attributes (structured metadata in Loki):
  `COLLECTOR_LOGS_ATTRIBUTES` and `COLLECTOR_LOGS_STATIC_ATTRIBUTES`, at most 16 attributes and
  2 KiB per record, masked, never overriding `service.name` or `k8s.*`. A valid extracted trace
  or span id fills the record's `trace_id`/`span_id`.
- `/readyz` and `component_healthy{component="logs"}` report a degraded log source (forbidden,
  reconnecting, stream limit).

### Traces, operations and supply chain

- A span with an invalid parent id is sent as a root span and counted in
  `trace_spans_repaired_total{reason="invalid_parent"}`, instead of being dropped.
- Self metrics carry the `cluster` label.
- Optional Service and ServiceMonitor for port 8081 (`deploy/openshift/servicemonitor.yaml`); the
  NetworkPolicy admits the OpenShift monitoring namespaces.
- `scripts/namespaces.sh` generates a read-only Role per namespace instead of binding `view`,
  marks the traces label it adds and removes only its own (`unlabels`).
- CI on every push: formatting, vet, modules, race detector, 85% coverage and `govulncheck`.
- The release workflow no longer reads the runner context in job-level env, which GitHub rejected.
### Logs: streaming source

- Container logs are streamed with one `follow=true` request per container, like Alloy's
  `loki.source.kubernetes`, instead of a read per cycle; `COLLECTOR_LOGS_MAX_SIZE` now bounds one batch
  (default `1MB`) sent at that size or after 1 second, grouped by container.
- Reconnects resume from the last timestamp and the count of lines at it: no repeated lines, no lost
  lines with equal timestamps or slightly out of order; randomized backoff from 10 ms to 1 minute,
  streams reopened hourly and, before Kubernetes 1.29, when silent after a rotation.
- A full queue or destination stops the readers instead of dropping lines; refused batches are split
  until only the refused records are dropped; positions are committed after delivery.
- Optional persistent positions (`COLLECTOR_LOGS_POSITIONS_DIRECTORY`), drain at shutdown, history
  read from the start by default (`COLLECTOR_LOGS_TAIL_FROM_END`), stack traces joined across
  timestamped lines with a bounded wait, private keys masked across lines, lines cut at 8 KiB while
  read, request rate limits, fair turns above `COLLECTOR_LOGS_MAX_STREAMS`, 403 retried each minute.
- New settings: `COLLECTOR_LOGS_MAX_STREAMS`, `BUFFER_MAX_SIZE`, `TAIL_FROM_END`, `STREAM_MAX_AGE`,
  `DRAIN_TIMEOUT`, `POSITIONS_DIRECTORY`, `POSITIONS_SYNC_INTERVAL`, `MULTILINE_MODE`, `MULTILINE_FIRSTLINE`,
  `MULTILINE_MAX_LINES`, `MULTILINE_MAX_WAIT`, `REQUEST_QPS`, `REQUEST_BURST` and `ROTATION_DETECTION`.

### Delivery

- Added Alloy-style time-based retries for 429, 5xx and connection errors, gzip and 30s timeout
  defaults, parallel destination senders and destination → signal → shared → default fallback.
  `MAX_RETRIES` was never released and is not accepted; `RETRY_MAX_RETRIES` counts attempts.
- Added `SubmitLogs` and `SubmitTraces`: blocking admission that returns only when every
  destination holds the batch (fsynced with a disk queue), waits while a queue is full, and returns
  the context error or `ErrClosed`; fan-out reserves every destination at once.
- Added `loki.write` batching per destination (`BATCH_SIZE=1MB`, `BATCH_WAIT=1s`, `MAX_STREAMS`),
  stream-affine senders that keep a stream in order, `EXTERNAL_LABELS_FILE` and `PROTOCOL=loki_push`.
- Changed the log defaults to Alloy's `loki.write`: 10s timeout, 500ms to 5m backoff,
  `RETRY_MAX_RETRIES=10` attempts, every 5xx and 429 (`RETRY_ON_HTTP_429`), one sender, 10MB queue.
  Traces follow Alloy's OTLP exporter: only 429, 502, 503 and 504 are retried, 10 senders.
- Added OTLP `partial_success` handling, `QUEUE_MAX_ITEMS`, `QUEUE_DRAIN_TIMEOUT`,
  `QUEUE_BLOCK_ON_OVERFLOW` (a full queue blocks `Submit*`; `false` drops and counts),
  `WAL_ENABLED`, `WAL_MAX_SEGMENT_AGE`, `ENABLE_HTTP2`, `NAME` and
  `COLLECTOR_EXPORT_MEMORY_MAX_SIZE` (optional envelope checked at startup; no envelope by default, as in Alloy).
- Added optional per-destination disk queues: one atomically written, CRC-32C checked file per
  batch, bound to the destination by `NAME` or URL and tenant, replayed after a restart, with
  corruption accounting, secure permissions and an exclusive queue-root lock. A backlog with other
  settings, or of a previous format, is refused.
- Added Alloy-like delivery metrics (`log_sentinel_collector_export_*`) through
  `Exporter.WriteMetrics`, served on `/metrics` after the self metrics, a graceful drain at
  shutdown, and indexed trace and metric destinations in standalone mode. A signal
  `ALLOW_EXTERNAL=true` now needs `COLLECTOR_EXPORT_ALLOW_EXTERNAL=true`.
- The exporter is built with the self-metrics registry, so records replayed from disk are counted,
  and is closed only after the trace receiver, discovery and log sources have stopped.

### Logs

- Added fixed log processing, the built-in counterpart of Alloy's `loki.process` stages: bounded
  JSON, logfmt and RE2 extraction, consistent OTLP severity with explicit numeric conventions,
  application timestamps with Alloy's `fudge` defaults, AND/OR drop rules, deterministic sampling,
  token-bucket rate limits with a hard bucket cap, body selection and per-workload profiles.
- Added configurable redaction (`REDACT_<n>_EXPRESSION`, literal replacement, Luhn masking) and more
  provider-token, webhook and decoded-field detectors in the mandatory masking, with redaction counts
  by fixed category, exposed as the `log_records_*`, `log_parse_failures_total`,
  `log_secrets_redacted_total` and `log_rate_limit_wait_seconds_total` self metrics.

### Traces

- The trace receiver answers success only after admission (central instance, or `SubmitTraces` on every
  export destination), and offers export destinations only what the central instance accepted.
  Standalone mode no longer falls back to an unconfirmed offer.
- Added gzip on OTLP/gRPC, zlib and deflate on HTTP, size limits after decompression, OTLP partial
  success, Alloy's 20 MiB / 4 MiB limits and configurable span, group, pending and connection limits.
- Fixed spans attributed to the wrong service past 64 resource groups.
- Added optional batching (`otelcol.processor.batch` defaults), a heap memory limiter
  (`otelcol.processor.memory_limiter`), receiver TLS and mTLS with reload, HTTP/2 keepalive and
  stream limits, and timeouts as settings.
- Added `trace_requests_refused_total{reason}`, `trace_batches_sent_total{trigger}` and
  `trace_batch_spans_total` self metrics.

### Kubernetes discovery and metrics

- Added watch-based Kubernetes discovery like Alloy's `discovery.kubernetes`: paginated lists of
  one resource version, watches with bookmarks resumed from the last version, relist after 410
  Gone or a malformed event, bounded backoff, 5s coalesced publication, poll fallback past
  `COLLECTOR_KUBERNETES_WATCH_MAX_STREAMS`, fair per-namespace object shares, byte, event and
  buffer caps, immediate invalidation on 401/403 and inventory freshness for trace attribution.
- Discovery, sampling and central delivery now run independently; logs and traces see new pods
  within the publication interval (`Inventory.Changed`).
- Added kube-state-metrics families for pods, containers, workloads, jobs, HPAs, PDBs, PVCs,
  services, endpoint slices and quotas, sent to the metrics export destinations as OTLP gauges and
  cumulative sums that need no metrics-server.
- Fixed `kube_statefulset_status_replicas_ready` (now `readyReplicas`), false zero usage for
  unmeasured containers, and CPU history shared by recreated pods.
- Added self-metric descriptors with HELP, runtime and process metrics, discovery metrics,
  independent self-metric export, `/-/ready`, `/-/healthy`, component health, a request limit and
  `COLLECTOR_HEALTH_BIND_ADDRESS`.
- Fixed self metrics sent twice: the metrics cycle no longer carries them; only the self-metrics
  worker sends them.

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
