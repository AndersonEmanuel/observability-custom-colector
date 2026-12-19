# log-sentinel-collector (Go) — agent instructions

The per-cluster Kubernetes telemetry collector, in Go. It replaces the Python collector setting by
setting. The architectural reason is in ADR-0016 in the Log Sentinel repository.
Read the repository's `AGENTS.md` first, then `docs/README.md` here.

## Packages

```text
cmd/log-sentinel-collector   process wiring: settings, signals, exit code
internal/collector           sampling cycle, state metrics, central sender
internal/kube                read-only Kubernetes HTTP client, owner chains, quantities, pod logs
internal/inventory           the pods discovery published, by address; shared by logs and traces
internal/metricpoint         the metric point that state and usage metrics take before export
internal/logship             container logs: positions, stack traces, levels, OTLP
internal/logprocess          fixed log processing: extraction, levels, drop rules, limits, masking
internal/traces              OTLP trace receiver: sender identity, cleaning, forwarding
internal/otlp                the OTLP JSON that leaves the collector
internal/delivery            REST and Kafka transports, the bounded buffer
internal/telemetry           the TelemetryBatch v1 envelope, masking, packing
internal/export              optional OTLP/HTTP protobuf destinations
internal/netguard            the addresses that an optional destination may have
internal/selfmetrics         the registered self metrics and their fixed label words
internal/health              liveness, readiness, component health and /metrics
internal/config              COLLECTOR_* variables and secret files
```

## Boundaries

- Runtime dependencies are the standard library, `franz-go` (Kafka) and `golang.org/x/text`
  (Unicode normalization). Adding one needs a reason in the change that adds it. `client-go` stays
  out: it alone would use most of the memory budget.
- `kube` has no method that writes, and none for Secrets or ConfigMaps. Pod logs are read only in
  `COLLECTOR_LOGS_NAMESPACES`; see ADR-0017 in the Log Sentinel repository.
- Logs and traces exist only here, not in the Python collector.
- `export` imports only config, inventory, metricpoint, netguard, otlp, selfmetrics and telemetry;
  it is best effort and never owns central delivery. `metricpoint` and `selfmetrics` are leaf
  packages that import no other package of the module.
- The envelope is owned by `python/log-sentinel-core` (`domain/monitoring.py`). Change it there
  first, then run `go test ./internal/collector -update` and the Python test that reads
  `internal/collector/testdata/batch.json`.
- Settings are named `COLLECTOR_<GROUP>_<PROPERTY>`; see ADR-0020 in the Log Sentinel repository.
  The Python collector keeps the old names.

## Security

Names, phases, reasons and event text from Kubernetes are untrusted.

- One bad object is skipped and counted. It never fails the cycle.
- Errors and logs carry counts, fixed words and HTTP statuses: never URLs, response text, tokens or
  names read from the cluster. The only names logged are the namespaces written in the settings.
- The identity of a span comes from the sender's address, never from the request.
- What a span may keep is decided in `internal/traces/spans.go` and again in
  `python/log-sentinel-core` (`domain/tracing.py`). Change both.
- HTTP clients never follow redirects: a redirect could carry a token to another host.
- Every read, queue, page count and wait has a bound.
- Malicious-input tests are named `TestSecurity...`.

## Gates

The gates are `gofmt -l .`, `go mod verify`, `go mod tidy -diff`, `go vet ./...`, and
`go test ./...` with at least 85% total coverage. `bash scripts/ci/go.sh` in the Log Sentinel
repository runs the same gates.
