# Validation

## End-to-end test

The kind test in [test/e2e](../test/e2e/) builds the collector and tiny Python, Go, and Node applications, then sends logs and traces through the collector to real Loki, Tempo, and Mimir instances. It also installs metrics-server, restricts the `apps` and `log-sentinel-collector` namespaces with Pod Security labels, checks the collector health and self-metrics endpoints, and verifies the fallback service name for an application without `OTEL_SERVICE_NAME`.

It proves local Kubernetes wiring, the real SDK protocol paths (HTTP and gRPC), log masking, basic metric delivery, readiness after a restart, and measured delivery counters during a Loki outage. It does not prove OpenShift behavior, SCC admission, production capacity, durable buffering, authentication, or NetworkPolicy enforcement: kind's default kindnet CNI does not enforce NetworkPolicy, although the policies are applied by the test.

Run with Docker, kind, kubectl and curl, from the root of this repository:

```bash
bash test/e2e/run.sh
```

Set `KEEP=1` to retain the cluster after the run. Set `REUSE=1` only when the named cluster already exists and is intended for this test.

## Results

Run on 2026-12-16 on Windows 11 with Docker Desktop 29.10.2, kind v0.24.0 (`kindest/node:v1.31.0`),
Loki 3.7.11, Tempo 2.10.11, Mimir 3.2.7 and metrics-server v0.7.2. Every check passed:

| Check | Result |
| --- | --- |
| Loki logs of the Python, Go and Node applications; `secret123` masked | PASS |
| Tempo traces over OTLP/HTTP (Python, Node) and OTLP/gRPC (Go), two spans each | PASS |
| `service.name` fallback to the Deployment name, in Tempo and in Mimir | PASS |
| Mimir: memory, CPU, limits, requests, pod phase, replicas, `log_sentinel_collector_*` | PASS |
| `/readyz` and `/metrics` | PASS |
| Loki down for 90 s | 252 log items dropped (`items_dropped_total`); lines reached Loki again 10 s after it was back |
| Collector pod deleted | ready again after 5 s; 75 of 75 sequence numbers in the window reached Loki, none missing |
| Unknown `COLLECTOR_` variable | the pod failed and the log named the variable, without its value |

The first runs found two collector defects that the unit tests had not caught, both fixed before this
result: the workload metrics lacked the OTLP `ScopeMetrics` level, so Mimir rejected every metrics
request with HTTP 400, and the self metrics had no timestamp, so Mimir rejected them as samples from
1970. `internal/export/structure_test.go` now checks the OTLP structure and the timestamps of every
encoder.

What a destination outage means: the export queue retries a request three times and then drops it.
Every log line written while Loki was down was lost; the loss is visible in
`log_sentinel_collector_items_dropped_total{signal="logs"}`.