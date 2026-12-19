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

The outage harness now asserts sequence continuity after recovery. With the default memory queue,
the assertion is valid only while the queue bound is not reached; the disk-queue variant also
restarts the collector container while Loki is unavailable and checks the replayed sequence range.

## Benchmark against Grafana Alloy

Run `bash test/e2e/benchmark/run.sh` from the collector module after the base kind e2e cluster is
running. The harness loads the locally available `grafana/alloy:v1.23.0`, deploys Alloy beside the
collector, and gives both readers the same `apps` namespace and the same sequence-numbered log
generator. Alloy uses `discovery.kubernetes`, `loki.source.kubernetes`, `loki.write`,
`otelcol.receiver.otlp`, and `otelcol.exporter.otlphttp` with Alloy defaults except for local
addresses. The `delivery_tool` label and the selectors documented below keep the result sets separate.

For each configured rate (default 200, 1,000 and 5,000 lines/s), the script samples CPU and memory
every 10 seconds, calculates delivered lines/s with a Loki metric query, finds the lowest and
highest sequence per generator pod with separate one-line log queries, runs one 90-second Loki
outage shared by both tools, and writes `test/e2e/benchmark/results/benchmark.csv` and
`benchmark.md`. Loki limits a log query to 5,000 entries, so delivery is never counted by listing
query results. The collector selector is
`{service_name="benchmark-generator",delivery_tool="",pod="..."}`; Alloy is
`{delivery_tool="alloy",pod="..."}`. Alloy keeps only `delivery_tool` and `pod` labels, while
the collector also performs metrics and traces work that Alloy does not perform in this setup.
The benchmark does not report `apiserver_request_total`: that metric has no client label, so it
cannot attribute requests to either tool. Metrics-server is used for pod resource samples; it is
not an Alloy built-in and is therefore an external measurement dependency, not an Alloy feature
comparison.

The numbers below are intentionally a placeholder. Fill them from the generated CSV after running
on the target kind host. They are not a production capacity claim: kind, local storage, image
cache state, Kubernetes version, CPU contention, Loki retention and the selected generator rates
all affect the result. The outage comparison measures this topology's queues and recovery, not
durability after node loss or a Loki data-store failure.

| Tool | Rate (lines/s) | CPU (mCPU) | Memory (MiB) | Delivered/s | Lost sequences | 90 s outage loss | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Log Sentinel collector | 200 | TBD | TBD | TBD | TBD | TBD | Fill from benchmark.csv |
| Grafana Alloy | 200 | TBD | TBD | TBD | TBD | TBD | Fill from benchmark.csv |
| Log Sentinel collector | 1,000 | TBD | TBD | TBD | TBD | TBD | Fill from benchmark.csv |
| Grafana Alloy | 1,000 | TBD | TBD | TBD | TBD | TBD | Fill from benchmark.csv |
| Log Sentinel collector | 5,000 | TBD | TBD | TBD | TBD | TBD | Fill from benchmark.csv |
| Grafana Alloy | 5,000 | TBD | TBD | TBD | TBD | TBD | Fill from benchmark.csv |
