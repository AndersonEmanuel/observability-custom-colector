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
generator. Alloy uses `discovery.kubernetes`, `loki.source.kubernetes`, and `loki.write` with
Alloy defaults except for the local Loki address. The `delivery_tool` label and the selectors
documented below keep the result sets separate.

For each configured rate (default 200 and 1,000 lines/s), the script samples CPU and memory
every 10 seconds, calculates delivered lines/s with a Loki metric query, finds the lowest and
highest sequence per generator pod with separate one-line log queries, runs one 90-second Loki
outage shared by both tools, and writes `test/e2e/benchmark/results/benchmark.csv` and
`benchmark.md`. Loki limits a log query to 5,000 entries, so delivery is never counted by listing
query results. The collector selector is
`{service_name="benchmark-generator",k8s_pod_name="..."}`; Alloy is
`{delivery_tool="alloy",instance="apps/<pod>:generator"}`. OTLP logs use `k8s_pod_name` as the
collector's Loki index label; `loki.source.kubernetes` labels each stream with `instance`
(`namespace/pod:container`) and `job`, and the harness adds `delivery_tool`. Both writers and every
query use the `alloy-benchmark` tenant header. The base Loki test has `auth_enabled: false`, so
the header is currently ignored, but keeping it equal prevents a tenant mismatch when auth is
enabled. The collector also performs metrics and traces work that Alloy does not perform in this
setup unless logs-only mode is enabled.
The benchmark does not report `apiserver_request_total`: that metric has no client label, so it
cannot attribute requests to either tool. Metrics-server is used for pod resource samples; it is
not an Alloy built-in and is therefore an external measurement dependency, not an Alloy feature
comparison.

`BENCHMARK_LOGS_ONLY=1` is the default. In this mode the harness disables the collector's metrics
and traces with `COLLECTOR_METRICS_ENABLED=false` and `COLLECTOR_TRACES_ENABLED=false`, removes
their export URLs, and runs Alloy with no OTEL receiver or Tempo exporter. The benchmark manifests
do not deploy Tempo, Mimir, or trace generators, and the harness scales the base e2e Tempo, Mimir
and trace applications to zero. Set `BENCHMARK_LOGS_ONLY=0` only to diagnose
collector signal overhead; that mode is not a logs-only comparison because Alloy remains configured
for logs only. Every benchmark pod has bounded CPU and memory resources; the
resource sampler retries for up to 120 seconds after a pod starts while metrics-server produces
its first sample. A missing resource sample or Loki measurement is reported and makes the harness
exit non-zero after writing the CSV and Markdown artifacts.

Measured on 2026-12-19 on kind (Kubernetes 1.31, Docker Desktop on Windows, logs only, one generator pod, 120 s per rate). CPU and memory are the mean of the metrics-server samples. They are not a production capacity claim: kind, local storage, image
cache state, Kubernetes version, CPU contention, Loki retention and the selected generator rates
all affect the result. The outage comparison measures this topology's queues and recovery, not
durability after node loss or a Loki data-store failure.

The "lost sequences" and outage columns show the same number for both tools at every rate, about one second of lines: the harness counts the sequence span one second wider than the delivery window. The comparison between the tools is equal there; the end-to-end test, which checks every sequence number, found no missing line for the collector in its 90 s outages.

| Tool | Rate (lines/s) | CPU (mCPU) | Memory (MiB) | Delivered/s | Lost sequences | 90 s outage loss | Notes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Log Sentinel collector | 200 | 161 | 8.7 | 200.0 | 200 (harness) | same for both | 8x less memory, 2x more CPU |
| Grafana Alloy | 200 | 80 | 53.3 | 200.0 | 200 (harness) | same for both | |
| Log Sentinel collector | 1,000 | 304 | 8.5 | 999.3 | 998 (harness) | same for both | 8x less memory, 2.5x more CPU |
| Grafana Alloy | 1,000 | 122 | 66.6 | 999.3 | 998 (harness) | same for both | |

### After skipping masking patterns that cannot match (2026-12-19)

Same setup, rates 1,000, 3,000 and 6,000 lines/s, 30 s outage. CPU and memory are the mean of the
metrics-server samples. Neither tool fell behind up to 6,000 lines/s, so this run did not find
either ceiling: the generator, one Python process, was the limit.

| Tool | Rate (lines/s) | CPU (mCPU) | Memory (MiB) | Delivered/s |
| --- | ---: | ---: | ---: | ---: |
| Log Sentinel collector | 1,000 | 177 | 9.0 | 1,000.0 |
| Grafana Alloy | 1,000 | 149 | 63.8 | 1,000.0 |
| Log Sentinel collector | 3,000 | 249 | 10.6 | 2,988.8 |
| Grafana Alloy | 3,000 | 199 | 75.7 | 2,988.8 |
| Log Sentinel collector | 6,000 | 375 | 10.9 | 6,000.0 |
| Grafana Alloy | 6,000 | 242 | 76.5 | 6,000.0 |

The collector uses about 7 times less memory and, at these rates, 1.2 to 1.5 times the CPU of
Alloy. At 1,000 lines/s its CPU fell from 304 to 177 mCPU with the masking change.

### After the CPU work on the log path (2026-12-20)

Same setup. Masking, level detection and cleaning skip what cannot match, the processor masks each
line once, and a new pod is followed as soon as discovery publishes it. The local pipeline profile
(`PROFILE_LOG_LINES=200000 go test ./internal/logship -run TestProfilePipeline -v`) went from 47.5
to about 13 µs of CPU per line.

| Tool | Rate (lines/s) | CPU (mCPU) | Memory (MiB) | Delivered/s |
| --- | ---: | ---: | ---: | ---: |
| Log Sentinel collector | 1,000 | 106 | 11.0 | 1,000.0 |
| Grafana Alloy | 1,000 | 142 | 58.2 | 1,000.0 |
| Log Sentinel collector | 3,000 | 184 | 11.4 | 2,998.0 |
| Grafana Alloy | 3,000 | 203 | 71.3 | 2,998.0 |
| Log Sentinel collector | 6,000 | 238 | 12.1 | 6,000.0 |
| Grafana Alloy | 6,000 | 249 | 75.8 | 6,000.0 |

**Time to deliver a burst.** The generator writes a fixed number of lines as fast as it can; the
time runs from the start of its container until the last line is in Loki, so it includes discovery
of the new pod, reading, processing, batching and Loki's ingestion (limits raised for the test).

| Lines | Collector (s) | Alloy (s) |
| ---: | ---: | ---: |
| 10,000 | 8.1 | 8.4 |
| 25,000 | 8.2 | 9.7 |
| 50,000 | 8.5 | 10.1 |
| 75,000 | 6.4 | 7.9 |

Bursts stay below 10 MiB of container log: the kubelet rotates the file at that size by default,
and a burst of 100,000 lines was rotated away before either tool, both reading through the
Kubernetes API, opened the stream. Neither delivered any of it. Only a reader of the node's files,
which needs a host mount and so an SCC on OpenShift, avoids that loss.
