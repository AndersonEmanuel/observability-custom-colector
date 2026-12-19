# Capacity

The benchmark is `BenchmarkCycleCapacity` in `internal/collector/capacity_test.go`. Run it from
this module with:

```bash
go test ./internal/collector -run '^$' -bench . -benchmem -count 3
```

The benchmark uses a local fake Kubernetes reader with 100, 1,000 and 3,000 pods, two containers
per pod, metrics enabled, and the same cycle builder and delivery buffer used by the collector.
It does not measure a real API server or container-log streaming; log volume must therefore be
added to the sizing estimate below. Heap metrics are `heap_inuse_bytes/op` and `heap_sys_bytes/op`.

Measured on 2026-12-16 on Windows 11, Windows/amd64, Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz,
using the Go 1.27.5 toolchain (`go version`):

| Pods | ns/op | B/op | allocs/op | peak heap in use | peak heap system |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 582,648 | 193,168 | 230 | 2,334,720 | 8,192,000 |
| 1,000 | 6,624,526 | 2,514,139 | 2,057 | 2,924,544 | 8,192,000 |
| 3,000 | 19,978,473 | 8,793,989 | 6,083 | 8,617,984 | 16,580,608 |

The values above are measured values, not estimates. The benchmark's custom heap metrics are
the median of three runs for each size; they are sampled after each cycle and are not a process-wide
maximum.

## Series model

For each container, metrics export creates these series when their source fields exist:

- `container_memory_working_set_bytes{cluster,namespace,pod,container,node,service_name,workload,workload_type,image}`;
- `container_cpu_usage_seconds_total` with the same labels;
- `kube_pod_container_status_restarts_total{cluster,namespace,pod,container,service_name,workload,workload_type}`;
- optional `kube_pod_container_resource_limits` and `kube_pod_container_resource_requests`, each with
  `resource` and `unit` in addition to the common labels;
- optional `kube_pod_container_status_last_terminated_reason` with `reason`;
- five `kube_pod_status_phase{...,phase}` series per pod (`Pending`, `Running`, `Succeeded`,
  `Failed`, `Unknown`), when a phase is known.

Workload metrics add `kube_deployment_spec_replicas`, `kube_deployment_status_replicas_available`,
`kube_statefulset_replicas`, or `kube_statefulset_status_replicas_ready`, with
`namespace`, `cluster`, `service_name`, and the workload-kind label. Self metrics are additional
bounded series; their names and labels are listed in `docs/README.md`.

## API and log cost

For `N` readable namespaces, one metrics-enabled cycle makes `N` paginated list walks for pods,
ReplicaSets, Jobs, metrics-server pods, deployments, statefulsets and events: `7N` logical list
requests before pagination. Metrics-disabled cycles omit the metrics-server walk, giving `6N`.
Each list walk can make up to `ceil(items/pageSize)` requests, with a page size of 250. Logs keep one open `pods/log` follow request per selected container, at most
`COLLECTOR_LOGS_MAX_STREAMS` (500), reopened at least hourly; new requests start at
`COLLECTOR_LOGS_REQUEST_QPS` (5 per second), so 500 streams take about 100 seconds to open.
Kubernetes API latency and log bytes are estimates until a real cluster run is recorded.

## Log source memory

The bounds of the log source, as upper limits: the queue holds at most
`COLLECTOR_LOGS_BUFFER_MAX_SIZE` (8 MiB) of text in 4,096 items; the batch being sent at most
`COLLECTOR_LOGS_MAX_SIZE` (1 MiB) of JSON, twice while it is encoded; each stream a 16 KiB read
buffer, an 8 KiB line, an 8 KiB record and two goroutines. At 500 streams that is about 20 MiB
for the streams, plus HTTP/2 buffers, about 30 MiB in all. Positions take about 150 bytes each,
at most 20,000.

## Starting sizes

These are conservative recommendations, not measurements. They assume two containers per pod,
metrics on, no cluster resources, and modest log traffic. Increase CPU before memory when logs are
enabled; the export queues and central buffer can retain data during an outage.

| Pods | Memory request | Memory limit | Recommendation |
| ---: | ---: | ---: | --- |
| 100 | 64 MiB | 128 MiB | Default example is sufficient. |
| 1,000 | 128 MiB | 256 MiB | Allow for two-container metric labels and API pages. |
| 3,000 | 256 MiB | 512 MiB | Prefer a 1 CPU limit and watch queue gauges. |

The collector's central buffer is bounded at 16 MiB compressed. Every export destination has its
own `QUEUE_MAX_SIZE` queue (default 4 MiB, maximum 1 GiB) and `SENDERS` consumers (default 4,
maximum 16). A disk queue configured with `QUEUE_DIRECTORY` uses the same bound on disk; its
in-memory index is capped at 65,536 records (under about 6 MiB including the exporter’s compact
item mirror),
independently of `QUEUE_MAX_SIZE`. When that index is full, the disk queue reports queue-full
while preserving the existing on-disk records. The
worst configured case is
3 signals x 4 destinations x 1 GiB = 12 GiB on disk, in addition to the central buffer, encoded batch
and active request bodies. At defaults the worst case is 48 MiB, and one destination per signal
uses at most 12 MiB. Gzip queues are bounded by compressed bytes. Set alerts on
`log_sentinel_collector_queue_items` by signal and endpoint, and size the pod for the configured
sum before raising queue limits. For OpenShift, apply `deploy/openshift/disk-queue-patch.yaml` to
mount a restricted-v2-compatible `emptyDir`; use a PVC when queued data must survive pod eviction.
No numerical comparison with Grafana Alloy is known from this work; only the qualitative fact that
this collector has explicit bounded queues and a Go process is established here.
