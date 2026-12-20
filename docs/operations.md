# Operations runbook

| Symptom | Log line or metric | Likely cause | Fix |
| --- | --- | --- | --- |
| Crash loop on startup | `configuration: ...` or `COLLECTOR_*` error | Unknown setting, bad URL, or missing file | Correct the named setting and mounted file; do not put a token in logs. |
| Destination returns 401/403 | `telemetry delivery postponed` or export failure | Token, tenant, or central permission | Rotate the mounted authorization file and verify the destination tenant/RBAC. |
| No answer | `delivery postponed` with timeout | Destination or NetworkPolicy unavailable | Check DNS, egress, endpoint health and retry without changing the queue limits. |
| Queue full | `items_dropped_total{reason="queue_full"}` or queue gauge | Destination outage or too-small CPU limit | Restore the destination, then size memory for the bounded queues. |
| Disk queue corrupt | `items_dropped_total{reason="corrupt"}` | Damaged or truncated segment | Restore the destination and inspect the queue volume; the collector skips the damaged record and continues. |
| Disk queue lock | `COLLECTOR_EXPORT_QUEUE_DIRECTORY is already in use` | Two collectors share one queue root or a stale lock remains | Run one collector per queue root; remove a stale `.lock` only after confirming no collector uses the volume. |
| Token rejected | `http_401`/`http_403` | Revoked or wrong-cluster credential | Replace the Secret; files are reread for HTTP requests. |
| Traces 503 for a new pod | `unknown_sender` or receiver 503 | Pod is not in the last completed inventory | Wait one cycle, verify pod discovery RBAC, and check the trace namespace label. |
| Metrics unavailable | `metrics=unavailable` | metrics-server unavailable or forbidden | Check metrics-server and RBAC; readiness can still succeed. |
| Logs forbidden | `logs: forbidden` on `/readyz` | Missing `pods/log` permission | Apply the generated Role and RoleBinding in the monitored namespace (`scripts/namespaces.sh add`). The collector retries after one minute. |
| Logs falling behind | `logs: stream_limit` or `logs: reconnecting` | Targets waiting for slots or repeated stream failures | Inspect `log_targets_waiting`, `log_streams_open` and `log_stream_reconnects_total`. Check API connectivity and capacity before increasing `COLLECTOR_LOGS_MAX_STREAMS`. |
| Log source degraded | `component_healthy{component="logs"} 0` | Partial or total failure | `/-/healthy` returns 503. `/readyz` fails for logs only after two minutes with work and no stream opening or staying open. An empty inventory resets this timer. |
| Job logs missing or repeated | Check `log_positions_write_failures_total` and `log_positions_entries` | Pod deleted before discovery or positions lost | Retain Job pods through discovery and drain. Mount `COLLECTOR_LOGS_POSITIONS_DIRECTORY` persistently. Check exclusions and `COLLECTOR_LOGS_TAIL_FROM_END`. |
| Field missing in Loki | Inspect structured metadata | Field excluded, reserved or over budget | Check parser mappings and `COLLECTOR_LOGS_ATTRIBUTES`. Static values count toward the 16 attributes and 2 KiB limit. |
| Readiness never true | `/readyz` is 503 | No successful cycle or trace receiver not serving | Check API 443/6443 routing, RBAC, and trace ports. |
| API or probes blocked | NetworkPolicy denies 443 vs 6443 or health traffic | Cluster API/probe port mismatch | Permit the actual API server port (usually 6443) and health probe ingress. |

The optional rule file is `deploy/openshift/alerts.yaml`; apply it separately because the base
kustomization does not require the Prometheus Operator CRD. In plain Prometheus form the rules are:

```promql
sum by (cluster, signal, destination, endpoint) (rate(log_sentinel_collector_items_dropped_total[10m])) > 0
log_sentinel_collector_queue_items{destination="export"} > 100
time() - log_sentinel_collector_last_success_timestamp_seconds{destination="export"} > 600
rate(log_sentinel_collector_trace_spans_received_total{result="invalid"}[10m]) > 0 or sum by (cluster, signal, endpoint) (rate(log_sentinel_collector_export_requests_total{result="failure"}[10m])) > 0
up{job="log-sentinel-collector"} == 0
increase(kube_pod_container_status_restarts_total{container="collector"}[15m]) > 2
```

There is no self metric for metrics-server availability. Use the `metrics=unavailable` log line;
the rule file consequently has no false-positive `MetricsUnavailable` alert.

## Lifecycle and GitOps

Uninstall with `oc delete -k deploy/openshift`, then remove namespace Roles, RoleBindings and
collector-owned trace labels with `sh scripts/namespaces.sh remove log-sentinel-collector shop payments | sh`.
Delete the optional `servicemonitor.yaml` and `alerts.yaml` resources separately if applied with
`oc apply -f`. Roll back by restoring the previous image digest in `kustomization.yaml` and
applying it again.

For ArgoCD, commit the rendered namespace-script output to Git when GitOps owns namespace RBAC. Use
sync waves so namespace comes first, RBAC and namespace bindings second, and the Deployment third.
There is no required `ignoreDifferences` entry; if an admission controller mutates resources,
ignore only that known field and review it explicitly.

In an air-gapped cluster, mirror the image with `oc image mirror` or `skopeo copy`, pin the mirror
digest, and mount a private CA through `COLLECTOR_EXPORT_CA_FILE` (or the signal-specific setting
when only one destination needs it). Confirm the setting name in `internal/config` before rollout.

With several destinations, configure contiguous indexes from 0 for each signal. Every destination
has an independent queue, `SENDERS` consumers and retry loop. A blocked submission or a slow
synchronous disk write can delay admission to later destinations. Inspect `endpoint="0"` through `endpoint="3"` when deciding which
destination or NetworkPolicy rule needs attention. The indexed form cannot be combined with the
single `COLLECTOR_<SIGNAL>_EXPORT_URL` form.

Use the per-destination timeout, retry, compression, sender and queue settings when endpoints have
different latency or capacity. Retry 429, all 5xx responses and connection errors until the elapsed
limit; `Retry-After` is honored up to `RETRY_MAX_INTERVAL`. A full memory queue refuses the newest
batch and increments `items_dropped_total{reason="queue_full"}`. Shutdown waits up to the longest
`QUEUE_DRAIN_TIMEOUT` (15s by default), including active admissions. A timed-out disk operation
can keep the queue locked until cleanup finishes. `gzip` requests are marked with `Content-Encoding: gzip`; a
destination configured as `none` receives the original body. Mutual TLS and header files are
validated before workers start. Header values, authorization, tenant values and URLs are absent
from logs and metrics; troubleshoot by signal and endpoint index and by the named startup setting.

For a persistent queue, set `COLLECTOR_EXPORT_QUEUE_DIRECTORY` or a destination/signal override.
The root and signal directories are mode 0700, segment files are mode 0600, and the root has an
exclusive lock. Records use a length prefix and CRC-32C; acknowledged records are removed and
unacknowledged records replay after restart. The example overlay uses an `emptyDir` with a 1Gi
`sizeLimit` and keeps `readOnlyRootFilesystem: true`.

For several clusters in one Grafana, set a distinct `COLLECTOR_CLUSTER_NAME` per cluster. Use
separate tenants when isolation is required, or a shared tenant with dashboards and queries
filtered by the `cluster` label. The label is present on every `/metrics` sample and every OTLP
self-metric data point. In scrape configurations that also add a `cluster` label, keep the
collector's label or configure both labels with the same cluster name. Avoid duplicate series by
never reusing a cluster name for two collectors.

## Container log streams

- `log_targets_waiting` above zero for long: raise `COLLECTOR_LOGS_MAX_STREAMS` (and maybe
  `COLLECTOR_LOGS_REQUEST_QPS`); containers take turns and fall behind meanwhile.
- `log_streams_forbidden` above zero: grant `get` on `pods/log`; the streams retry each minute.
- `log_buffer_bytes` near `COLLECTOR_LOGS_BUFFER_MAX_SIZE` and a growing `log_source_lag_seconds`:
  delivery is slower than the logs; readers wait, and lines are lost only if the kubelet rotates
  a file away first.
- `log_positions_write_failures_total` rising: the positions directory is full or read-only.
- Before a rollout, keep `terminationGracePeriodSeconds` above `COLLECTOR_LOGS_DRAIN_TIMEOUT`.
