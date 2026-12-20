# log-sentinel-collector (Go)

Capacity evidence is in [capacity.md](capacity.md), the operations runbook is in
[operations.md](operations.md), and optional OpenShift Prometheus rules are in
[deploy/openshift/alerts.yaml](../deploy/openshift/alerts.yaml).

The collector runs once per monitored Kubernetes cluster. It reads pods, their owners, metrics and
events through the Kubernetes HTTP API and sends them to Log Sentinel as `TelemetryBatch` v1, by
REST or Kafka. Optionally it also sends the container logs of chosen namespaces and receives the
traces of the applications in them. It never writes to the cluster and never reads Secrets or
ConfigMaps.

It replaces the Python collector. The Go collector has grouped settings; the Python collector
keeps its old names. The reasons are in ADR-0016 in the Log Sentinel repository. Logs and traces
are new here; see ADR-0017 in the Log Sentinel repository.

## Without a central instance

The collector can send cleaned telemetry directly to Grafana-compatible OTLP endpoints.
This is a complete minimal example; add the Kubernetes token and CA files in the usual way:

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_KUBERNETES_URL=https://kubernetes.default.svc
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_URL=http://loki.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_TRACES_EXPORT_URL=http://tempo.monitoring.svc:4318/v1/traces
COLLECTOR_METRICS_ENABLED=true
COLLECTOR_METRICS_EXPORT_URL=http://mimir.monitoring.svc:8080/otlp/v1/metrics
COLLECTOR_TRACES_PORT=4318
```

Authentication is optional. Plain HTTP is allowed only for private addresses. Loki must be 3 or
newer, and the OTLP receiver must be enabled in Tempo. Mimir with multitenancy needs
`COLLECTOR_EXPORT_TENANT`; otherwise the log says `status 401`. Without authentication, any pod
that can reach these addresses can write, so limit access with a NetworkPolicy.

With indexed destinations, add every Loki, Tempo and Mimir service to the collector egress
NetworkPolicy. The collector applies the same private-address and
`COLLECTOR_EXPORT_ALLOW_EXTERNAL` checks to each indexed URL; allowing one destination does not
allow the others.

Grafana receives four standard metrics, container logs and traces. The metric labels are `cluster`,
`namespace`, `pod`, `container`, `node`, `service.name`, `workload`, `workload_type`, and, when
known, `image`. Dots become underscores in Prometheus label names. The Kubernetes `k8s.*` names
remain resource attributes.
It does not receive events, pod states or cluster resources. Grafana itself stores nothing here,
so these URLs name Loki, Tempo and Mimir, or an OTLP gateway such as Grafana Alloy or Grafana
Cloud. Loki uses `/otlp/v1/logs`; Tempo uses `/v1/traces` on port 4318.

To add the central instance later, set either the REST settings or the Kafka settings, then add
the central OTLP settings when logs or traces should also be sent there. The export URLs may stay.

## Service name

The collector uses one workload identity across the three signals. An application may declare a
name with `OTEL_SERVICE_NAME`; otherwise the workload name is used.
SDK defaults such as `unknown_service` and `unknown_service:node` are replaced by the workload.

| Signal | service.name | Grafana label |
| --- | --- | --- |
| Logs | workload | Loki: `service_name` |
| Traces | declared name, or workload for missing or SDK default names | Tempo: `resource.service.name` |
| Metrics | workload | Mimir: `service_name`; also `job=shop/my-app-dpl-2` |

For workload `my-app-dpl-2`, example queries are:

- LogQL: `{service_name="my-app-dpl-2"} | log_sentinel_workload="my-app-dpl-2"`
- TraceQL: `{ resource.service.name = "my-app-dpl-2" }`
- TraceQL by workload: `{ resource.log_sentinel.workload = "my-app-dpl-2" }`
- PromQL: `container_memory_working_set_bytes{namespace="shop",service_name="my-app-dpl-2"}`

In LogQL, `log_sentinel_workload` is structured metadata, not a stream label. The metric names
are the same with Mimir's suffix setting on or off.

The `log_sentinel.workload` attribute joins logs, traces and metrics when the application name is
different from the workload name.

## Operations on OpenShift

The overlay `deploy/k8s/overlays/collector-example-grafana` is in the Log Sentinel repository.
It installs in `log-sentinel-collector` and has no Secret. Replace the three destination URLs,
then apply it:

```bash
oc apply -k deploy/k8s/overlays/collector-example-grafana
oc -n log-sentinel-collector rollout status deployment/log-sentinel-collector
oc -n log-sentinel-collector logs deployment/log-sentinel-collector
```

Apply a [collector Role and RoleBinding](../deploy/openshift/README.md#namespace-permissions)
for each monitored namespace. The trace Service accepts traffic only from namespaces labelled
for traces. Adjust the NetworkPolicy egress address to the Loki, Tempo
and Mimir gateway address before applying. Loki, Tempo and Mimir themselves were not tested.

## Running

```bash
docker build -f Dockerfile -t log-sentinel-collector:dev .
kubectl apply -k deploy/k8s/overlays/collector-example          # REST
kubectl apply -k deploy/k8s/overlays/collector-example-kafka    # Kafka
```

From source, in `go/log-sentinel-collector`: `go run ./cmd/log-sentinel-collector`.

Invalid or missing settings stop the process with exit code 2 and a message naming the variable.
SIGTERM stops it with exit code 0; batches still waiting are lost, because the buffer is only in
memory.

## One cycle

Every `COLLECTOR_METRICS_INTERVAL` the collector:

1. lists the pods of each allowed namespace, plus ReplicaSets and Jobs, so that a pod is named by
   its Deployment, StatefulSet, DaemonSet, CronJob or Job;
2. reads `metrics.k8s.io` when metrics are enabled. Without metrics-server no memory or CPU sample
   is sent; pod readiness and events still are, and the service shows `metrics_unavailable`. When
   metrics are off, no metrics-server request or metric sample is made;
3. converts the pod events that are new or whose count changed (`BackOff`, `Unhealthy`,
   `FailedScheduling`, `OOMKilled`, `Failed`);
4. packs everything into batches below 900 KiB including envelope metadata and sends them oldest first.
   Samples, pods, events and resources share one `COLLECTOR_DELIVERY_BATCH_SIZE` limit per batch.

When metrics-server answers but has no usage for a container, the sample is sent with 0 bytes: a
container that keeps crashing has no usage, and its restart count and last termination reason are
what matters.

An object with an invalid name, a wrong type or an invalid owner is left out and counted in
`skipped`; the others are still sent. An invalid limit is reported as "no limit". If the Kubernetes
API fails, the cycle is abandoned and the next one starts at the next interval.

A namespace where the service account may not list pods, ReplicaSets or Jobs (HTTP 403) is left out
and the others are still collected. The collector logs its name when the list changes, and the
count in every cycle. If no namespace is readable, the cycle fails with `http_403`. When only
metrics are forbidden, the namespace has no memory and CPU samples; when only events are, it has no
events.

`COLLECTOR_METRICS_INTERVAL` still sets the pace of the whole cycle when metrics are off.
`COLLECTOR_METRICS_MAX_OBJECTS` still bounds objects read, event ids remembered and cluster
resources kept; it is not a metrics-only limit.

## Kubernetes discovery, state metrics and self-monitoring

This section follows Grafana Alloy's `discovery.kubernetes` and `prometheus.exporter.self`; the
comparison is in the Log Sentinel repository, `openspec/changes/watch-kubernetes-and-metrics`.

### Discovery

Discovery runs on its own, apart from the metrics cycle and from delivery. Each pair of namespace
and resource is a source. A source is listed page by page (250 objects a page, every page of the
same resource version), then watched from the version of the list with bookmarks, like the
informers Alloy uses: `ADDED`, `MODIFIED` and `DELETED` change the cache, `BOOKMARK` only moves the
version, and a watch that ends is resumed from the last version. `410 Gone` (or an `ERROR` event
with reason `Expired`) and any malformed event list the source again. Reconnections wait 1s,
doubling up to 30s with jitter, and the wait resets after a watch that lasted 30s or brought an
event. Like Alloy, there is no periodic relist unless
`COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL` is set. A list without a resource version (some
proxies) cannot be watched: that source is listed every metrics interval instead.

In a log namespace, a watch event that makes a new container run readable requests urgent
publication to logs and traces (`internal/inventory`). This includes a waiting container that
starts, a replacement pod with a new UID, and a job first seen after it finished. Initial lists
and permission revocations also request urgent publication. An urgent request publishes
immediately if at least 250 ms have passed since the previous publication. Requests inside that
gap share one snapshot at the end of the gap or on the next periodic tick, whichever comes first.
Other changes normally reach readers on the next
`COLLECTOR_KUBERNETES_DISCOVERY_UPDATE_INTERVAL` tick (5s). Idle inventories refresh at half
`COLLECTOR_KUBERNETES_INVENTORY_MAX_AGE`. `Inventory.Changed` wakes readers on each publication.

Pods are watched first, then ReplicaSets and Jobs, then events and the state resources, up to
`COLLECTOR_KUBERNETES_WATCH_MAX_STREAMS`; the sources past it, and every source with
`COLLECTOR_KUBERNETES_DISCOVERY_MODE=poll`, are listed every metrics interval with at most
`COLLECTOR_KUBERNETES_LIST_CONCURRENCY` lists at once. `log_sentinel_collector_kubernetes_discovery_sources{mode}`
counts both. RBAC needs `list` and `watch` on every kept resource.

Isolation and bounds:

- A failed list leaves the source as it was: pages are staged and swapped in only when the last
  one arrives. One namespace or resource that fails costs only itself.
- 401 or 403 clears the source at once and reports the namespace as forbidden in an urgent
  publication within 250 ms. A namespace serves pods once discovery can use its ReplicaSets and
  Jobs to resolve workload names. After a 404, standard resources retry on their normal watch
  backoff or poll interval.
  The optional OpenShift DeploymentConfig API is probed again after five minutes, with watch
  jitter or at the next poll.
- `COLLECTOR_METRICS_MAX_OBJECTS` is shared fairly: each namespace has its share of each resource
  and may use what the others leave free. Objects past the cap, or past
  `COLLECTOR_KUBERNETES_DISCOVERY_MAX_CACHE_SIZE` (the projection kept, not the object sent), are
  skipped and counted (`kubernetes_objects_skipped_total{reason="capacity"}`), never read as
  deletions, and the snapshot is marked incomplete (`collection_complete` is 0). Lists that run
  together reserve the cache bytes they stage, so together they never pass the cache size, and each
  is checked again against the object cap when it is swapped in. When namespaces outnumber the
  limit, they share all slots without a guaranteed minimum. On reconnect, a truncated watch lists
  again if both an object slot and enough bytes for a skipped object are available and at least
  30 seconds have passed since the last successful list.
- One object of a list or watch larger than 1 MiB, or with more than 32,768 array elements and
  object fields, is skipped and counted before it is decoded. An object that does not end within
  2 MiB breaks the page, like a cut response: the source keeps its last state.
- A watch event longer than `COLLECTOR_KUBERNETES_WATCH_MAX_EVENT_SIZE`, or events being read over
  `COLLECTOR_KUBERNETES_WATCH_MAX_BUFFER_SIZE` across every stream, end the watch. An object with an
  invalid name, another namespace or wrong field types is skipped and counted; its older copy is
  removed.
- The pods of a namespace identify trace addresses only while fresh: while its watch is open, or
  for `COLLECTOR_KUBERNETES_INVENTORY_MAX_AGE` after its last list, event, bookmark or a watch that
  ended cleanly after at least 30 seconds. A watch that ends at once without an event confirms
  nothing; after three in a row the source is listed again. Past that age, the address is not
  attributed, and the sampling cycle leaves the namespace out until it is confirmed again.
  The earliest expiry of pods, ReplicaSets and Jobs sets the namespace deadline.
- `COLLECTOR_KUBERNETES_LABEL_SELECTOR` and `COLLECTOR_KUBERNETES_FIELD_SELECTOR` are sent with the
  pod lists and watches only: the owners of a pod do not carry its labels.

### Sampling and delivery

Every `COLLECTOR_METRICS_INTERVAL` the cycle reads the discovery cache, which costs no request,
and metrics-server, which has no watch. A metrics-server failure in one namespace costs only that
namespace (`namespaces_metrics_unavailable`). The metrics-server read of one cycle has one
interval at most, over every namespace: the namespaces answered by then are kept, the others have
unknown usage for that cycle. Each read keeps at most four times `COLLECTOR_METRICS_MAX_OBJECTS`
container measurements across all namespaces, up to 100,000. Extra measurements count as
`skipped`. A failed namespace list releases its share. A measurement with a different pod UID
counts as missing when both UIDs are present.

With a central instance, a separate sender drains the
batches: a slow REST or Kafka destination delays neither discovery nor sampling. At most 64
batches wait for the sender; past that the oldest is dropped and counted.

### Kubernetes state metrics

The metrics export destinations get the kube-state-metrics families with
their names, labels and one-hot conventions, from the API objects alone, so they need no
metrics-server: pod info, owner, created, start and deletion times, phase, ready, scheduled,
unschedulable, reason and QoS class; container and init container info, ready, running, waiting,
terminated, their reasons, restarts, last termination reason, exit code and time, start time,
requests and limits; Deployment, StatefulSet, DaemonSet, ReplicaSet, Job, CronJob, HPA, PDB, PVC,
Service, EndpointSlice (`kube_endpoint_address_available` and `_not_ready`), ResourceQuota and
OpenShift DeploymentConfig families, for the resources in `COLLECTOR_METRICS_KUBE_STATE_RESOURCES`.
Excluding `pods` suppresses all pod and container state families while preserving discovery and
usage. With `COLLECTOR_METRICS_KUBE_STATE_ENABLED=false`, only usage consumes the point budget.
Reasons outside a fixed vocabulary become `Other`; quota resource names must look like resource
names (at most 32). One cycle sends at most 100,000 points (`metric_points_dropped_total`).

Usage is sent only for containers metrics-server measured, at the time of its window: never 0 for a
missing measurement (`usage_missing_total{reason="absent"}` counts those). `container_cpu_usage_seconds_total`
is built from the metrics-server rate between windows, per pod uid, container and restart count, and
carries `estimated="true"`; the rate itself is `log_sentinel_container_cpu_usage_cores`.

Each point is an OTLP gauge, or a cumulative monotonic sum for a counter with its own start time
(the collector start when the counter has none), under one resource `service.name=log-sentinel-collector`;
the cluster, namespace, pod and container are point labels. A cycle is split into requests of at
most 1 MiB that fit every metrics destination's queue share. Label values are cleaned of control
and bidirectional characters and cut at 512 bytes; at most 32 labels are kept per point, and values
that are not numbers are not sent. The central envelope (`TelemetryBatch`) is unchanged.

### Self-monitoring and health

`/metrics` has a `# HELP` and `# TYPE` for every family, `build_info{version,goversion}`, the Go
runtime and process metrics under their usual names (`go_goroutines`, `go_memstats_*`,
`process_cpu_seconds_total`, `process_resident_memory_bytes`, `process_open_fds` on Linux, ...)
and the discovery metrics: `kubernetes_requests_total{operation,result}`,
`kubernetes_watch_streams`, `_reconnects_total`, `_events_total{type}`, `_relists_total`,
`_expired_total`, `kubernetes_cache_objects`, `_bytes`, `kubernetes_objects_skipped_total{reason}`,
`kubernetes_discovery_synced`, `kubernetes_forbidden_namespaces`, `namespaces_configured`,
`_readable`, `_metrics_available`, `_metrics_unavailable`, `collection_complete`,
`collection_duration_seconds`. A self metric that is not registered, or has a label outside its
vocabulary, is refused and counted in `self_metrics_rejected_total`. Repeated label names are
refused too. Label order follows the metric declaration, so reordered labels share one series.

The trace receiver adds `trace_requests_refused_total{reason}` (`unknown_sender`,
`namespace_not_allowed`, `malformed`, `busy` when every decoding slot is taken, `pending_limit` past
`COLLECTOR_TRACES_MAX_PENDING_SPANS`, `memory_limit` from the memory limiter, `not_admitted`,
`rejected`, `request_failed`), and with batching `trace_batches_sent_total{trigger}` (`size`,
`timeout`, `shutdown`) and `trace_batch_spans_total`; their ratio is the mean batch size. Log
processing adds `log_records_total{result="received"|"kept"}`, `log_records_dropped_total{reason}`,
`log_parse_failures_total{format}`, `log_secrets_redacted_total{category}` and
`log_rate_limit_wait_seconds_total`. After the self metrics, `/metrics` has the delivery families of
the export destinations, `log_sentinel_collector_export_*` (see Delivery like Alloy).

The self metrics are offered to the metrics destination every `COLLECTOR_SELF_METRICS_INTERVAL`,
whatever happens to Kubernetes collection, and only there: the metrics cycle does not carry them,
so each arrives once.

Discovery is ready once every pod and owner source has been listed or refused and at least one
namespace has fresh, readable pods, ReplicaSets and Jobs. `/readyz` and its Alloy alias `/-/ready`
also require the trace receiver to be serving when traces are enabled. `/-/healthy` answers `ok`,
or 503 with one `component: reason` line per unhealthy component, in fixed words. `component_healthy{component}` has the same state. Readiness includes
the same detail. `logs` degrades on a forbidden request, a missing target in cooldown, three
short-lived failed connections, or excess demand for slots. Only a continuous two-minute outage
with pending demand fails readiness for logs. An idle source stays healthy. `/livez` is unchanged. At
most 8 requests are served at once. `COLLECTOR_HEALTH_BIND_ADDRESS` binds the listener to one
address, such as `127.0.0.1` (Alloy's default is `127.0.0.1:12345`; the collector keeps every
address so the kubelet can probe it).
## Cluster resources

Off by default. `COLLECTOR_RESOURCES_ENABLED=true` turns them on, and `COLLECTOR_RESOURCES_KINDS`
names the kinds to report, all of them by default:
`persistentvolumeclaims`, `ingresses`, `routes`, `services`, `deployments`, `statefulsets`,
`daemonsets`, `horizontalpodautoscalers`, `cronjobs`, `resourcequotas`, `jobs`, `poddisruptionbudgets`,
`deploymentconfigs`, `builds`, `imagestreams`, `certificates` and `httproutes`. Update the central
instance first: an older one refuses batches that carry resources.

A reader of its own lists them every `COLLECTOR_RESOURCES_INTERVAL`, so it never delays the
metrics. The next cycle sends the result, once. What cannot be read is left out, for that kind and
namespace only: a kind the cluster does not have (404) quietly, the others named in the log once per
change. At most `COLLECTOR_METRICS_MAX_OBJECTS` objects are kept.

The state of a resource is the worst of its reasons, and `healthy` without any:

| Reason | Kind | When | State |
| --- | --- | --- | --- |
| `pvc_lost` | PersistentVolumeClaim | Its volume is gone. | critical |
| `pvc_pending` * | PersistentVolumeClaim | It has no volume yet. | degraded |
| `resize_pending` | PersistentVolumeClaim | A resize has not finished. | degraded |
| `no_ready_endpoints` * | Service | It selects pods and none is ready. | degraded |
| `backend_missing` | Ingress, Route | It names a Service that does not exist. | critical |
| `backend_unavailable` * | Ingress, Route | One of its Services selects pods and none is ready. | critical |
| `no_address` * | Ingress | No load balancer gave it an address. | degraded |
| `route_not_admitted` | Route, HTTPRoute | A parent refused it and none admitted it. | critical |
| `replicas_unavailable` | Deployment, StatefulSet, DaemonSet, DeploymentConfig | Fewer pods available than wanted. | degraded; critical with none |
| `rollout_stuck` | Deployment, DeploymentConfig | The condition `Progressing` is False. | degraded |
| `at_max_replicas` | HorizontalPodAutoscaler | It cannot grow any more. | degraded |
| `scaling_inactive` | HorizontalPodAutoscaler | It cannot scale, and nobody turned it off. | degraded |
| `last_run_failed` | CronJob | The last run ended without success. | degraded |
| `quota_near_limit`, `quota_exhausted` | ResourceQuota | A resource reached 90%, or 100%. | degraded, critical |
| `not_readable` | Service, Ingress, Route | Services or EndpointSlices could not be read. | unknown |
| `job_failed` | Job | A non-CronJob-owned Job has a Failed condition. | degraded |
| `below_minimum_healthy` | PodDisruptionBudget | Current healthy pods are below the desired number. | degraded |
| `build_failed` | builds | Its newest finished BuildConfig build is Failed or Error. | degraded |
| `import_failed` | ImageStream | A tag reports ImportSuccess False. | degraded |
| `certificate_expired`, `certificate_not_ready` | Certificate | It is expired, or not Ready after 5 minutes. | critical |
| `renewal_overdue` | Certificate | Renewal time passed by more than 24 hours. | degraded |
| `references_unresolved` | HTTPRoute | A parent reports ResolvedRefs False. | critical |
| `volume_near_limit`, `volume_full` | PersistentVolumeClaim | Used space or inodes reach 85%, or 95%. | degraded, critical |

\* Not in the first 5 minutes of the resource.

Each one also carries a few short texts:

| Kind | Details |
| --- | --- |
| persistentvolumeclaims | `phase`, `capacity`, `requested`, `storage_class`, `access_modes`, `used_percent`, `inodes_used_percent` |
| ingresses | `class`, `hosts`, `address`, `backends`, `tls` |
| routes | `hosts`, `backends`, `tls` (the termination) |
| services | `type`, `ports`, `ready_endpoints` |
| deployments | `desired`, `available` |
| statefulsets | `desired`, `available` |
| daemonsets | `desired`, `available` |
| horizontalpodautoscalers | `min_replicas`, `max_replicas`, `current_replicas` |
| cronjobs | `schedule`, `suspended`, `last_schedule`, `last_success` |
| resourcequotas | `highest_usage`: the fullest resource and its percentage |
| jobs | `last_result`, `finished_at` |
| poddisruptionbudgets | `current_healthy`, `desired_healthy`, `disruptions_allowed` |
| deploymentconfigs | `desired`, `available` |
| builds | `last_result`, `finished_at` (the name is the BuildConfig) |
| imagestreams | `failed_tags` |
| certificates | `hosts`, `expires_at`, `renews_at` |
| httproutes | `hosts` |

A list shows up to 5 names and how many more there are, as in `a, b, c, d, e (+2)`.

Private keys, certificate Secrets, annotations, labels, environment, templates, build source and
strategy, image references and condition messages are skipped as they are read.

### Used space of volumes

Set `COLLECTOR_RESOURCES_VOLUME_USAGE_URL` to enable usage. It needs
`persistentvolumeclaims` among the selected kinds. The OpenShift example is the Thanos
Querier on port 9092. Its query is limited to one namespace and carries the service account
token, so only HTTPS and a private address are accepted. The CA defaults to the mounted
service CA; override it with `COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE`.

At 85% of space or inodes, the claim gets `volume_near_limit` and is degraded. At 95%,
it gets `volume_full` and is critical. A failed or refused query is logged once per change
with a fixed reason. The list of claims keeps its state and has no usage details.

The `view` ClusterRole allows all of this. Without it, apply the example overlay
`deploy/k8s/overlays/collector-example-resources-role` once for each application namespace.
None of this was tested on a real OpenShift cluster yet.

## Container logs

Set `COLLECTOR_LOGS_ENABLED=true` and `COLLECTOR_CENTRAL_OTLP_URL` (or a logs export URL), and allow
`get` on `pods/log` in those namespaces. The service is named `cluster/namespace/workload`.

### Streaming log source (logs-source)

The log source works like Grafana Alloy's `loki.source.kubernetes`, with the defaults of Alloy where
Alloy has the setting:

- **One stream per container.** Discovery publishes regular, init and ephemeral container statuses.
  Running containers use `follow=true&timestamps=true`. Waiting containers are skipped.
  `COLLECTOR_LOGS_NAMESPACES`, `COLLECTOR_LOGS_EXCLUDE_PODS` and `COLLECTOR_LOGS_EXCLUDE_CONTAINERS`
  apply to all three kinds. Invalid or ambiguous identities count toward `log_targets_invalid_total`.
- **Finished runs.** A terminated container or a Succeeded or Failed pod gets a finite read from its
  position, even when a Job or CronJob finished before discovery. Only clean EOF marks the run
  complete, including an empty log. This marker follows the records through delivery and uses the
  same storage, expiry and sync interval as other positions. A new restart count starts a new run.
  Up to 10,000 targets are tracked. When a pod disappears, an open response has 15 seconds to
  drain, checked every five seconds. The collector does not reopen a removed pod by name.
  A pod deleted before discovery cannot be read. Finished pods never supply trace addresses.
- **Where reading starts.** Without a saved position, the whole log the kubelet still has is read
  (Alloy's default); `COLLECTOR_LOGS_TAIL_FROM_END=true` starts at the end instead. Afterwards a
  stream resumes from the greatest Kubernetes timestamp read and the count of lines at that time.
  The API replies from the start of that second. For the entire response, the reader skips lines older
  than the saved timestamp and the first saved count of lines equal to it. This assumes stable order
  among ties. Within a response, stdout and stderr can arrive out of order above that cutoff.
  A late line older than the cutoff is lost even if it first appears after reconnect. There is no
  replay window.
- **Reconnects.** A stream that ends or fails is opened again after a random wait from 10 ms,
  doubling up to 1 minute; a stream that lasted a minute resets the wait. Every stream is reopened
  after `COLLECTOR_LOGS_STREAM_MAX_AGE` (1 hour), so an API server that stops sending without
  closing cannot stall it. Before Kubernetes 1.29 a stream could stop at a log rotation; with
  `COLLECTOR_LOGS_ROTATION_DETECTION=auto` the collector asks the version once (`GET /version`,
  5-second timeout) in the background while reading the first follow stream. Readers check for
  stalls until the lookup confirms Kubernetes 1.29 or newer. If it fails, the check stays on.
  The reader reopens a stream silent for 3 times its usual gap between
  lines (after 100 lines, at least 2 seconds). Request starts are limited to `COLLECTOR_LOGS_REQUEST_QPS` per second
  with bursts of `COLLECTOR_LOGS_REQUEST_BURST` (client-go's 5 and 10).
- **Permissions.** A 403 releases the stream; it is tried again after a minute, so a repaired
  RoleBinding needs no restart. A 404 is tried again after 10 seconds while the pod is listed.
- **Restarts.** When the restart count of a container rises, the end of the previous run (at most
  256 KiB per request) is read first, from the position. A transient failure gets one retry from
  the last complete line. Cancellation preserves the previous position for the next worker.
  After recovery or exhausted retries the new run starts with a fresh timestamp and private-key state.
  Kubernetes keeps only the last previous run. The collector counts missed restarts in
  `log_missed_restarts_total`.
- **More containers than `COLLECTOR_LOGS_MAX_STREAMS`.** Alloy has no such limit. Here, when
  containers wait for a slot, streams give up their slot in order of first response, after at least
  30 seconds since that response. Time waiting for a request token does not count. Slots go
  to the least recently read containers, up to `COLLECTOR_LOGS_REQUEST_BURST` at a time.
  If another container is waiting, a worker that fails three times before opening its first
  response releases its slot and retries after 10 seconds.
- **Lines and records.** One line keeps at most 8 KiB of text after its timestamp; the rest is read
  and discarded without being kept (`log_lines_total{result="truncated"}`). A line without a valid
  timestamp, or with one more than a day ahead, is sent with the time it was read and does not move
  the position. With `COLLECTOR_LOGS_MULTILINE_MODE=auto`, lines that continue a stack trace
  (indented, or starting with `Caused by:`, `Suppressed:`, `... `, `created by ` and the Python and
  .NET chaining sentences) join the line before them; `firstline` starts a record only at a line
  matching `COLLECTOR_LOGS_MULTILINE_FIRSTLINE` (RE2); `off` sends every line. A record ends at the
  next record, at `COLLECTOR_LOGS_MULTILINE_MAX_LINES` lines, at 8 KiB, at the end of a stream, or
  `COLLECTOR_LOGS_MULTILINE_MAX_WAIT` after its last line, so a lone last line is never held.
  The level comes from JSON (`level`, `severity`, `lvl`), `level=` or a word such as `ERROR`.
- **Masking.** Every record is masked (credentials, tokens, e-mail addresses). The lines of a PEM
  private key are never sent: the header line becomes `[REDACTED]` and the following lines are
  dropped until the end line, also across records, reconnects and restarts of the collector. A key
  without an end line ends at the first line that cannot be part of a key, or after 256 lines
  (`log_private_keys_unterminated_total`). Terminal escapes and control characters are removed
  from a line before these checks, so colors cannot hide a key.
- **Batches and backpressure.** Records wait in a queue bounded by 4,096 items and
  `COLLECTOR_LOGS_BUFFER_MAX_SIZE`. One batcher groups them by container and sends a batch when its
  JSON reaches `COLLECTOR_LOGS_MAX_SIZE` or it has 5,000 records. Smaller batches wait up to
  200 ms from the first item for standalone export, or 1 second with a central log receiver.
  Each export destination then batches from admission for its own `BATCH_WAIT` (1s by default).
  When the central receiver postpones a batch, the same batch is sent again. The
  queue fills and the readers stop reading. Unread lines can be lost if the kubelet rotates the file.
  Size or validation failures (HTTP 400, 413, 422 or a transport size limit) split a batch in halves
  to isolate refused records. Other permanent refusals, including HTTP 404 and 415, drop the whole
  refused batch without splitting. Each dropped record counts toward `log_lines_total{result="dropped"}`.
  Rejection warnings appear at most once per minute. Export destinations admit the batch after
  central delivery. A full export queue makes the readers wait too.
- **Positions.** The collector commits a position after delivery or a counted permanent drop. With
  `COLLECTOR_LOGS_POSITIONS_DIRECTORY`, positions are kept in `positions.json` there (mode 0600, no
  names, one SHA-256 per container), written every `COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL` and at
  shutdown by replacing the file whole. After a restart, reading resumes from the last saved position
  with the same cutoff as a reconnect. Lines sent since the last save may repeat. An invalid file
  (including one over 8 MiB or 20,000 entries) becomes `positions.json.invalid` and reading starts afresh.
  Positions of containers not seen for 24 hours are forgotten; at most 20,000 are kept. Use an
  `emptyDir` to survive container restarts, a PVC to survive the pod. Without the directory,
  positions live in memory only.
- **Shutdown.** Streams stop, the records being assembled are handed over, the batcher delivers
  what is queued, and the positions are saved, within `COLLECTOR_LOGS_DRAIN_TIMEOUT` (Alloy: 2
  minutes). Set the pod's `terminationGracePeriodSeconds` above it.

Self metrics: `log_targets_discovered`, `log_targets_waiting`, `log_streams_open`,
`log_streams_forbidden`, `log_source_lag_seconds`, `log_buffer_bytes`, `log_buffer_records` and
`log_positions_entries` (gauges); `log_lines_total{result}` (received, invalid, truncated,
filtered, sent, dropped), `log_stream_reconnects_total`, `log_stream_stalls_total`,
`log_streams_rotated_total`, `log_stream_failures_total{reason}`, `log_previous_reads_total{result}`,
`log_missed_restarts_total`, `log_private_keys_unterminated_total`, `log_targets_invalid_total`,
`log_targets_skipped_total` and `log_positions_write_failures_total`.

## Log processing

The records of each container go through a fixed processing, the built-in counterpart of Alloy's
`loki.process` stages and `loki.secretfilter`. There is no pipeline language: the order is fixed and
each step is switched on by its settings. With no setting, only the steps marked mandatory run.

1. **Cleaning** (mandatory): terminal escape sequences (colors, window titles, hyperlinks, in their
   7-bit and C1 forms), control and bidirectional characters are removed before anything is read,
   so that colors cannot hide a level or a key.
2. **Profile**: the first `COLLECTOR_LOGS_PROFILE_<n>_*` whose namespace, workload and container
   (empty means any) equal the container's trusted identity applies. `ACTION=drop` drops every
   record of those containers; `FORMAT` runs only that parser; `OUTPUT_SOURCE` replaces the global
   one. Unselected containers keep the global settings.
3. **Extraction**: JSON (`JSON_FIELDS`, dots separate nested keys and cannot match literal dots in keys), logfmt
   (`LOGFMT_FIELDS`, quoted values and escapes) and RE2 named groups (`REGEX_EXPRESSION`). A parser
   may read a field of another (`*_SOURCE`); they run in that order, and cycles are refused. JSON
   keeps the text of scalars and never extracts objects or arrays; a document deeper than
   `JSON_MAX_DEPTH`, with more members than `JSON_MAX_FIELDS`, or with trailing text is malformed:
   counted, and kept unless `JSON_DROP_MALFORMED=true`. Logfmt reads at most 256 pairs; the
   fields decoded before a malformed pair are kept. A field whose name or key names a credential
   (`password`, `token`, `secret`, `api_key`...) holds `[REDACTED]`, never its value; for a JSON
   path, any of its keys counts (`credentials.value` is redacted).
   Fields feed severity, time, drop rules, the body and record attributes.
4. **Severity** (mandatory): the first of `LEVEL_FIELDS` that a parser found, else the level that the
   reader detected. Known words (`trace`, `debug`, `info`, `notice`, `warn`, `error`, `fatal`,
   `critical`, `panic`...) become the OTLP number and a fixed text (`TRACE`...`FATAL`). Numeric levels
   are read only with an explicit `LEVEL_NUMERIC_FORMAT`: `otlp` (1-24), `syslog` (0-7) or `pino`
   (10-60), because the conventions contradict each other. Central OTLP JSON includes the integer
   `severityNumber` for known levels, preserving distinctions such as 17 and 20 within `ERROR`.
   An unknown level keeps no text, so the level cannot carry application text.
   `COLLECTOR_LOGS_MIN_LEVEL` applies to the resolved number after extraction.
   With `KEEP_UNKNOWN_LEVEL=false`, a record whose level is not recognized is dropped.
5. **Time**: with `TIMESTAMP_SOURCE`, the record time comes from that field, tried with each format.
   A format without a year takes the year nearest to now. As in Alloy, an unreadable time or the
   same time as the previous record of the container becomes 1 ns after the previous one
   (`fudge`), for at most 10,000 containers. The Kubernetes time that positions the reader is never
   changed.
6. **Drop rules**: each `DROP_*` rule drops a record when all its conditions hold, and the five rules
   are an OR, as Alloy's `stage.drop`. Reasons are fixed words; a dropped record reaches no
   destination.
7. **Sampling**: `SAMPLING_RATE` keeps that fraction. The decision comes from the container's
   identity, the Kubernetes time of the first physical line and its ordinal at that time. This
   keeps replay decisions stable for ordered lines even when application timestamps repeat.
   Older lines within one response use their order among late lines. Records at or above `SAMPLING_KEEP_MIN_LEVEL` are always kept.
8. **Rate limit**: a token bucket of `LIMIT_RATE` records per second and `LIMIT_BURST`. By default a
   record over the limit waits, as in Alloy, but at most 10s; a longer wait drops it. With
   `LIMIT_DROP=true` it is dropped at once. `LIMIT_BY_LABEL_NAME` keeps one bucket per namespace,
   workload, pod or container, at most `LIMIT_MAX_DISTINCT_LABELS` in all (a hard cap, unlike
   Alloy); a record without that label is not limited. Application fields can never be the key.
9. **Body**: with `OUTPUT_SOURCE`, a present, non-empty field replaces the body.
10. **Masking**: `REPLACE_EXPRESSION` (literal value; a body that the replacement would grow beyond
    16 KiB becomes `[REDACTED]`), then `REDACT_<n>_EXPRESSION`, then the Luhn check, then the
    mandatory masking, which has the last word, also on decoded JSON escapes. It redacts whole
    values (never a share, a prefix or a hash, unlike Alloy's 80% default): private keys, provider
    tokens (AWS, GitHub, GitLab, Slack, npm, PyPI, Google, Stripe, SendGrid, DigitalOcean, Vault),
    webhook URLs, JWTs, `Bearer` and `Basic` values, URL credentials, `key=value` and
    `"key": value` credentials, and e-mail addresses. A value that opens an object or a list after a
    credential key is redacted to the end of the text. A record left empty is dropped.

11. **Record attributes and correlation**. The collector masks each field independently and removes
    control characters. By default it exports safe extracted fields in parser declaration order.
    For example, set `COLLECTOR_LOGS_JSON_FIELDS=message=msg,request=request.id,trace_id=traceId`
    and `COLLECTOR_LOGS_ATTRIBUTES=request.id=request` to export just the request attribute.
    `COLLECTOR_LOGS_STATIC_ATTRIBUTES=region=west,team=payments` adds constants first. Static names
    take precedence over implicit fields. Explicit duplicate names fail startup.
    Keys match `[A-Za-z_][A-Za-z0-9_.-]{0,63}`. Resource keys, `service.*`, `k8s.*`, `log_sentinel.*`,
    tenant, severity and correlation keys and reserved Loki names are protected, including underscore
    spellings. Empty values are omitted. Values are cut at 512 UTF-8 bytes after masking. At most
    16 strings fit, skipping entries that exceed 2 KiB total for keys and values. They are OTLP
    LogRecord attributes, sent as structured metadata with Loki push. They never create stream labels.
    Extracted `trace_id` or `traceId` and `span_id` or `spanId` (case insensitive) populate native OTLP
    IDs independently of attribute selection. Each must be nonzero hexadecimal with exactly 32 or 16
    digits respectively. Invalid IDs are omitted from metadata. Body selection is independent.

Patterns are RE2 (linear time) and bounded: 512 bytes and 32 groups per expression, 32 items per
list, 16 KiB of text per record. An unsupported or contradictory setting stops the collector with
an error that names the variable.

The processing counts, with fixed words only: records received and kept, dropped records by
reason (`profile`, `malformed`, `level`, `drop_rule`, `sampling`, `limit`, `empty`), parse failures
by format (`json`, `logfmt`, `regex`, `timestamp`), redactions by category, and the time spent
waiting for the rate limit. Shutdown releases those waits as soon as the log workers start draining.

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_LOGS_STATIC_ATTRIBUTES` | `logs.static-attributes` | none | Comma-separated `name=value` pairs, up to 512 bytes per value | Add masked constants to each record before extracted fields. |
| `COLLECTOR_LOGS_ATTRIBUTES` | `logs.attributes` | all eligible extracted fields | Comma-separated `name=field` or `field` entries, up to 16 including static attributes | Select and rename record attributes. Correlation is independent. |
| `COLLECTOR_LOGS_JSON_FIELDS` | `logs.json-fields` | none | At most 32 `name=path` or `name`; paths such as `request.id` | Fields read from a JSON object (Alloy `stage.json`). |
| `COLLECTOR_LOGS_JSON_SOURCE` | `logs.json-source` | the body | A field of another parser | Field that holds the JSON instead of the body. |
| `COLLECTOR_LOGS_JSON_DROP_MALFORMED` | `logs.json-drop-malformed` | `false` | `true`, `false` | Drop records that are not a JSON object within the bounds. |
| `COLLECTOR_LOGS_JSON_MAX_DEPTH` | `logs.json-max-depth` | `8` | `1` to `32` | Deepest nesting read; deeper documents are malformed. |
| `COLLECTOR_LOGS_JSON_MAX_FIELDS` | `logs.json-max-fields` | `128` | `1` to `1024` | Members and items read per document; more make it malformed. |
| `COLLECTOR_LOGS_LOGFMT_FIELDS` | `logs.logfmt-fields` | none | At most 32 `name=key` or `key` | Fields read from `key=value` pairs (Alloy `stage.logfmt`). |
| `COLLECTOR_LOGS_LOGFMT_SOURCE` | `logs.logfmt-source` | the body | A field of another parser | Field that holds the pairs instead of the body. |
| `COLLECTOR_LOGS_REGEX_EXPRESSION` | `logs.regex-expression` | none | RE2, at most 512 bytes and 32 groups, with named groups | Named groups become fields (Alloy `stage.regex`). |
| `COLLECTOR_LOGS_REGEX_SOURCE` | `logs.regex-source` | the body | A field of another parser | Field that the expression reads instead of the body. |
| `COLLECTOR_LOGS_LEVEL_FIELDS` | `logs.level-fields` | `level,severity,lvl` | Extracted fields | Fields that hold the level, first found wins. |
| `COLLECTOR_LOGS_LEVEL_NUMERIC_FORMAT` | `logs.level-numeric-format` | `off` | `off`, `otlp`, `syslog`, `pino` | How a numeric level is read. |
| `COLLECTOR_LOGS_KEEP_UNKNOWN_LEVEL` | `logs.keep-unknown-level` | `true` | `true`, `false` | Keep records whose level is not recognized, without a level text. |
| `COLLECTOR_LOGS_TIMESTAMP_SOURCE` | `logs.timestamp-source` | none | An extracted field | Field that holds the time of the record (Alloy `stage.timestamp`). |
| `COLLECTOR_LOGS_TIMESTAMP_FORMAT` | `logs.timestamp-format` | none, required with the source | Go layout, `RFC3339`, `RFC3339Nano`, `Unix`, `UnixMs`, `UnixUs`, `UnixNs` and the other Go names | Format of the time. |
| `COLLECTOR_LOGS_TIMESTAMP_FALLBACK_FORMATS` | `logs.timestamp-fallback-formats` | none | At most 8 formats | Formats tried in order after the first. |
| `COLLECTOR_LOGS_TIMESTAMP_LOCATION` | `logs.timestamp-location` | UTC | IANA zone such as `America/Sao_Paulo` | Zone of times that do not carry one. |
| `COLLECTOR_LOGS_TIMESTAMP_ACTION_ON_FAILURE` | `logs.timestamp-action-on-failure` | `fudge` | `fudge`, `skip` | On an unreadable time: 1 ns after the previous record, or keep the read time. |
| `COLLECTOR_LOGS_TIMESTAMP_ACTION_ON_DUPLICATE_TIMESTAMP` | `logs.timestamp-action-on-duplicate-timestamp` | `fudge` | `fudge`, `keep` | On the same time as the previous record: 1 ns after it, or keep it. |
| `COLLECTOR_LOGS_OUTPUT_SOURCE` | `logs.output-source` | none | An extracted field | Field that replaces the body when present and not empty (Alloy `stage.output`). |
| `COLLECTOR_LOGS_DROP_EXPRESSION` | `logs.drop-expression` | none | RE2, at most 512 bytes | Drop rule: the body, or the joined sources, matches. |
| `COLLECTOR_LOGS_DROP_SOURCE` | `logs.drop-source` | none | Extracted fields | Drop rule: fields that must be present, or that the expression or value reads. |
| `COLLECTOR_LOGS_DROP_VALUE` | `logs.drop-value` | none | Text; needs a source; not with the expression | Drop rule: the joined sources equal this. |
| `COLLECTOR_LOGS_DROP_SEPARATOR` | `logs.drop-separator` | `;` | At most 16 bytes; needs two sources | Drop rule: text between the joined sources. |
| `COLLECTOR_LOGS_DROP_OLDER_THAN` | `logs.drop-older-than` | none | Duration such as `24h` | Drop rule: the record time is older than this. |
| `COLLECTOR_LOGS_DROP_LONGER_THAN` | `logs.drop-longer-than` | none | Size such as `4KB`, up to `1MB` | Drop rule: the body is longer than this. |
| `COLLECTOR_LOGS_DROP_0_EXPRESSION` | `logs.drop[0].expression` | none | RE2, at most 512 bytes | Drop rule 0: the body, or the joined sources, matches. |
| `COLLECTOR_LOGS_DROP_0_SOURCE` | `logs.drop[0].source` | none | Extracted fields | Drop rule 0: fields that must be present, or that the expression or value reads. |
| `COLLECTOR_LOGS_DROP_0_VALUE` | `logs.drop[0].value` | none | Text; needs a source; not with the expression | Drop rule 0: the joined sources equal this. |
| `COLLECTOR_LOGS_DROP_0_SEPARATOR` | `logs.drop[0].separator` | `;` | At most 16 bytes; needs two sources | Drop rule 0: text between the joined sources. |
| `COLLECTOR_LOGS_DROP_0_OLDER_THAN` | `logs.drop[0].older-than` | none | Duration such as `24h` | Drop rule 0: the record time is older than this. |
| `COLLECTOR_LOGS_DROP_0_LONGER_THAN` | `logs.drop[0].longer-than` | none | Size such as `4KB`, up to `1MB` | Drop rule 0: the body is longer than this. |
| `COLLECTOR_LOGS_DROP_1_EXPRESSION` | `logs.drop[1].expression` | none | RE2, at most 512 bytes | Drop rule 1: the body, or the joined sources, matches. |
| `COLLECTOR_LOGS_DROP_1_SOURCE` | `logs.drop[1].source` | none | Extracted fields | Drop rule 1: fields that must be present, or that the expression or value reads. |
| `COLLECTOR_LOGS_DROP_1_VALUE` | `logs.drop[1].value` | none | Text; needs a source; not with the expression | Drop rule 1: the joined sources equal this. |
| `COLLECTOR_LOGS_DROP_1_SEPARATOR` | `logs.drop[1].separator` | `;` | At most 16 bytes; needs two sources | Drop rule 1: text between the joined sources. |
| `COLLECTOR_LOGS_DROP_1_OLDER_THAN` | `logs.drop[1].older-than` | none | Duration such as `24h` | Drop rule 1: the record time is older than this. |
| `COLLECTOR_LOGS_DROP_1_LONGER_THAN` | `logs.drop[1].longer-than` | none | Size such as `4KB`, up to `1MB` | Drop rule 1: the body is longer than this. |
| `COLLECTOR_LOGS_DROP_2_EXPRESSION` | `logs.drop[2].expression` | none | RE2, at most 512 bytes | Drop rule 2: the body, or the joined sources, matches. |
| `COLLECTOR_LOGS_DROP_2_SOURCE` | `logs.drop[2].source` | none | Extracted fields | Drop rule 2: fields that must be present, or that the expression or value reads. |
| `COLLECTOR_LOGS_DROP_2_VALUE` | `logs.drop[2].value` | none | Text; needs a source; not with the expression | Drop rule 2: the joined sources equal this. |
| `COLLECTOR_LOGS_DROP_2_SEPARATOR` | `logs.drop[2].separator` | `;` | At most 16 bytes; needs two sources | Drop rule 2: text between the joined sources. |
| `COLLECTOR_LOGS_DROP_2_OLDER_THAN` | `logs.drop[2].older-than` | none | Duration such as `24h` | Drop rule 2: the record time is older than this. |
| `COLLECTOR_LOGS_DROP_2_LONGER_THAN` | `logs.drop[2].longer-than` | none | Size such as `4KB`, up to `1MB` | Drop rule 2: the body is longer than this. |
| `COLLECTOR_LOGS_DROP_3_EXPRESSION` | `logs.drop[3].expression` | none | RE2, at most 512 bytes | Drop rule 3: the body, or the joined sources, matches. |
| `COLLECTOR_LOGS_DROP_3_SOURCE` | `logs.drop[3].source` | none | Extracted fields | Drop rule 3: fields that must be present, or that the expression or value reads. |
| `COLLECTOR_LOGS_DROP_3_VALUE` | `logs.drop[3].value` | none | Text; needs a source; not with the expression | Drop rule 3: the joined sources equal this. |
| `COLLECTOR_LOGS_DROP_3_SEPARATOR` | `logs.drop[3].separator` | `;` | At most 16 bytes; needs two sources | Drop rule 3: text between the joined sources. |
| `COLLECTOR_LOGS_DROP_3_OLDER_THAN` | `logs.drop[3].older-than` | none | Duration such as `24h` | Drop rule 3: the record time is older than this. |
| `COLLECTOR_LOGS_DROP_3_LONGER_THAN` | `logs.drop[3].longer-than` | none | Size such as `4KB`, up to `1MB` | Drop rule 3: the body is longer than this. |
| `COLLECTOR_LOGS_LIMIT_RATE` | `logs.limit-rate` | none | Above `0`, up to `1000000` records per second | Token bucket rate (Alloy `stage.limit`). |
| `COLLECTOR_LOGS_LIMIT_BURST` | `logs.limit-burst` | none, required with the rate | `1` to `1000000` | Token bucket size. |
| `COLLECTOR_LOGS_LIMIT_DROP` | `logs.limit-drop` | `false` | `true`, `false` | Drop records over the limit instead of waiting (at most 10s per record). |
| `COLLECTOR_LOGS_LIMIT_BY_LABEL_NAME` | `logs.limit-by-label-name` | none | `namespace`, `workload`, `pod`, `container`; needs drop | One bucket per value of this trusted label. |
| `COLLECTOR_LOGS_LIMIT_MAX_DISTINCT_LABELS` | `logs.limit-max-distinct-labels` | `10000` | `1` to `10000` | Most buckets kept, a hard cap. |
| `COLLECTOR_LOGS_SAMPLING_RATE` | `logs.sampling-rate` | none (all kept) | `0` to `1` | Fraction of records kept (Alloy `stage.sampling`). |
| `COLLECTOR_LOGS_SAMPLING_KEEP_MIN_LEVEL` | `logs.sampling-keep-min-level` | none | `trace`, `debug`, `info`, `warn`, `error`, `fatal` | Records at or above this level are never sampled out. |
| `COLLECTOR_LOGS_REDACT_0_EXPRESSION` | `logs.redact[0].expression` | none | RE2, at most 512 bytes, not matching empty text | Extra credential pattern 0, replaced by `[REDACTED]`. |
| `COLLECTOR_LOGS_REDACT_1_EXPRESSION` | `logs.redact[1].expression` | none | RE2, at most 512 bytes, not matching empty text | Extra credential pattern 1, replaced by `[REDACTED]`. |
| `COLLECTOR_LOGS_REDACT_2_EXPRESSION` | `logs.redact[2].expression` | none | RE2, at most 512 bytes, not matching empty text | Extra credential pattern 2, replaced by `[REDACTED]`. |
| `COLLECTOR_LOGS_REDACT_3_EXPRESSION` | `logs.redact[3].expression` | none | RE2, at most 512 bytes, not matching empty text | Extra credential pattern 3, replaced by `[REDACTED]`. |
| `COLLECTOR_LOGS_REPLACE_EXPRESSION` | `logs.replace-expression` | none | RE2, at most 512 bytes, not matching empty text | Text replaced in the body (Alloy `stage.replace` with a literal value). |
| `COLLECTOR_LOGS_REPLACE_VALUE` | `logs.replace-value` | empty | At most 128 bytes | Literal replacement. |
| `COLLECTOR_LOGS_LUHN_ENABLED` | `logs.luhn-enabled` | `false` | `true`, `false` | Mask numbers that pass the Luhn check (Alloy `stage.luhn`). |
| `COLLECTOR_LOGS_LUHN_MIN_LENGTH` | `logs.luhn-min-length` | `13` | `2` to `64` | Fewest digits of a masked number. |
| `COLLECTOR_LOGS_LUHN_DELIMITERS` | `logs.luhn-delimiters` | none | At most 16 ASCII characters, no digits | Characters allowed between digits, such as a space or `-`. |
| `COLLECTOR_LOGS_LUHN_REPLACEMENT` | `logs.luhn-replacement` | `**REDACTED**` | At most 64 bytes, no digits | Text that replaces the number. |
| `COLLECTOR_LOGS_PROFILE_0_NAMESPACE` | `logs.profile[0].namespace` | none | Namespace | Profile 0: namespace it selects. |
| `COLLECTOR_LOGS_PROFILE_0_WORKLOAD` | `logs.profile[0].workload` | none | Workload | Profile 0: workload it selects. |
| `COLLECTOR_LOGS_PROFILE_0_CONTAINER` | `logs.profile[0].container` | none | Container | Profile 0: container it selects (needs the `k8s.container.name` resource attribute). |
| `COLLECTOR_LOGS_PROFILE_0_FORMAT` | `logs.profile[0].format` | all parsers | `json`, `logfmt`, `regex`, `plain` | Profile 0: the only parser that runs. |
| `COLLECTOR_LOGS_PROFILE_0_OUTPUT_SOURCE` | `logs.profile[0].output-source` | the global one | An extracted field | Profile 0: field that replaces the body. |
| `COLLECTOR_LOGS_PROFILE_0_ACTION` | `logs.profile[0].action` | `keep` | `keep`, `drop` | Profile 0: `drop` drops every record of the containers it selects. |
| `COLLECTOR_LOGS_PROFILE_1_NAMESPACE` | `logs.profile[1].namespace` | none | Namespace | Profile 1: namespace it selects. |
| `COLLECTOR_LOGS_PROFILE_1_WORKLOAD` | `logs.profile[1].workload` | none | Workload | Profile 1: workload it selects. |
| `COLLECTOR_LOGS_PROFILE_1_CONTAINER` | `logs.profile[1].container` | none | Container | Profile 1: container it selects (needs the `k8s.container.name` resource attribute). |
| `COLLECTOR_LOGS_PROFILE_1_FORMAT` | `logs.profile[1].format` | all parsers | `json`, `logfmt`, `regex`, `plain` | Profile 1: the only parser that runs. |
| `COLLECTOR_LOGS_PROFILE_1_OUTPUT_SOURCE` | `logs.profile[1].output-source` | the global one | An extracted field | Profile 1: field that replaces the body. |
| `COLLECTOR_LOGS_PROFILE_1_ACTION` | `logs.profile[1].action` | `keep` | `keep`, `drop` | Profile 1: `drop` drops every record of the containers it selects. |
| `COLLECTOR_LOGS_PROFILE_2_NAMESPACE` | `logs.profile[2].namespace` | none | Namespace | Profile 2: namespace it selects. |
| `COLLECTOR_LOGS_PROFILE_2_WORKLOAD` | `logs.profile[2].workload` | none | Workload | Profile 2: workload it selects. |
| `COLLECTOR_LOGS_PROFILE_2_CONTAINER` | `logs.profile[2].container` | none | Container | Profile 2: container it selects (needs the `k8s.container.name` resource attribute). |
| `COLLECTOR_LOGS_PROFILE_2_FORMAT` | `logs.profile[2].format` | all parsers | `json`, `logfmt`, `regex`, `plain` | Profile 2: the only parser that runs. |
| `COLLECTOR_LOGS_PROFILE_2_OUTPUT_SOURCE` | `logs.profile[2].output-source` | the global one | An extracted field | Profile 2: field that replaces the body. |
| `COLLECTOR_LOGS_PROFILE_2_ACTION` | `logs.profile[2].action` | `keep` | `keep`, `drop` | Profile 2: `drop` drops every record of the containers it selects. |
| `COLLECTOR_LOGS_PROFILE_3_NAMESPACE` | `logs.profile[3].namespace` | none | Namespace | Profile 3: namespace it selects. |
| `COLLECTOR_LOGS_PROFILE_3_WORKLOAD` | `logs.profile[3].workload` | none | Workload | Profile 3: workload it selects. |
| `COLLECTOR_LOGS_PROFILE_3_CONTAINER` | `logs.profile[3].container` | none | Container | Profile 3: container it selects (needs the `k8s.container.name` resource attribute). |
| `COLLECTOR_LOGS_PROFILE_3_FORMAT` | `logs.profile[3].format` | all parsers | `json`, `logfmt`, `regex`, `plain` | Profile 3: the only parser that runs. |
| `COLLECTOR_LOGS_PROFILE_3_OUTPUT_SOURCE` | `logs.profile[3].output-source` | the global one | An extracted field | Profile 3: field that replaces the body. |
| `COLLECTOR_LOGS_PROFILE_3_ACTION` | `logs.profile[3].action` | `keep` | `keep`, `drop` | Profile 3: `drop` drops every record of the containers it selects. |

## Traces

Set `COLLECTOR_TRACES_ENABLED=true` and `COLLECTOR_CENTRAL_OTLP_URL`, and point the OpenTelemetry
SDK of the applications at the collector:

```bash
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://log-sentinel-collector-traces.<collector namespace>.svc:4318/v1/traces
OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf    # or http/json
OTEL_TRACES_SAMPLER=parentbased_traceidratio
OTEL_TRACES_SAMPLER_ARG=0.1                         # 10% of the traces
```

OTLP/gRPC (port 4317) is supported when `COLLECTOR_TRACES_GRPC_PORT` is non-zero. The collector finds the sender by its address among the pods of
the last cycle, and writes the cluster, namespace, workload and pod itself. So:

- a pod answers 503 until the first cycle after it starts, and the SDK tries again;
- a pod on the host network, or behind a service mesh or proxy that hides its address, cannot send;
- a pod of a monitored namespace outside `COLLECTOR_TRACES_NAMESPACES` gets 403.

Kept from a span: name, kind, times, status, up to 32 text attributes of 512 bytes, and the type and
message of a recorded exception. Dropped: headers, cookies, bodies, query strings, bind values,
tokens, credentials (any key that names one, such as `api-key`, `private_key` or `pwd`), message
contents, arrays, links and other events. In database statements the values become `?`; for Redis
and Memcached only the command is kept, up to the first whitespace character of any kind.

HTTP traces use `/v1/traces` on `COLLECTOR_TRACES_PORT`. When enabled, OTLP/gRPC uses
`COLLECTOR_TRACES_GRPC_PORT` and the unary `TraceService/Export` method; the HTTP listener does not
serve that method. It accepts one length-prefixed protobuf message per request, uncompressed or gzip
(`grpc-encoding: gzip`), and applies `grpc-timeout` to reading, decoding and admission.
Every gRPC answer is HTTP 200 with
`Content-Type: application/grpc`, `grpc-accept-encoding: gzip` and a fixed gRPC status trailer;
success contains one response message frame. A configured
`COLLECTOR_TRACES_TOKEN_FILE` requires the same bearer token on both endpoints. Sampling uses the
first eight bytes of the trace ID, so every span in one trace has the same decision, including spans
received in different requests.

Log filters are applied before forwarding. Excluded container names are never read; excluded pod or
container entries ending in `*` match prefixes. `COLLECTOR_LOGS_MIN_LEVEL` drops records whose resolved
severity is known and below the setting.

A span with a nonempty parent span ID that does not contain exactly 16 hex characters, or that
contains only zeros, is forwarded as a root span. The receiver counts the repair before sampling.
The optional OTLP exporter also repairs and counts malformed parents if given such spans directly.
The counter is `log_sentinel_collector_trace_spans_repaired_total{reason="invalid_parent"}`.

### Turning traces off

Set `COLLECTOR_TRACES_ENABLED=false` and unset the other `COLLECTOR_TRACES_*` settings, including
receiver ports, namespaces and destination overrides. Keep `COLLECTOR_CENTRAL_OTLP_URL` and its
token file if logs still use them. Keep a destination for any signals that remain enabled.

Remove the trace Service or its OTLP ports (4317 and 4318), and remove the NetworkPolicy ingress
rule for those ports. Keep the health port and its monitoring ingress. Remove the trace-only
Tempo egress rule if it is no longer used. Clean up collector-owned namespace labels with
`sh scripts/namespaces.sh unlabels log-sentinel-collector <namespace> | sh`. Coordinate removal of
manually managed labels with their owners.

In applications, set `OTEL_TRACES_EXPORTER=none` where the SDK supports it, or disable the trace
exporter in code or in the instrumentation configuration. Remove collector-specific
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` settings. If the
application uses the shared `OTEL_EXPORTER_OTLP_ENDPOINT` for other signals, keep or repoint it
for those signals. Redeploy the applications to apply the changes.

### Trace receiver: limits, admission, batching, memory, TLS

The receiver follows Grafana Alloy's `otelcol.receiver.otlp`, `otelcol.processor.batch` and
`otelcol.processor.memory_limiter`, with their defaults; the settings are in the Traces table.

- **Admission.** A request is answered with success only after its spans were admitted: by the
  central instance or, without one, by every export destination (`SubmitTraces`). Admission has
  eight seconds, including the wait for a delivery slot or a batch. An earlier client deadline wins.
  A temporary refusal returns 503 with `Retry-After` (gRPC `UNAVAILABLE`). If any part of a split
  request needs a retry, the SDK can retry the whole request even if another part was permanently
  rejected. Retries can duplicate spans already admitted or still queued when the wait ended.
- **Limits.** `COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE` (20 MiB) and
  `COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE` (4 MiB) bound the bytes received and again the bytes after
  decompression, so a decompression bomb is refused (413, `RESOURCE_EXHAUSTED`). At most
  `COLLECTOR_TRACES_MAX_CONCURRENT_REQUESTS` requests are read and decoded at a time; the slot is
  released before the spans wait for admission. Decoded spans waiting for admission or in a batch
  share `COLLECTOR_TRACES_MAX_PENDING_SPANS`; without batching at most 16 requests are sent at a time.
  Text fields are copied up to 2 KiB before cleaning; JSON spans are decoded one at a time.
  The receiver skips invalid JSON numeric attributes and numeric text over 64 bytes. Integers must
  fit a signed 64-bit value. Doubles accept JSON numbers and `NaN`, `Infinity` and `-Infinity`.
- **Encodings.** HTTP accepts `identity`, `gzip`, `zlib` and `deflate`. Trailing data after a
  compressed stream is refused. Alloy's `zstd`, `snappy` and `lz4` need an external library and
  are refused by the settings check. gRPC accepts gzip only and answers `UNIMPLEMENTED`
  to another `grpc-encoding`.
- **Resource groups.** Spans are grouped by service name and version; a group is never shared by two
  services. Spans of resources past `COLLECTOR_TRACES_MAX_RESOURCE_GROUPS`, and invalid spans, are
  dropped and reported in an OTLP partial success (`rejectedSpans`, fixed message). Spans left out by
  sampling are not reported.
- **Batching.** With `COLLECTOR_TRACES_BATCH_ENABLED=true`, a batch leaves when it holds
  `COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE` spans or `COLLECTOR_TRACES_BATCH_TIMEOUT` after its first
  span, with at most `COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE` spans; the rest of a request goes
  to the next batch, and spans keep their own resource. A batch timeout above eight seconds can
  outlast the admission budget for low-volume requests.
- **Shutdown.** The HTTP and gRPC listeners drain together for up to five seconds. The receiver
  then cancels outstanding handlers, closes active connections and waits for handlers to finish.
  The batcher has up to five more seconds to flush pending spans.
- **Memory limiter.** With `COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT` (or the percentage of the cgroup
  memory limit), the heap is sampled every check interval. Above the limit minus the spike limit,
  new trace requests get 503 or `UNAVAILABLE` before their body is read, and a garbage collection is
  forced at most once per interval; the interval starts at the minimum, doubles while collections do
  not help, up to the maximum, and resets after recovery. Logs and metrics are pulled, not pushed,
  and are not refused. Percentage mode needs a container memory limit; without one the collector
  does not start. A test profile for the 128 MiB pod: `LIMIT=88MB`, `SPIKE_LIMIT=17MB`,
  `GOMEMLIMIT=88MiB` (not load-tested yet).
- **TLS.** Each port serves TLS when its certificate and key files are set, and requires client
  certificates when its client CA file is set. gRPC over TLS negotiates HTTP/2 by ALPN. With
  `COLLECTOR_TRACES_TLS_RELOAD_INTERVAL`, the files are read again at the next handshake after the
  interval; a file that cannot be read keeps the previous credentials and logs one fixed warning.
  The sender is still identified by its address: a certificate never names the workload.
- **Keepalive.** gRPC uses HTTP/2 pings (`COLLECTOR_TRACES_GRPC_KEEPALIVE_TIME`, `..._TIMEOUT`) and a
  stream limit. Alloy's `keepalive.enforcement_policy` (`min_time`, `permit_without_stream`) and
  connection age settings are not available in Go's HTTP/2 server; those variables are refused as
  unknown settings. Deviations from Alloy for bounded resources: the HTTP read timeout is 15s
  (Alloy: none), and an idle gRPC connection closes after 1h (Alloy: never).

## Optional OTLP destinations

The collector can also send cleaned data as OTLP/HTTP protobuf. Set one URL per signal. The
authorization file is optional; when present it contains the complete `Authorization` value. The
shared authorization and tenant settings apply to every signal unless that signal has its own
setting. A signal-specific setting requires that signal's export URL and is useful when Grafana
Cloud uses one credential file per signal. This path is best effort and never delays Log Sentinel.

```text
Loki:          COLLECTOR_LOGS_EXPORT_URL=https://loki:3100/otlp/v1/logs
Tempo:         COLLECTOR_TRACES_EXPORT_URL=https://tempo:4318/v1/traces
Mimir:         COLLECTOR_METRICS_EXPORT_URL=https://mimir:8080/otlp/v1/metrics
Grafana Cloud: https://otlp-gateway-<zone>.grafana.net/otlp plus /v1/logs, /v1/traces, /v1/metrics; Basic auth
Elastic:       base address of your Elastic OTLP endpoint plus /v1/logs, /v1/traces, /v1/metrics; protobuf and ApiKey auth
```

Metrics use the cAdvisor and kube-state-metrics names:

| Metric | Type, unit | Labels specific to the metric |
| --- | --- | --- |
| `container_memory_working_set_bytes` | gauge, `By` | `image` |
| `container_cpu_usage_seconds_total` | cumulative monotonic sum, `s` | `image` |
  | `kube_pod_container_resource_limits` | gauge | `resource=memory, unit=byte` or `resource=cpu, unit=core` |
  | `kube_pod_container_resource_requests` | gauge | `resource=memory, unit=byte` or `resource=cpu, unit=core` |
  | `kube_pod_status_phase` | gauge | `phase=Pending,Running,Succeeded,Failed,Unknown` |
  | `kube_pod_container_status_last_terminated_reason` | gauge | fixed termination reason |
  | `kube_deployment_spec_replicas` and `kube_deployment_status_replicas_available` | gauge | deployment labels |
  | `kube_statefulset_replicas` and `kube_statefulset_status_replicas_ready` | gauge | StatefulSet labels |
| `kube_pod_container_status_restarts_total` | cumulative monotonic sum | none |

Missing limits are omitted. CPU is an estimated counter: metrics-server supplies a rate, which is
added up between samples. It is not the counter of the kernel. A restart or gap above ten minutes starts a new counter. Use a `rate()`
window containing at least two samples, at least twice `COLLECTOR_METRICS_INTERVAL`.

For `my-app-dpl-2`:

```promql
container_memory_working_set_bytes{namespace="shop",service_name="my-app-dpl-2"}
sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="shop",service_name="my-app-dpl-2"}[5m]))
container_memory_working_set_bytes{namespace="shop",service_name="my-app-dpl-2"}
  / on (cluster, namespace, pod, container) kube_pod_container_resource_limits{resource="memory",unit="byte"}
kube_pod_container_status_restarts_total{namespace="shop",service_name="my-app-dpl-2"}
```

The job is `namespace/service.name`, not `cadvisor` or `kube-state-metrics`. If those real metrics
are also collected, duplicate series are expected; filter by `job` or turn off collector metrics.
OTLP logs use Loki index labels `service_name`, `k8s_namespace_name`, `k8s_pod_name` and
`k8s_container_name`, not Alloy's short `namespace`, `pod` and `container`. This depends on Loki's
`otlp_config`.

Grafana Cloud and Elastic Cloud are external and need
`COLLECTOR_EXPORT_ALLOW_EXTERNAL=true`. Real products were not tested; tests use local HTTP
servers and an independent protobuf wire reader.

The settings are in [Extra OTLP destination](#extra-otlp-destination).

The overlay `collector-example-export` holds an example Secret. Manage the real one outside Git, or
leave out both the Secret and `COLLECTOR_EXPORT_AUTHORIZATION_FILE` when the destination needs no credential.

The public repository includes `deploy/openshift/`, a starting-point Grafana-compatible example
with probes, the health port, OTLP/HTTP on 4318, OTLP/gRPC on 4317, and a NetworkPolicy that only
accepts traces from labelled namespaces. Replace its `REPLACE_*` values and adjust the egress
addresses before applying it. Use `sh scripts/namespaces.sh add` to print a read-only Role and
RoleBinding per monitored namespace, and `sh scripts/namespaces.sh labels` to print ownership-aware
trace label commands. See the [OpenShift example](../deploy/openshift/README.md) for monitoring
and namespace permissions.

Limits: the three signals share 8 MiB of memory, and the oldest request is dropped when it is full. A
request is tried 3 times. What was sent and dropped is logged once a minute, with the last reason. A
trace may arrive twice when the application retries because Log Sentinel did not accept it.

## Delivery like Alloy

Each destination has `SENDERS` shards. A shard is an ordered queue, in memory or on disk, with one
sending worker, as in Alloy's `loki.write`: the stream labels of a log (the Loki default index
labels such as `k8s.namespace.name` and `k8s.pod.name`, plus the external labels) choose its shard,
so one stream always arrives in order and a retrying batch holds only its own shard.
For metrics, a hash of the metric name and emitted labels selects the sender before batching.
Label order, sample time and value do not affect the choice. A newer sample waits behind any retry
of the same series. Drain old round-robin metric queues before upgrading to preserve this order
across the upgrade. Connection attempts have their own timeout, the shorter of 30s and the
destination timeout.
`QUEUE_MAX_SIZE` and `QUEUE_MAX_ITEMS` bound the whole destination and are split evenly between its
shards. Each sender needs at least one queue item and 64 KiB. Startup fails if `QUEUE_MAX_ITEMS`
is less than `SENDERS`. Log defaults follow `loki.write` and trace defaults follow Alloy's
`otelcol` exporter.

| Behavior | Logs | Traces | Metrics |
| --- | --- | --- | --- |
| Batching | per destination, `BATCH_SIZE=1MB`, `BATCH_WAIT=1s` from the first entry | one request per admission | one request per admission |
| Timeout | `10s` | `30s` | `30s` |
| Backoff | dskit: 500ms to 5m, random in [d, 2d) | OTel: 5s x 1.5, jitter 0.5, at most 30s | as traces |
| Attempts | `RETRY_MAX_RETRIES=10` attempts in total, no elapsed limit | until `RETRY_MAX_ELAPSED_TIME=5m` | as traces |
| Retried statuses | 260, 429 (`RETRY_ON_HTTP_429`), every 5xx, no answer | 429, 502, 503, 504, no answer | as traces |
| Senders | `1` | `10` | `4` (by series hash) |
| Queue | `10MB`, 4096 batches | `4MB`, 1000 batches | `4MB`, 4096 batches |

`Retry-After` on 429 and 503 can lengthen a wait up to `RETRY_MAX_INTERVAL`, never shorten it, so a
server that answers `Retry-After: 0` cannot cause a loop faster than the backoff. A Loki request,
its envelope included, never exceeds `BATCH_SIZE`. A 413 is dropped as `batch_too_large`. Loki
answers 260 when its ingestion is blocked: for a logs destination this is not a success but a
retried `ingester_error`, and a disk record is kept. An OTLP `partial_success` counts the refused
records as dropped (`partial_rejection`) and is not retried; the server's message is never read
into logs.

**Admission.** `SubmitLogs` and `SubmitTraces` check for cancellation before encoding and before
each commit. For blocking destinations where the request fits, capacity is reserved together
before any commit. Cancellation while waiting for that space delivers nothing. A request larger
than a shard is admitted piece by piece. Destinations commit separately, so cancellation after
commits begin, including during a disk failure, can leave some data queued or already sent.
A retry can duplicate those records. Unused reservations are released on return.

A successful submission puts each accepted fragment in memory or syncs it to disk. Oversized
records are dropped as `batch_too_large`. With `QUEUE_BLOCK_ON_OVERFLOW=false` a full queue
drops the fragment and counts `queue_is_full`. Standalone trace destinations require blocking
admission. `BATCH_WAIT` and `WAL_MAX_SEGMENT_AGE` start when the fragment enters memory or its
successful disk write begins, after any wait for capacity.

`Offer*` calls never wait for space or retry a failed write. A full queue counts `queue_is_full`.
Persistent queues write and sync each offered fragment on the caller's thread. Slow storage can
delay later destinations and the trace response to the application after central acceptance.

**Disk queue.** With a `QUEUE_DIRECTORY` each destination keeps
`<directory>/<signal>-<identity>/shard-<n>/record-<sequence>`: one file per admitted batch, written
through a temporary file, fsync, rename and directory fsync. Deleting the file is the
acknowledgement, so the space on disk is exactly the sum of the files, bounded by `QUEUE_MAX_SIZE`
and `QUEUE_MAX_ITEMS`, and a restart replays only what was never acknowledged. Each record carries a
CRC-32C, its admission time, its count and its size. The identity is a hash of `NAME`, or of the URL
and tenant. A `manifest` binds the backlog to its tenant, protocol, sender count and (without `NAME`)
URL: starting with a different one while records remain fails and names the setting; restore the
previous settings until the queue is empty or remove the subdirectory. A queue directory of an
earlier collector version is refused the same way. Unlike Alloy, a disk record is not discarded
when its retries are exhausted: it is retried after `min(RETRY_MAX_INTERVAL, 1m)` until it is
delivered or older than `WAL_MAX_SEGMENT_AGE`. A damaged record is removed and counted as `corrupt`;
a read error that may pass keeps it. A delivered record whose file cannot be deleted still counts
toward `QUEUE_MAX_SIZE` and `QUEUE_MAX_ITEMS`; its deletion is retried from 50ms to 30s until it
succeeds or the collector stops (`_wal_ack_failures_total` counts each failure), and a file left
then is sent again at the next start. A `.pending-manifest` left by a crash is removed at start.

**Memory.** Each queue keeps its own bound, as in Alloy. The optional
`COLLECTOR_EXPORT_MEMORY_MAX_SIZE` also bounds what every destination together can hold: the memory
queues, one request per sender and another copy when gzip is enabled. Persistent log senders
also budget the loaded fragments of one batch while assembling the request. Startup fails if
the configured queues need more.

**Shutdown.** The longest `QUEUE_DRAIN_TIMEOUT` bounds `Close` from the moment admission stops,
including time spent waiting for active submissions. Waiting submissions return `ErrClosed`.
Workers skip `BATCH_WAIT` during the drain. At the deadline (immediately for `0s`), `Close` cancels
requests and returns. Cleanup can finish later if filesystem operations are still running. Queue
locks remain held until cleanup finishes. Unacknowledged disk records replay on restart and
remaining memory records count as `shutdown_timeout` during cleanup.

**Metrics.** `Exporter.WriteMetrics` writes, per signal and endpoint index:
`log_sentinel_collector_export_sent_entries_total`, `_sent_bytes_total`, `_dropped_entries_total` and
`_dropped_bytes_total` by reason (`batch_too_large`, `encoding_failed`, `ingester_error`,
`queue_is_full`, `rate_limited`, `stream_limited`, `corrupt`, `queue_write_failed`,
`credential_unreadable`, `address_refused`, `retry_exhausted`, `expired`, `partial_rejection`,
`shutdown_timeout`, `closed`), `_batch_retries_total`, `_http_attempts_total` by status class,
`_queue_blocked_seconds_total`, the gauges `_queue_bytes`, `_queue_capacity_bytes`, `_queue_entries`,
`_inflight_bytes`, `_queue_oldest_age_seconds`, `_wal_physical_bytes`, `_wal_records`, the counters
`_wal_records_written_total`, `_wal_records_replayed_total`, `_wal_corrupt_records_total`,
`_wal_write_failures_total`, `_wal_ack_failures_total`, `_wal_reclaimed_bytes_total`, and the
histograms `_batch_size_bytes`, `_request_size_bytes` (Alloy's 1KiB to 64MiB buckets),
`_request_duration_seconds` (Prometheus' default buckets) and `_entry_propagation_latency_seconds`
(Alloy's 0.1s to 600s buckets, from admission). Every series exists from the start at zero.

**External destinations.** `COLLECTOR_EXPORT_ALLOW_EXTERNAL=true` is the master switch: a signal or
indexed `ALLOW_EXTERNAL=true` without it fails at startup.
| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_EXPORT_MEMORY_MAX_SIZE` | `export.memory-max-size` | none | 4MB to 4GB | Optional memory envelope for all export queues, in-flight and compressed requests; when set, startup fails if the configured queues need more. Without it, as in Alloy, each queue keeps its own bound. |
| `COLLECTOR_EXPORT_NAME` | `export.name` | none | 1 to 128 printable ASCII characters, no spaces | Shared value. Stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_EXPORT_QUEUE_MAX_ITEMS` | `export.queue-max-items` | 4096 logs, 1000 traces, 4096 metrics | integer 1 to 16384 | Shared value. Queued batches per destination, split evenly between its senders. |
| `COLLECTOR_EXPORT_QUEUE_DRAIN_TIMEOUT` | `export.queue-drain-timeout` | 15s | duration from 0s to 5m | Shared value. How long Close keeps sending queued data before it cancels. |
| `COLLECTOR_EXPORT_QUEUE_BLOCK_ON_OVERFLOW` | `export.queue-block-on-overflow` | true | true or false | Shared value. A full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. Refused for traces without a central instance. |
| `COLLECTOR_EXPORT_WAL_ENABLED` | `export.wal-enabled` | QUEUE_DIRECTORY is set | true or false, matching QUEUE_DIRECTORY | Shared value. Alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_EXPORT_WAL_MAX_SEGMENT_AGE` | `export.wal-max-segment-age` | 1h | duration from 1m to 720h | Shared value. Disk records older than this are dropped as expired. |
| `COLLECTOR_EXPORT_ENABLE_HTTP2` | `export.enable-http2` | true | true or false | Shared value. Negotiate HTTP/2 over TLS. |
| `COLLECTOR_EXPORT_RETRY_ON_HTTP_429` | `export.retry-on-http-429` | true | true or false | Shared value. Retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_EXPORT_RETRY_MAX_RETRIES` | `export.retry-max-retries` | 10 logs, 0 traces and metrics | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Shared value. Total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_EXPORT_PROTOCOL` | `export.protocol` | otlp_http | otlp_http or loki_push | Shared value. Wire protocol; loki_push sends gzip-able Loki JSON to /loki/api/v1/push. |
| `COLLECTOR_EXPORT_EXTERNAL_LABELS_FILE` | `export.external-labels-file` | none | file of name=value lines, 32 labels, 4 KiB | Shared value. Static labels added to every log stream. |
| `COLLECTOR_EXPORT_BATCH_SIZE` | `export.batch-size` | 1MB | 1KB to 4MB | Shared value. Largest log request a destination builds. |
| `COLLECTOR_EXPORT_BATCH_WAIT` | `export.batch-wait` | 1s | duration from 0s to 1m | Shared value. How long a log batch waits to fill after its first entry. |
| `COLLECTOR_EXPORT_MAX_STREAMS` | `export.max-streams` | 0 | integer 0 to 4096; 0 means no limit | Shared value. Streams per log request; a full batch is sent, never dropped. |
| `COLLECTOR_LOGS_EXPORT_NAME` | `logs.export.name` | none | 1 to 128 printable ASCII characters, no spaces | Stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_MAX_ITEMS` | `logs.export.queue-max-items` | 4096 | integer 1 to 16384 | Queued batches per destination, split evenly between its senders. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_DRAIN_TIMEOUT` | `logs.export.queue-drain-timeout` | 15s | duration from 0s to 5m | How long Close keeps sending queued data before it cancels. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_BLOCK_ON_OVERFLOW` | `logs.export.queue-block-on-overflow` | true | true or false | A full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_LOGS_EXPORT_WAL_ENABLED` | `logs.export.wal-enabled` | QUEUE_DIRECTORY is set | true or false, matching QUEUE_DIRECTORY | Alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_LOGS_EXPORT_WAL_MAX_SEGMENT_AGE` | `logs.export.wal-max-segment-age` | 1h | duration from 1m to 720h | Disk records older than this are dropped as expired. |
| `COLLECTOR_LOGS_EXPORT_ENABLE_HTTP2` | `logs.export.enable-http2` | true | true or false | Negotiate HTTP/2 over TLS. |
| `COLLECTOR_LOGS_EXPORT_RETRY_ON_HTTP_429` | `logs.export.retry-on-http-429` | true | true or false | Retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_RETRIES` | `logs.export.retry-max-retries` | 10 | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_LOGS_EXPORT_PROTOCOL` | `logs.export.protocol` | otlp_http | otlp_http or loki_push | Wire protocol; loki_push sends gzip-able Loki JSON to /loki/api/v1/push. |
| `COLLECTOR_LOGS_EXPORT_EXTERNAL_LABELS_FILE` | `logs.export.external-labels-file` | none | file of name=value lines, 32 labels, 4 KiB | Static labels added to every log stream. |
| `COLLECTOR_LOGS_EXPORT_BATCH_SIZE` | `logs.export.batch-size` | 1MB | 1KB to 4MB | Largest log request a destination builds. |
| `COLLECTOR_LOGS_EXPORT_BATCH_WAIT` | `logs.export.batch-wait` | 1s | duration from 0s to 1m | How long a log batch waits to fill after its first entry. |
| `COLLECTOR_LOGS_EXPORT_MAX_STREAMS` | `logs.export.max-streams` | 0 | integer 0 to 4096; 0 means no limit | Streams per log request; a full batch is sent, never dropped. |
| `COLLECTOR_LOGS_EXPORT_0_NAME` | `logs.export[0].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | First logs destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_LOGS_EXPORT_0_QUEUE_MAX_ITEMS` | `logs.export[0].queue-max-items` | signal/shared value | integer 1 to 16384 | First logs destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_LOGS_EXPORT_0_QUEUE_DRAIN_TIMEOUT` | `logs.export[0].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | First logs destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_LOGS_EXPORT_0_QUEUE_BLOCK_ON_OVERFLOW` | `logs.export[0].queue-block-on-overflow` | signal/shared value | true or false | First logs destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_LOGS_EXPORT_0_WAL_ENABLED` | `logs.export[0].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | First logs destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_LOGS_EXPORT_0_WAL_MAX_SEGMENT_AGE` | `logs.export[0].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | First logs destination: disk records older than this are dropped as expired. |
| `COLLECTOR_LOGS_EXPORT_0_ENABLE_HTTP2` | `logs.export[0].enable-http2` | signal/shared value | true or false | First logs destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_ON_HTTP_429` | `logs.export[0].retry-on-http-429` | signal/shared value | true or false | First logs destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_MAX_RETRIES` | `logs.export[0].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | First logs destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_LOGS_EXPORT_0_PROTOCOL` | `logs.export[0].protocol` | signal/shared value | otlp_http or loki_push | First logs destination: wire protocol; loki_push sends gzip-able Loki JSON to /loki/api/v1/push. |
| `COLLECTOR_LOGS_EXPORT_0_EXTERNAL_LABELS_FILE` | `logs.export[0].external-labels-file` | signal/shared value | file of name=value lines, 32 labels, 4 KiB | First logs destination: static labels added to every log stream. |
| `COLLECTOR_LOGS_EXPORT_0_BATCH_SIZE` | `logs.export[0].batch-size` | signal/shared value | 1KB to 4MB | First logs destination: largest log request a destination builds. |
| `COLLECTOR_LOGS_EXPORT_0_BATCH_WAIT` | `logs.export[0].batch-wait` | signal/shared value | duration from 0s to 1m | First logs destination: how long a log batch waits to fill after its first entry. |
| `COLLECTOR_LOGS_EXPORT_0_MAX_STREAMS` | `logs.export[0].max-streams` | signal/shared value | integer 0 to 4096; 0 means no limit | First logs destination: streams per log request; a full batch is sent, never dropped. |
| `COLLECTOR_LOGS_EXPORT_1_NAME` | `logs.export[1].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Second logs destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_LOGS_EXPORT_1_QUEUE_MAX_ITEMS` | `logs.export[1].queue-max-items` | signal/shared value | integer 1 to 16384 | Second logs destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_LOGS_EXPORT_1_QUEUE_DRAIN_TIMEOUT` | `logs.export[1].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Second logs destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_LOGS_EXPORT_1_QUEUE_BLOCK_ON_OVERFLOW` | `logs.export[1].queue-block-on-overflow` | signal/shared value | true or false | Second logs destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_LOGS_EXPORT_1_WAL_ENABLED` | `logs.export[1].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Second logs destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_LOGS_EXPORT_1_WAL_MAX_SEGMENT_AGE` | `logs.export[1].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Second logs destination: disk records older than this are dropped as expired. |
| `COLLECTOR_LOGS_EXPORT_1_ENABLE_HTTP2` | `logs.export[1].enable-http2` | signal/shared value | true or false | Second logs destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_ON_HTTP_429` | `logs.export[1].retry-on-http-429` | signal/shared value | true or false | Second logs destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_MAX_RETRIES` | `logs.export[1].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Second logs destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_LOGS_EXPORT_1_PROTOCOL` | `logs.export[1].protocol` | signal/shared value | otlp_http or loki_push | Second logs destination: wire protocol; loki_push sends gzip-able Loki JSON to /loki/api/v1/push. |
| `COLLECTOR_LOGS_EXPORT_1_EXTERNAL_LABELS_FILE` | `logs.export[1].external-labels-file` | signal/shared value | file of name=value lines, 32 labels, 4 KiB | Second logs destination: static labels added to every log stream. |
| `COLLECTOR_LOGS_EXPORT_1_BATCH_SIZE` | `logs.export[1].batch-size` | signal/shared value | 1KB to 4MB | Second logs destination: largest log request a destination builds. |
| `COLLECTOR_LOGS_EXPORT_1_BATCH_WAIT` | `logs.export[1].batch-wait` | signal/shared value | duration from 0s to 1m | Second logs destination: how long a log batch waits to fill after its first entry. |
| `COLLECTOR_LOGS_EXPORT_1_MAX_STREAMS` | `logs.export[1].max-streams` | signal/shared value | integer 0 to 4096; 0 means no limit | Second logs destination: streams per log request; a full batch is sent, never dropped. |
| `COLLECTOR_LOGS_EXPORT_2_NAME` | `logs.export[2].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Third logs destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_LOGS_EXPORT_2_QUEUE_MAX_ITEMS` | `logs.export[2].queue-max-items` | signal/shared value | integer 1 to 16384 | Third logs destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_LOGS_EXPORT_2_QUEUE_DRAIN_TIMEOUT` | `logs.export[2].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Third logs destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_LOGS_EXPORT_2_QUEUE_BLOCK_ON_OVERFLOW` | `logs.export[2].queue-block-on-overflow` | signal/shared value | true or false | Third logs destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_LOGS_EXPORT_2_WAL_ENABLED` | `logs.export[2].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Third logs destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_LOGS_EXPORT_2_WAL_MAX_SEGMENT_AGE` | `logs.export[2].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Third logs destination: disk records older than this are dropped as expired. |
| `COLLECTOR_LOGS_EXPORT_2_ENABLE_HTTP2` | `logs.export[2].enable-http2` | signal/shared value | true or false | Third logs destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_ON_HTTP_429` | `logs.export[2].retry-on-http-429` | signal/shared value | true or false | Third logs destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_MAX_RETRIES` | `logs.export[2].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Third logs destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_LOGS_EXPORT_2_PROTOCOL` | `logs.export[2].protocol` | signal/shared value | otlp_http or loki_push | Third logs destination: wire protocol; loki_push sends gzip-able Loki JSON to /loki/api/v1/push. |
| `COLLECTOR_LOGS_EXPORT_2_EXTERNAL_LABELS_FILE` | `logs.export[2].external-labels-file` | signal/shared value | file of name=value lines, 32 labels, 4 KiB | Third logs destination: static labels added to every log stream. |
| `COLLECTOR_LOGS_EXPORT_2_BATCH_SIZE` | `logs.export[2].batch-size` | signal/shared value | 1KB to 4MB | Third logs destination: largest log request a destination builds. |
| `COLLECTOR_LOGS_EXPORT_2_BATCH_WAIT` | `logs.export[2].batch-wait` | signal/shared value | duration from 0s to 1m | Third logs destination: how long a log batch waits to fill after its first entry. |
| `COLLECTOR_LOGS_EXPORT_2_MAX_STREAMS` | `logs.export[2].max-streams` | signal/shared value | integer 0 to 4096; 0 means no limit | Third logs destination: streams per log request; a full batch is sent, never dropped. |
| `COLLECTOR_LOGS_EXPORT_3_NAME` | `logs.export[3].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Fourth logs destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_LOGS_EXPORT_3_QUEUE_MAX_ITEMS` | `logs.export[3].queue-max-items` | signal/shared value | integer 1 to 16384 | Fourth logs destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_LOGS_EXPORT_3_QUEUE_DRAIN_TIMEOUT` | `logs.export[3].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Fourth logs destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_LOGS_EXPORT_3_QUEUE_BLOCK_ON_OVERFLOW` | `logs.export[3].queue-block-on-overflow` | signal/shared value | true or false | Fourth logs destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_LOGS_EXPORT_3_WAL_ENABLED` | `logs.export[3].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Fourth logs destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_LOGS_EXPORT_3_WAL_MAX_SEGMENT_AGE` | `logs.export[3].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Fourth logs destination: disk records older than this are dropped as expired. |
| `COLLECTOR_LOGS_EXPORT_3_ENABLE_HTTP2` | `logs.export[3].enable-http2` | signal/shared value | true or false | Fourth logs destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_ON_HTTP_429` | `logs.export[3].retry-on-http-429` | signal/shared value | true or false | Fourth logs destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_MAX_RETRIES` | `logs.export[3].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Fourth logs destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_LOGS_EXPORT_3_PROTOCOL` | `logs.export[3].protocol` | signal/shared value | otlp_http or loki_push | Fourth logs destination: wire protocol; loki_push sends gzip-able Loki JSON to /loki/api/v1/push. |
| `COLLECTOR_LOGS_EXPORT_3_EXTERNAL_LABELS_FILE` | `logs.export[3].external-labels-file` | signal/shared value | file of name=value lines, 32 labels, 4 KiB | Fourth logs destination: static labels added to every log stream. |
| `COLLECTOR_LOGS_EXPORT_3_BATCH_SIZE` | `logs.export[3].batch-size` | signal/shared value | 1KB to 4MB | Fourth logs destination: largest log request a destination builds. |
| `COLLECTOR_LOGS_EXPORT_3_BATCH_WAIT` | `logs.export[3].batch-wait` | signal/shared value | duration from 0s to 1m | Fourth logs destination: how long a log batch waits to fill after its first entry. |
| `COLLECTOR_LOGS_EXPORT_3_MAX_STREAMS` | `logs.export[3].max-streams` | signal/shared value | integer 0 to 4096; 0 means no limit | Fourth logs destination: streams per log request; a full batch is sent, never dropped. |
| `COLLECTOR_TRACES_EXPORT_NAME` | `traces.export.name` | none | 1 to 128 printable ASCII characters, no spaces | Stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_QUEUE_MAX_ITEMS` | `traces.export.queue-max-items` | 1000 | integer 1 to 16384 | Queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_QUEUE_DRAIN_TIMEOUT` | `traces.export.queue-drain-timeout` | 15s | duration from 0s to 5m | How long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export.queue-block-on-overflow` | true | true or false | A full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. Must be true without a central instance. |
| `COLLECTOR_TRACES_EXPORT_WAL_ENABLED` | `traces.export.wal-enabled` | QUEUE_DIRECTORY is set | true or false, matching QUEUE_DIRECTORY | Alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_WAL_MAX_SEGMENT_AGE` | `traces.export.wal-max-segment-age` | 1h | duration from 1m to 720h | Disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_ENABLE_HTTP2` | `traces.export.enable-http2` | true | true or false | Negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_RETRY_ON_HTTP_429` | `traces.export.retry-on-http-429` | true | true or false | Retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_RETRY_MAX_RETRIES` | `traces.export.retry-max-retries` | 0 | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_0_NAME` | `traces.export[0].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | First traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_MAX_ITEMS` | `traces.export[0].queue-max-items` | signal/shared value | integer 1 to 16384 | First traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_DRAIN_TIMEOUT` | `traces.export[0].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | First traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[0].queue-block-on-overflow` | signal/shared value | true or false | First traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. Must be true without a central instance. |
| `COLLECTOR_TRACES_EXPORT_0_WAL_ENABLED` | `traces.export[0].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | First traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_0_WAL_MAX_SEGMENT_AGE` | `traces.export[0].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | First traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_0_ENABLE_HTTP2` | `traces.export[0].enable-http2` | signal/shared value | true or false | First traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_ON_HTTP_429` | `traces.export[0].retry-on-http-429` | signal/shared value | true or false | First traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_MAX_RETRIES` | `traces.export[0].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | First traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_1_NAME` | `traces.export[1].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Second traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_MAX_ITEMS` | `traces.export[1].queue-max-items` | signal/shared value | integer 1 to 16384 | Second traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_DRAIN_TIMEOUT` | `traces.export[1].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Second traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[1].queue-block-on-overflow` | signal/shared value | true or false | Second traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. Must be true without a central instance. |
| `COLLECTOR_TRACES_EXPORT_1_WAL_ENABLED` | `traces.export[1].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Second traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_1_WAL_MAX_SEGMENT_AGE` | `traces.export[1].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Second traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_1_ENABLE_HTTP2` | `traces.export[1].enable-http2` | signal/shared value | true or false | Second traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_ON_HTTP_429` | `traces.export[1].retry-on-http-429` | signal/shared value | true or false | Second traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_MAX_RETRIES` | `traces.export[1].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Second traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_2_NAME` | `traces.export[2].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Third traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_MAX_ITEMS` | `traces.export[2].queue-max-items` | signal/shared value | integer 1 to 16384 | Third traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_DRAIN_TIMEOUT` | `traces.export[2].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Third traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[2].queue-block-on-overflow` | signal/shared value | true or false | Third traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. Must be true without a central instance. |
| `COLLECTOR_TRACES_EXPORT_2_WAL_ENABLED` | `traces.export[2].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Third traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_2_WAL_MAX_SEGMENT_AGE` | `traces.export[2].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Third traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_2_ENABLE_HTTP2` | `traces.export[2].enable-http2` | signal/shared value | true or false | Third traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_ON_HTTP_429` | `traces.export[2].retry-on-http-429` | signal/shared value | true or false | Third traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_MAX_RETRIES` | `traces.export[2].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Third traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_3_NAME` | `traces.export[3].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Fourth traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_MAX_ITEMS` | `traces.export[3].queue-max-items` | signal/shared value | integer 1 to 16384 | Fourth traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_DRAIN_TIMEOUT` | `traces.export[3].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Fourth traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[3].queue-block-on-overflow` | signal/shared value | true or false | Fourth traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. Must be true without a central instance. |
| `COLLECTOR_TRACES_EXPORT_3_WAL_ENABLED` | `traces.export[3].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Fourth traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_3_WAL_MAX_SEGMENT_AGE` | `traces.export[3].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Fourth traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_3_ENABLE_HTTP2` | `traces.export[3].enable-http2` | signal/shared value | true or false | Fourth traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_ON_HTTP_429` | `traces.export[3].retry-on-http-429` | signal/shared value | true or false | Fourth traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_MAX_RETRIES` | `traces.export[3].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Fourth traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_METRICS_EXPORT_NAME` | `metrics.export.name` | none | 1 to 128 printable ASCII characters, no spaces | Stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_METRICS_EXPORT_QUEUE_MAX_ITEMS` | `metrics.export.queue-max-items` | 4096 | integer 1 to 16384 | Queued batches per destination, split evenly between its senders. |
| `COLLECTOR_METRICS_EXPORT_QUEUE_DRAIN_TIMEOUT` | `metrics.export.queue-drain-timeout` | 15s | duration from 0s to 5m | How long Close keeps sending queued data before it cancels. |
| `COLLECTOR_METRICS_EXPORT_QUEUE_BLOCK_ON_OVERFLOW` | `metrics.export.queue-block-on-overflow` | true | true or false | A full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_METRICS_EXPORT_WAL_ENABLED` | `metrics.export.wal-enabled` | QUEUE_DIRECTORY is set | true or false, matching QUEUE_DIRECTORY | Alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_METRICS_EXPORT_WAL_MAX_SEGMENT_AGE` | `metrics.export.wal-max-segment-age` | 1h | duration from 1m to 720h | Disk records older than this are dropped as expired. |
| `COLLECTOR_METRICS_EXPORT_ENABLE_HTTP2` | `metrics.export.enable-http2` | true | true or false | Negotiate HTTP/2 over TLS. |
| `COLLECTOR_METRICS_EXPORT_RETRY_ON_HTTP_429` | `metrics.export.retry-on-http-429` | true | true or false | Retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_METRICS_EXPORT_RETRY_MAX_RETRIES` | `metrics.export.retry-max-retries` | 0 | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_METRICS_EXPORT_0_NAME` | `metrics.export[0].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | First metrics destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_METRICS_EXPORT_0_QUEUE_MAX_ITEMS` | `metrics.export[0].queue-max-items` | signal/shared value | integer 1 to 16384 | First metrics destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_METRICS_EXPORT_0_QUEUE_DRAIN_TIMEOUT` | `metrics.export[0].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | First metrics destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_METRICS_EXPORT_0_QUEUE_BLOCK_ON_OVERFLOW` | `metrics.export[0].queue-block-on-overflow` | signal/shared value | true or false | First metrics destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_METRICS_EXPORT_0_WAL_ENABLED` | `metrics.export[0].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | First metrics destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_METRICS_EXPORT_0_WAL_MAX_SEGMENT_AGE` | `metrics.export[0].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | First metrics destination: disk records older than this are dropped as expired. |
| `COLLECTOR_METRICS_EXPORT_0_ENABLE_HTTP2` | `metrics.export[0].enable-http2` | signal/shared value | true or false | First metrics destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_ON_HTTP_429` | `metrics.export[0].retry-on-http-429` | signal/shared value | true or false | First metrics destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_MAX_RETRIES` | `metrics.export[0].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | First metrics destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_METRICS_EXPORT_1_NAME` | `metrics.export[1].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Second metrics destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_METRICS_EXPORT_1_QUEUE_MAX_ITEMS` | `metrics.export[1].queue-max-items` | signal/shared value | integer 1 to 16384 | Second metrics destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_METRICS_EXPORT_1_QUEUE_DRAIN_TIMEOUT` | `metrics.export[1].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Second metrics destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_METRICS_EXPORT_1_QUEUE_BLOCK_ON_OVERFLOW` | `metrics.export[1].queue-block-on-overflow` | signal/shared value | true or false | Second metrics destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_METRICS_EXPORT_1_WAL_ENABLED` | `metrics.export[1].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Second metrics destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_METRICS_EXPORT_1_WAL_MAX_SEGMENT_AGE` | `metrics.export[1].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Second metrics destination: disk records older than this are dropped as expired. |
| `COLLECTOR_METRICS_EXPORT_1_ENABLE_HTTP2` | `metrics.export[1].enable-http2` | signal/shared value | true or false | Second metrics destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_ON_HTTP_429` | `metrics.export[1].retry-on-http-429` | signal/shared value | true or false | Second metrics destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_MAX_RETRIES` | `metrics.export[1].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Second metrics destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_METRICS_EXPORT_2_NAME` | `metrics.export[2].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Third metrics destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_METRICS_EXPORT_2_QUEUE_MAX_ITEMS` | `metrics.export[2].queue-max-items` | signal/shared value | integer 1 to 16384 | Third metrics destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_METRICS_EXPORT_2_QUEUE_DRAIN_TIMEOUT` | `metrics.export[2].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Third metrics destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_METRICS_EXPORT_2_QUEUE_BLOCK_ON_OVERFLOW` | `metrics.export[2].queue-block-on-overflow` | signal/shared value | true or false | Third metrics destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_METRICS_EXPORT_2_WAL_ENABLED` | `metrics.export[2].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Third metrics destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_METRICS_EXPORT_2_WAL_MAX_SEGMENT_AGE` | `metrics.export[2].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Third metrics destination: disk records older than this are dropped as expired. |
| `COLLECTOR_METRICS_EXPORT_2_ENABLE_HTTP2` | `metrics.export[2].enable-http2` | signal/shared value | true or false | Third metrics destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_ON_HTTP_429` | `metrics.export[2].retry-on-http-429` | signal/shared value | true or false | Third metrics destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_MAX_RETRIES` | `metrics.export[2].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Third metrics destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_METRICS_EXPORT_3_NAME` | `metrics.export[3].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Fourth metrics destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_METRICS_EXPORT_3_QUEUE_MAX_ITEMS` | `metrics.export[3].queue-max-items` | signal/shared value | integer 1 to 16384 | Fourth metrics destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_METRICS_EXPORT_3_QUEUE_DRAIN_TIMEOUT` | `metrics.export[3].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Fourth metrics destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_METRICS_EXPORT_3_QUEUE_BLOCK_ON_OVERFLOW` | `metrics.export[3].queue-block-on-overflow` | signal/shared value | true or false | Fourth metrics destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_METRICS_EXPORT_3_WAL_ENABLED` | `metrics.export[3].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Fourth metrics destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_METRICS_EXPORT_3_WAL_MAX_SEGMENT_AGE` | `metrics.export[3].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Fourth metrics destination: disk records older than this are dropped as expired. |
| `COLLECTOR_METRICS_EXPORT_3_ENABLE_HTTP2` | `metrics.export[3].enable-http2` | signal/shared value | true or false | Fourth metrics destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_ON_HTTP_429` | `metrics.export[3].retry-on-http-429` | signal/shared value | true or false | Fourth metrics destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_MAX_RETRIES` | `metrics.export[3].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Fourth metrics destination: total HTTP attempts of one batch (Alloy max_retries). |

## Settings

### Delivery reliability settings

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_EXPORT_RETRY_ENABLED` | `export.retry-enabled` | true | true or false | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_INITIAL_INTERVAL` | `export.retry-initial-interval` | per signal | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_MAX_INTERVAL` | `export.retry-max-interval` | per signal | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_MAX_ELAPSED_TIME` | `export.retry-max-elapsed-time` | per signal | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_SENDERS` | `export.senders` | per signal | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_ENABLED` | `logs.retry-enabled` | true | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_INITIAL_INTERVAL` | `logs.retry-initial-interval` | 500ms | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_INTERVAL` | `logs.retry-max-interval` | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_ELAPSED_TIME` | `logs.retry-max-elapsed-time` | 0s | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_SENDERS` | `logs.senders` | 1 | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_ENABLED` | `logs.export[0].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_INITIAL_INTERVAL` | `logs.export[0].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_MAX_INTERVAL` | `logs.export[0].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_MAX_ELAPSED_TIME` | `logs.export[0].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_SENDERS` | `logs.export[0].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_ENABLED` | `logs.export[1].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_INITIAL_INTERVAL` | `logs.export[1].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_MAX_INTERVAL` | `logs.export[1].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_MAX_ELAPSED_TIME` | `logs.export[1].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_SENDERS` | `logs.export[1].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_ENABLED` | `logs.export[2].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_INITIAL_INTERVAL` | `logs.export[2].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_MAX_INTERVAL` | `logs.export[2].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_MAX_ELAPSED_TIME` | `logs.export[2].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_SENDERS` | `logs.export[2].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_ENABLED` | `logs.export[3].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_INITIAL_INTERVAL` | `logs.export[3].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_MAX_INTERVAL` | `logs.export[3].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_MAX_ELAPSED_TIME` | `logs.export[3].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_SENDERS` | `logs.export[3].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_ENABLED` | `traces.retry-enabled` | true | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_INITIAL_INTERVAL` | `traces.retry-initial-interval` | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_MAX_INTERVAL` | `traces.retry-max-interval` | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_MAX_ELAPSED_TIME` | `traces.retry-max-elapsed-time` | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_SENDERS` | `traces.senders` | 10 | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_ENABLED` | `traces.export[0].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_INITIAL_INTERVAL` | `traces.export[0].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_MAX_INTERVAL` | `traces.export[0].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_MAX_ELAPSED_TIME` | `traces.export[0].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_SENDERS` | `traces.export[0].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_ENABLED` | `traces.export[1].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_INITIAL_INTERVAL` | `traces.export[1].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_MAX_INTERVAL` | `traces.export[1].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_MAX_ELAPSED_TIME` | `traces.export[1].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_SENDERS` | `traces.export[1].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_ENABLED` | `traces.export[2].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_INITIAL_INTERVAL` | `traces.export[2].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_MAX_INTERVAL` | `traces.export[2].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_MAX_ELAPSED_TIME` | `traces.export[2].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_SENDERS` | `traces.export[2].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_ENABLED` | `traces.export[3].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_INITIAL_INTERVAL` | `traces.export[3].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_MAX_INTERVAL` | `traces.export[3].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_MAX_ELAPSED_TIME` | `traces.export[3].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_SENDERS` | `traces.export[3].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_ENABLED` | `metrics.retry-enabled` | true | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_INITIAL_INTERVAL` | `metrics.retry-initial-interval` | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_MAX_INTERVAL` | `metrics.retry-max-interval` | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_MAX_ELAPSED_TIME` | `metrics.retry-max-elapsed-time` | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_SENDERS` | `metrics.senders` | 4 | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_ENABLED` | `metrics.export[0].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_INITIAL_INTERVAL` | `metrics.export[0].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_MAX_INTERVAL` | `metrics.export[0].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_MAX_ELAPSED_TIME` | `metrics.export[0].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_SENDERS` | `metrics.export[0].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_ENABLED` | `metrics.export[1].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_INITIAL_INTERVAL` | `metrics.export[1].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_MAX_INTERVAL` | `metrics.export[1].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_MAX_ELAPSED_TIME` | `metrics.export[1].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_SENDERS` | `metrics.export[1].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_ENABLED` | `metrics.export[2].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_INITIAL_INTERVAL` | `metrics.export[2].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_MAX_INTERVAL` | `metrics.export[2].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_MAX_ELAPSED_TIME` | `metrics.export[2].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_SENDERS` | `metrics.export[2].senders` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_ENABLED` | `metrics.export[3].retry-enabled` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_INITIAL_INTERVAL` | `metrics.export[3].retry-initial-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_MAX_INTERVAL` | `metrics.export[3].retry-max-interval` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_MAX_ELAPSED_TIME` | `metrics.export[3].retry-max-elapsed-time` | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_SENDERS` | `metrics.export[3].senders` | fallback/default | configured destination value | Delivery setting. |

Retry settings use destination to signal to shared fallback. Durations use units such as 5s; RETRY_MAX_ELAPSED_TIME=0s leaves RETRY_MAX_RETRIES as the only bound (both cannot be unbounded).


`/metrics` on the health port serves Prometheus text format 0.0.4 when
`COLLECTOR_SELF_METRICS_ENABLED=true`. Every scraped sample, including build, Go runtime,
process, and detailed exporter delivery metrics, has a `cluster` label from `COLLECTOR_CLUSTER_NAME`.
Self-metric data points exported over OTLP carry the same attribute for Mimir. The metrics signal also
exports resource requests, pod phases, last termination reasons, and Deployment and StatefulSet
replica families.

The endpoint is GET-only for metrics and returns fixed Prometheus names under the
`log_sentinel_collector_` prefix: delivery counters, queue size, cycle duration, cycle results,
trace and log counts, and `build_info`. Go and process families keep their usual names on
`/metrics`. Operation labels use the documented signal, destination, reason and result values.
Each metric family has a Prometheus `# TYPE` line. Gauges, including
`cycle_duration_seconds`, preserve fractional values. `/livez` and `/readyz` remain the health
endpoints.

OTLP metric points carry their export timestamp. Cumulative points also carry the collector
process start timestamp, so OTLP backends do not treat them as samples from the Unix epoch.

The self-metric names are:

| Metric | Fixed labels or meaning |
| --- | --- |
| `items_sent_total` | `signal`, `destination` |
| `items_dropped_total` | `signal`, `destination`, `reason` |
| `export_requests_total` | `signal`, `destination`, `result` |
| `last_success_timestamp_seconds` | `signal`, `destination` |
| `queue_items` | `signal`, `destination` |
| `cycle_duration_seconds` | Last cycle duration |
| `cycles_total` | `result` |
| `trace_spans_received_total` | `result` |
| `trace_spans_repaired_total` | `reason="invalid_parent"` counts spans forwarded as roots after parent ID repair |
| `trace_spans_sampled_out_total` | Sampled-out spans |
| `log_lines_total` | `result` is `sent`, `filtered` or `dropped` |
| `build_info` | `version` is the release tag or `dev` |

The workload metrics are `kube_pod_container_resource_requests` (CPU and memory request),
`kube_pod_status_phase`, `kube_pod_container_status_last_terminated_reason`,
`kube_deployment_spec_replicas`, `kube_deployment_status_replicas_available`,
`kube_statefulset_replicas`, and `kube_statefulset_status_replicas_ready`. Their labels and
closed value sets follow the kube-state-metrics names described in the signal documentation.

Names follow one pattern, `COLLECTOR_<GROUP>_<PROPERTY>`, like the environment variables of Spring
Boot. The property is how the same setting is written there. There is no configuration file.

- `_ENABLED` turns a feature on: `true` or `false`.
- A duration has a unit (`30s`, `5m`, `1h`) and so has a size (`512KB`, `4MB`).
- `_FILE` is the path of a file, and `_NAMESPACES` a list separated by commas.
- A setting of a feature that is off is an error, because it would have no effect. An unknown
  `COLLECTOR_*` name stops startup; Kubernetes Service-link names are ignored.

### Cluster and Kubernetes

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_CLUSTER_NAME` | `cluster.name` | required | Kubernetes name | Registered cluster. |
| `COLLECTOR_KUBERNETES_NAMESPACES` | `kubernetes.namespaces` | required | 1 to 1,000 Kubernetes names | Comma-separated monitored namespaces. |
| `COLLECTOR_KUBERNETES_URL` | `kubernetes.url` | `https://kubernetes.default.svc` | HTTP or HTTPS URL | Kubernetes API base URL. |
| `COLLECTOR_KUBERNETES_TOKEN_FILE` | `kubernetes.token-file` | in-cluster token | File path | Kubernetes bearer token. |
| `COLLECTOR_KUBERNETES_CA_FILE` | `kubernetes.ca-file` | in-cluster CA | File path | Kubernetes API CA. |
| `COLLECTOR_KUBERNETES_DISCOVERY_MODE` | `kubernetes.discovery-mode` | `watch` | `watch`, `poll` | `watch`: list, then watch from the list's resource version, like Alloy's `discovery.kubernetes`; `poll`: list every metrics interval. |
| `COLLECTOR_KUBERNETES_DISCOVERY_UPDATE_INTERVAL` | `kubernetes.discovery-update-interval` | `5s` | `1s` to `1m` | Longest wait before a changed pod reaches logs and traces (Alloy's publication interval). |
| `COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL` | `kubernetes.discovery-resync-interval` | `0s` | `0s`, or the update interval to `24h` | List every watched source again this often; `0s` never does, like Alloy. |
| `COLLECTOR_KUBERNETES_WATCH_MAX_STREAMS` | `kubernetes.watch-max-streams` | `128` | `1` to `1024` | Watches open at once, pods first; the other sources are listed every metrics interval. |
| `COLLECTOR_KUBERNETES_WATCH_TIMEOUT` | `kubernetes.watch-timeout` | `5m` | `5s` to `30m` | Server timeout of one watch; it is then resumed from its last resource version. |
| `COLLECTOR_KUBERNETES_WATCH_MAX_EVENT_SIZE` | `kubernetes.watch-max-event-size` | `1MB` | `4KB` to `16MB` | Largest watch event; a larger one ends the watch and the source is listed again. |
| `COLLECTOR_KUBERNETES_WATCH_MAX_BUFFER_SIZE` | `kubernetes.watch-max-buffer-size` | `4MB` | `4KB` to `64MB`, at least the event size | Watch events being read, over every stream together. |
| `COLLECTOR_KUBERNETES_LIST_CONCURRENCY` | `kubernetes.list-concurrency` | `8` | `1` to `32` | Lists running at once. |
| `COLLECTOR_KUBERNETES_DISCOVERY_MAX_CACHE_SIZE` | `kubernetes.discovery-max-cache-size` | `16MB` | `1MB` to `256MB` | Kept projection of every discovered object together. |
| `COLLECTOR_KUBERNETES_INVENTORY_MAX_AGE` | `kubernetes.inventory-max-age` | `5m` | `10s` to `1h` | How long a namespace's pods identify trace addresses after the last confirmation from the API. |
| `COLLECTOR_KUBERNETES_LABEL_SELECTOR` | `kubernetes.label-selector` | none | Up to 16 `key=value`, `key==value`, `key!=value` terms | Server-side selector for pods only. |
| `COLLECTOR_KUBERNETES_FIELD_SELECTOR` | `kubernetes.field-selector` | none | Terms on `metadata.name`, `spec.nodeName`, `status.phase` | Server-side field selector for pods only. |

### Metrics

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_METRICS_ENABLED` | `metrics.enabled` | `true` | `true`, `false` | Read and send container metrics. |
| `COLLECTOR_METRICS_EXPORT_URL` | `metrics.export-url` | none | HTTP or HTTPS URL | OTLP/HTTP metrics endpoint. |
| `COLLECTOR_METRICS_INTERVAL` | `metrics.interval` | `60s` | `15s` to `5m` | Time between collection cycles. |
| `COLLECTOR_METRICS_MAX_OBJECTS` | `metrics.max-objects` | `10000` | `1` to `100000` | Object, event ID and resource limit. |
| `COLLECTOR_SELF_METRICS_ENABLED` | `self.metrics.enabled` | `true` | `true`, `false` | Expose fixed-word collector metrics and include them in metrics export. |
| `COLLECTOR_METRICS_KUBE_STATE_ENABLED` | `metrics.kube-state-enabled` | `true` | `true`, `false` | Send the kube-state-metrics families, which need no metrics-server. |
| `COLLECTOR_METRICS_KUBE_STATE_RESOURCES` | `metrics.kube-state-resources` | `pods,deployments,statefulsets` | Each once: `pods`, `deployments`, `statefulsets`, `daemonsets`, `replicasets`, `jobs`, `cronjobs`, `horizontalpodautoscalers`, `poddisruptionbudgets`, `persistentvolumeclaims`, `services`, `endpointslices`, `resourcequotas`, `deploymentconfigs` | Resources the state families come from; each needs `list` and `watch` RBAC. |
| `COLLECTOR_METRICS_USAGE_ENABLED` | `metrics.usage-enabled` | `true` | `true`, `false` | Read container CPU and memory from metrics-server. |
| `COLLECTOR_METRICS_USAGE_SOURCE` | `metrics.usage-source` | `metrics-server` | `metrics-server` | Source of container usage. |
| `COLLECTOR_SELF_METRICS_INTERVAL` | `self.metrics-interval` | `60s` | `5s` to `1h` | How often the self metrics are sent, independently of the cycle (Alloy's scrape interval). |

### Logs

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_LOGS_ENABLED` | `logs.enabled` | `false` | `true`, `false` | Read and send container logs. |
| `COLLECTOR_LOGS_EXPORT_URL` | `logs.export-url` | none | HTTP or HTTPS URL | OTLP/HTTP logs endpoint. |
| `COLLECTOR_LOGS_NAMESPACES` | `logs.namespaces` | all monitored | Non-empty monitored subset | Namespaces whose logs are read. |
| `COLLECTOR_LOGS_MAX_SIZE` | `logs.max-size` | `1MB` | `256KB` to `64MB` | One log batch, as encoded JSON. |
| `COLLECTOR_LOGS_MAX_STREAMS` | `logs.max-streams` | `500` | `1` to `5000` | Open follow streams; above it, containers take turns. |
| `COLLECTOR_LOGS_BUFFER_MAX_SIZE` | `logs.buffer-max-size` | `8MB` | `1MB` to `256MB` | Log text waiting for the batcher; when full, the readers wait. |
| `COLLECTOR_LOGS_TAIL_FROM_END` | `logs.tail-from-end` | `false` | `true`, `false` | Without a saved position, start at the end of a log instead of its beginning. |
| `COLLECTOR_LOGS_STREAM_MAX_AGE` | `logs.stream-max-age` | `1h` | `1m` to `24h` | A follow stream is reopened after this time. |
| `COLLECTOR_LOGS_DRAIN_TIMEOUT` | `logs.drain-timeout` | `2m` | `1s` to `1h` | At shutdown, time to deliver what was read and save the positions. |
| `COLLECTOR_LOGS_POSITIONS_DIRECTORY` | `logs.positions-directory` | none (memory only) | Absolute path | Directory of `positions.json`, kept across restarts. |
| `COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL` | `logs.positions-sync-interval` | `10s` | `1s` to `1h` | How often the positions file is written; needs the directory. |
| `COLLECTOR_LOGS_MULTILINE_MODE` | `logs.multiline-mode` | `auto` | `auto`, `firstline`, `off` | How lines are joined into records. |
| `COLLECTOR_LOGS_MULTILINE_FIRSTLINE` | `logs.multiline-firstline` | none | RE2 expression, at most 1024 bytes; only with `firstline` | A line that starts a record. |
| `COLLECTOR_LOGS_MULTILINE_MAX_LINES` | `logs.multiline-max-lines` | `128` | `1` to `10000` | Lines in one record. |
| `COLLECTOR_LOGS_MULTILINE_MAX_WAIT` | `logs.multiline-max-wait` | `3s` | `1s` to `1m` | A record is sent this long after its last line. |
| `COLLECTOR_LOGS_REQUEST_QPS` | `logs.request-qps` | `5` | `1` to `1000` | Log requests started per second. |
| `COLLECTOR_LOGS_REQUEST_BURST` | `logs.request-burst` | `10` | `1` to `1000` | Log requests started at once. |
| `COLLECTOR_LOGS_ROTATION_DETECTION` | `logs.rotation-detection` | `auto` | `auto`, `always`, `disabled` | Reopen silent streams automatically before Kubernetes 1.29 or while the version is unknown. |
| `COLLECTOR_LOGS_EXCLUDE_CONTAINERS` | `logs.exclude-containers` | none | At most 50 names or prefixes ending in `*` | Containers whose logs are not read. |
| `COLLECTOR_LOGS_EXCLUDE_PODS` | `logs.exclude-pods` | none | At most 50 names or prefixes ending in `*` | Pods whose logs are not read. |
| `COLLECTOR_LOGS_MIN_LEVEL` | `logs.min-level` | none | `trace`, `debug`, `info`, `warn`, `error`, `fatal` | Drop known severities below this level after extraction. |

### Traces

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_TRACES_ENABLED` | `traces.enabled` | `false` | `true`, `false` | Receive traces from pods. |
| `COLLECTOR_TRACES_EXPORT_URL` | `traces.export-url` | none | HTTP or HTTPS URL | OTLP/HTTP traces endpoint. |
| `COLLECTOR_TRACES_NAMESPACES` | `traces.namespaces` | all monitored | Non-empty monitored subset | Namespaces allowed to send traces. |
| `COLLECTOR_TRACES_PORT` | `traces.port` | `4318` | `1024` to `65535` | Local OTLP/HTTP trace receiver port. |
| `COLLECTOR_TRACES_GRPC_PORT` | `traces.grpc-port` | `4317` | `0` or `1024` to `65535`, different from other ports | Local OTLP/gRPC receiver port; `0` disables it. |
| `COLLECTOR_TRACES_TOKEN_FILE` | `traces.token-file` | none | File path | Bearer token required by HTTP and gRPC trace requests. |
| `COLLECTOR_TRACES_SAMPLING_PERCENT` | `traces.sampling-percent` | `100` | `0` to `100`, at most two decimals | Deterministic head sampling percentage by trace ID. |
| `COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE` | `traces.http-max-request-body-size` | `20MB` | `1KB` to `64MB` | Largest OTLP/HTTP body, received and again after decompression (Alloy `max_request_body_size`). |
| `COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE` | `traces.grpc-max-recv-msg-size` | `4MB` | `1KB` to `64MB` | Largest OTLP/gRPC message, received and again after decompression (Alloy `max_recv_msg_size`). |
| `COLLECTOR_TRACES_MAX_CONCURRENT_REQUESTS` | `traces.max-concurrent-requests` | `3` | `1` to `64` | Requests read and decoded at the same time; more get 503 or `UNAVAILABLE`. |
| `COLLECTOR_TRACES_MAX_CONNECTIONS` | `traces.max-connections` | `512` | `1` to `4096` | Open connections across both ports. |
| `COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST` | `traces.max-spans-per-request` | `20000` | `1` to `1000000` | Spans in one request, valid or not; more answer 413 or `RESOURCE_EXHAUSTED`. |
| `COLLECTOR_TRACES_MAX_RESOURCE_GROUPS` | `traces.max-resource-groups` | `256` | `1` to `4096` | Service and version pairs in one request; spans of further ones are rejected in a partial success. |
| `COLLECTOR_TRACES_MAX_PENDING_SPANS` | `traces.max-pending-spans` | `40000` | at least `COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST`, up to `1000000` | Decoded spans waiting for admission or in a batch; more get 503 or `UNAVAILABLE`. |
| `COLLECTOR_TRACES_GRPC_MAX_CONCURRENT_STREAMS` | `traces.grpc-max-concurrent-streams` | `32` | `1` to `1000` | HTTP/2 streams per gRPC connection. |
| `COLLECTOR_TRACES_HTTP_IDLE_TIMEOUT` | `traces.http-idle-timeout` | `1m` | `1s` to `24h` | Idle keep-alive connection lifetime on the HTTP port. |
| `COLLECTOR_TRACES_HTTP_READ_HEADER_TIMEOUT` | `traces.http-read-header-timeout` | `1m` | `1s` to `10m` | Time to read the request headers, on both ports. |
| `COLLECTOR_TRACES_HTTP_READ_TIMEOUT` | `traces.http-read-timeout` | `15s` | `1s` to `10m` | Time to read a request; per stream on gRPC. |
| `COLLECTOR_TRACES_HTTP_WRITE_TIMEOUT` | `traces.http-write-timeout` | `30s` | `1s` to `10m` | Time to answer a request; per stream on gRPC. |
| `COLLECTOR_TRACES_GRPC_KEEPALIVE_TIME` | `traces.grpc-keepalive-time` | `2h` | `1s` to `24h` | Idle time on a gRPC connection before the collector sends an HTTP/2 ping. |
| `COLLECTOR_TRACES_GRPC_KEEPALIVE_TIMEOUT` | `traces.grpc-keepalive-timeout` | `20s` | `1s` to `10m` | Time to wait for the ping answer before closing the connection. |
| `COLLECTOR_TRACES_GRPC_MAX_CONNECTION_IDLE` | `traces.grpc-max-connection-idle` | `1h` | `1s` to `24h` | Idle gRPC connection lifetime (Alloy: no limit). |
| `COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS` | `traces.http-compression-algorithms` | `identity,gzip,zlib,deflate` | Comma-separated subset of these | Accepted `Content-Encoding` values; `zstd`, `snappy` and `lz4` are refused. |
| `COLLECTOR_TRACES_HTTP_TLS_CERTIFICATE_FILE` | `traces.http-tls-certificate-file` | none | PEM file, with the key file | Serve HTTPS on the HTTP port. |
| `COLLECTOR_TRACES_HTTP_TLS_KEY_FILE` | `traces.http-tls-key-file` | none | PEM file | Key of the HTTP certificate. |
| `COLLECTOR_TRACES_HTTP_TLS_CLIENT_CA_FILE` | `traces.http-tls-client-ca-file` | none | PEM file, with a certificate | Require client certificates signed by these roots (mTLS). |
| `COLLECTOR_TRACES_GRPC_TLS_CERTIFICATE_FILE` | `traces.grpc-tls-certificate-file` | none | PEM file, with the key file | Serve gRPC over TLS (HTTP/2 by ALPN). |
| `COLLECTOR_TRACES_GRPC_TLS_KEY_FILE` | `traces.grpc-tls-key-file` | none | PEM file | Key of the gRPC certificate. |
| `COLLECTOR_TRACES_GRPC_TLS_CLIENT_CA_FILE` | `traces.grpc-tls-client-ca-file` | none | PEM file, with a certificate | Require gRPC client certificates signed by these roots (mTLS). |
| `COLLECTOR_TRACES_TLS_MIN_VERSION` | `traces.tls-min-version` | `1.2` | `1.2`, `1.3` | Lowest TLS version of both ports. |
| `COLLECTOR_TRACES_TLS_RELOAD_INTERVAL` | `traces.tls-reload-interval` | `0s` | `0s` to `24h`, needs a certificate | Read the TLS files again at most this often; `0s` reads them once. |
| `COLLECTOR_TRACES_BATCH_ENABLED` | `traces.batch-enabled` | `false` | `true`, `false` | Combine the spans of several requests before sending, like `otelcol.processor.batch`. |
| `COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE` | `traces.batch-send-batch-size` | `2000` | `0` to `1000000` | Spans that make a batch leave; `0` leaves only on the timeout. |
| `COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE` | `traces.batch-send-batch-max-size` | `3000` | `0` or at least the send size | Most spans in one batch; the rest goes to the next. `0` has no maximum. |
| `COLLECTOR_TRACES_BATCH_TIMEOUT` | `traces.batch-timeout` | `200ms` | `0s` to `1m` | Longest wait of a span in a batch; `0s` sends each request at once. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT` | `traces.memory-limiter-limit` | `0MB` (off) | Whole `MB` | Heap limit (Alloy `limit`); refuse trace requests above it minus the spike limit. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT` | `traces.memory-limiter-spike-limit` | 20% of the limit | Whole `MB`, below the limit | Headroom between the soft and the hard limit. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE` | `traces.memory-limiter-limit-percentage` | `0` (off) | `0` to `100`, not with the limit | Heap limit as a percentage of the container memory limit (cgroup). |
| `COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE` | `traces.memory-limiter-spike-limit-percentage` | `0` | below the limit percentage | Spike limit as a percentage of the container memory limit. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_CHECK_INTERVAL` | `traces.memory-limiter-check-interval` | `1s` | `10ms` to `1m`, needs a limit | How often the heap is sampled. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_SOFT_LIMITED` | `traces.memory-limiter-min-gc-interval-when-soft-limited` | `10s` | `0s` to `1h`, at most the maximum | Shortest time between forced collections above the soft limit. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_SOFT_LIMITED` | `traces.memory-limiter-max-gc-interval-when-soft-limited` | `30s` | `0s` to `1h` | Longest, after doublings while collections do not help. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_HARD_LIMITED` | `traces.memory-limiter-min-gc-interval-when-hard-limited` | `0s` | `0s` to `1h`, at most the maximum | Shortest time between forced collections above the hard limit. |
| `COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_HARD_LIMITED` | `traces.memory-limiter-max-gc-interval-when-hard-limited` | `30s` | `0s` to `1h` | Longest, after doublings while collections do not help. |

### Health

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_HEALTH_PORT` | `health.port` | `8081` | `1024` to `65535`, different from trace port | Private `/livez` and `/readyz` endpoints. |
| `COLLECTOR_HEALTH_BIND_ADDRESS` | `health.bind-address` | every address | IP address | Address of the health listener, such as `127.0.0.1`. |

The health port is not exposed by a Service. It accepts up to 32 connections, including idle
connections and clients still sending headers, and serves up to eight requests at once. At shutdown
it allows five seconds for responses to finish before closing connections.
Probes accept GET and HEAD. `/readyz` and `/-/ready` return `ok` (200) or `not ready` (503), followed by fixed component details when degraded.
Discovery and the enabled trace receiver must be ready. Log source failures affect readiness only
after two continuous minutes of demand with no open stream or successful open. `/livez` fails when
no cycle, successful or not, finished in three metrics intervals: a failed cycle, such as an
unreachable Kubernetes API, does not restart the pod, because a restart would not fix it.

### Cluster resources

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_RESOURCES_ENABLED` | `resources.enabled` | `false` | `true`, `false` | Send resource state to a central instance. |
| `COLLECTOR_RESOURCES_KINDS` | `resources.kinds` | `all` | One or more supported kinds | Comma-separated resource kinds. |
| `COLLECTOR_RESOURCES_INTERVAL` | `resources.interval` | `5m` | `1m` to `1h` | Time between resource readings. |
| `COLLECTOR_RESOURCES_VOLUME_USAGE_URL` | `resources.volume-usage-url` | none | HTTPS URL | Namespace-scoped PVC usage API. |
| `COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE` | `resources.volume-usage-ca-file` | OpenShift service CA | File path | CA for the usage URL. |

### Export (shared by the three signals)

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_EXPORT_AUTHORIZATION_FILE` | `export.authorization-file` | none | File path | Complete `Authorization` value. |
| `COLLECTOR_EXPORT_CA_FILE` | `export.ca-file` | none | File path | Additional private CA bundle. |
| `COLLECTOR_EXPORT_TENANT` | `export.tenant` | none | At most 256 printable ASCII characters | Mimir `X-Scope-OrgID` value. |
| `COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE` | `logs.export.authorization-file` | shared value | File path | Logs-only `Authorization` value; overrides the shared file. |
| `COLLECTOR_TRACES_EXPORT_AUTHORIZATION_FILE` | `traces.export.authorization-file` | shared value | File path | Traces-only `Authorization` value; overrides the shared file. |
| `COLLECTOR_METRICS_EXPORT_AUTHORIZATION_FILE` | `metrics.export.authorization-file` | shared value | File path | Metrics-only `Authorization` value; overrides the shared file. |
| `COLLECTOR_LOGS_EXPORT_TENANT` | `logs.export.tenant` | shared value | At most 256 printable ASCII characters | Logs-only Mimir tenant; overrides the shared value. |
| `COLLECTOR_TRACES_EXPORT_TENANT` | `traces.export.tenant` | shared value | At most 256 printable ASCII characters | Traces-only Mimir tenant; overrides the shared value. |
| `COLLECTOR_METRICS_EXPORT_TENANT` | `metrics.export.tenant` | shared value | At most 256 printable ASCII characters | Metrics-only Mimir tenant; overrides the shared value. |
| `COLLECTOR_EXPORT_ALLOW_EXTERNAL` | `export.allow-external` | `false` | `true`, `false` | Allow public destinations, only with HTTPS. |
| `COLLECTOR_EXPORT_QUEUE_DIRECTORY` | `export.queue-directory` | none | Directory path | Optional persistent queue root. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY` | `logs.export.queue-directory` | shared value | Directory path | Logs persistent queue root. |
| `COLLECTOR_TRACES_EXPORT_QUEUE_DIRECTORY` | `traces.export.queue-directory` | shared value | Directory path | Traces persistent queue root. |
| `COLLECTOR_METRICS_EXPORT_QUEUE_DIRECTORY` | `metrics.export.queue-directory` | shared value | Directory path | Metrics persistent queue root. |

Indexed fan-out settings use indexes 0 through 3. Each of the following names is a documented
destination setting; authorization and tenant values fall back to the signal and then shared value,
while CA falls back to the shared CA:

Every destination sub-setting below is accepted as `COLLECTOR_<SIGNAL>_EXPORT_<N>_<NAME>`, with the
`COLLECTOR_<SIGNAL>_EXPORT_<NAME>` and `COLLECTOR_EXPORT_<NAME>` fallbacks; the first value set wins.
Client certificate and key must be supplied together. Header files contain at most 16 `Name: value`
lines and 8 KiB; control characters and forwarding, framing, authentication and tenant headers are
refused. Gzip requests carry `Content-Encoding: gzip`.

| Name | Default | Allowed values/range | Meaning |
| --- | --- | --- | --- |
| `AUTHORIZATION_FILE` | none | file path, at most 64 KiB | Authorization header value. |
| `TENANT` | none | printable ASCII, at most 256 characters | `X-Scope-OrgID`. |
| `CA_FILE` | system roots | PEM file, at most 64 KiB | Additional server CA bundle. |
| `CLIENT_CERTIFICATE_FILE` + `CLIENT_KEY_FILE` | none | PEM files, each at most 64 KiB; both or neither | Mutual TLS client identity. |
| `HEADERS_FILE` | none | up to 16 `Name: value` lines, 8 KiB total | Additional safe request headers. |
| `TIMEOUT` | `10s` logs, `30s` traces and metrics | duration from `1s` to `60s` | Per-attempt timeout. |
| `RETRY_ENABLED` | `true` | `true` or `false` | Retry 429, 5xx (logs) or 502/503/504 (traces, metrics) and connection errors. |
| `RETRY_INITIAL_INTERVAL` | `500ms` logs, `5s` traces and metrics | duration from `500ms` to `1m` | Initial backoff interval. |
| `RETRY_MAX_INTERVAL` | `5m` logs, `30s` traces and metrics | initial interval to `5m` | Backoff cap; Retry-After is capped here. |
| `RETRY_MAX_ELAPSED_TIME` | `0s` logs, `5m` traces and metrics | `0s` or up to `24h` | Maximum retry time; `0s` means only `RETRY_MAX_RETRIES` bounds the attempts. |
| `COMPRESSION` | `gzip` | `none` or `gzip` | Body encoding; gzip sets `Content-Encoding: gzip`. |
| `QUEUE_MAX_SIZE` | `10MB` logs, `4MB` traces and metrics | `256KB` to `1GB`, at least 64KB per sender | Bytes retained by this destination, in memory or on disk. |
| `SENDERS` | `1` logs, `10` traces, `4` metrics | integer `1` to `16` | Shards, each with one ordered worker; a stream stays on one shard. |
| `ALLOW_EXTERNAL` | `false` | `true` or `false` | Allow HTTPS public destinations. |

The concrete sub-setting names are:

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_LOGS_EXPORT_CA_FILE` | `logs.export.ca-file` | shared value | File path | Logs CA bundle. |
| `COLLECTOR_TRACES_EXPORT_CA_FILE` | `traces.export.ca-file` | shared value | File path | Traces CA bundle. |
| `COLLECTOR_METRICS_EXPORT_CA_FILE` | `metrics.export.ca-file` | shared value | File path | Metrics CA bundle. |

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_EXPORT_CLIENT_CERTIFICATE_FILE` | `export.client-certificate-file` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_EXPORT_CLIENT_KEY_FILE` | `export.client-key-file` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_EXPORT_HEADERS_FILE` | `export.headers-file` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_EXPORT_TIMEOUT` | `export.timeout` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_EXPORT_COMPRESSION` | `export.compression` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_EXPORT_QUEUE_MAX_SIZE` | `export.queue-max-size` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_LOGS_EXPORT_CLIENT_CERTIFICATE_FILE` | `logs.export.client-certificate-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_CLIENT_KEY_FILE` | `logs.export.client-key-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_HEADERS_FILE` | `logs.export.headers-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_TIMEOUT` | `logs.export.timeout` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_COMPRESSION` | `logs.export.compression` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_MAX_SIZE` | `logs.export.queue-max-size` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_ALLOW_EXTERNAL` | `logs.export.allow-external` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_0_CLIENT_CERTIFICATE_FILE` | `logs.export[0].client-certificate-file` | fallback/default | See per-destination table | Destination 0 client-certificate-file. |
| `COLLECTOR_LOGS_EXPORT_0_CLIENT_KEY_FILE` | `logs.export[0].client-key-file` | fallback/default | See per-destination table | Destination 0 client-key-file. |
| `COLLECTOR_LOGS_EXPORT_0_HEADERS_FILE` | `logs.export[0].headers-file` | fallback/default | See per-destination table | Destination 0 headers-file. |
| `COLLECTOR_LOGS_EXPORT_0_TIMEOUT` | `logs.export[0].timeout` | fallback/default | See per-destination table | Destination 0 timeout. |
| `COLLECTOR_LOGS_EXPORT_0_COMPRESSION` | `logs.export[0].compression` | fallback/default | See per-destination table | Destination 0 compression. |
| `COLLECTOR_LOGS_EXPORT_0_QUEUE_MAX_SIZE` | `logs.export[0].queue-max-size` | fallback/default | See per-destination table | Destination 0 queue-max-size. |
| `COLLECTOR_LOGS_EXPORT_0_ALLOW_EXTERNAL` | `logs.export[0].allow-external` | fallback/default | See per-destination table | Destination 0 allow-external. |
| `COLLECTOR_LOGS_EXPORT_1_CLIENT_CERTIFICATE_FILE` | `logs.export[1].client-certificate-file` | fallback/default | See per-destination table | Destination 1 client-certificate-file. |
| `COLLECTOR_LOGS_EXPORT_1_CLIENT_KEY_FILE` | `logs.export[1].client-key-file` | fallback/default | See per-destination table | Destination 1 client-key-file. |
| `COLLECTOR_LOGS_EXPORT_1_HEADERS_FILE` | `logs.export[1].headers-file` | fallback/default | See per-destination table | Destination 1 headers-file. |
| `COLLECTOR_LOGS_EXPORT_1_TIMEOUT` | `logs.export[1].timeout` | fallback/default | See per-destination table | Destination 1 timeout. |
| `COLLECTOR_LOGS_EXPORT_1_COMPRESSION` | `logs.export[1].compression` | fallback/default | See per-destination table | Destination 1 compression. |
| `COLLECTOR_LOGS_EXPORT_1_QUEUE_MAX_SIZE` | `logs.export[1].queue-max-size` | fallback/default | See per-destination table | Destination 1 queue-max-size. |
| `COLLECTOR_LOGS_EXPORT_1_ALLOW_EXTERNAL` | `logs.export[1].allow-external` | fallback/default | See per-destination table | Destination 1 allow-external. |
| `COLLECTOR_LOGS_EXPORT_2_CLIENT_CERTIFICATE_FILE` | `logs.export[2].client-certificate-file` | fallback/default | See per-destination table | Destination 2 client-certificate-file. |
| `COLLECTOR_LOGS_EXPORT_2_CLIENT_KEY_FILE` | `logs.export[2].client-key-file` | fallback/default | See per-destination table | Destination 2 client-key-file. |
| `COLLECTOR_LOGS_EXPORT_2_HEADERS_FILE` | `logs.export[2].headers-file` | fallback/default | See per-destination table | Destination 2 headers-file. |
| `COLLECTOR_LOGS_EXPORT_2_TIMEOUT` | `logs.export[2].timeout` | fallback/default | See per-destination table | Destination 2 timeout. |
| `COLLECTOR_LOGS_EXPORT_2_COMPRESSION` | `logs.export[2].compression` | fallback/default | See per-destination table | Destination 2 compression. |
| `COLLECTOR_LOGS_EXPORT_2_QUEUE_MAX_SIZE` | `logs.export[2].queue-max-size` | fallback/default | See per-destination table | Destination 2 queue-max-size. |
| `COLLECTOR_LOGS_EXPORT_2_ALLOW_EXTERNAL` | `logs.export[2].allow-external` | fallback/default | See per-destination table | Destination 2 allow-external. |
| `COLLECTOR_LOGS_EXPORT_3_CLIENT_CERTIFICATE_FILE` | `logs.export[3].client-certificate-file` | fallback/default | See per-destination table | Destination 3 client-certificate-file. |
| `COLLECTOR_LOGS_EXPORT_3_CLIENT_KEY_FILE` | `logs.export[3].client-key-file` | fallback/default | See per-destination table | Destination 3 client-key-file. |
| `COLLECTOR_LOGS_EXPORT_3_HEADERS_FILE` | `logs.export[3].headers-file` | fallback/default | See per-destination table | Destination 3 headers-file. |
| `COLLECTOR_LOGS_EXPORT_3_TIMEOUT` | `logs.export[3].timeout` | fallback/default | See per-destination table | Destination 3 timeout. |
| `COLLECTOR_LOGS_EXPORT_3_COMPRESSION` | `logs.export[3].compression` | fallback/default | See per-destination table | Destination 3 compression. |
| `COLLECTOR_LOGS_EXPORT_3_QUEUE_MAX_SIZE` | `logs.export[3].queue-max-size` | fallback/default | See per-destination table | Destination 3 queue-max-size. |
| `COLLECTOR_LOGS_EXPORT_3_ALLOW_EXTERNAL` | `logs.export[3].allow-external` | fallback/default | See per-destination table | Destination 3 allow-external. |
| `COLLECTOR_TRACES_EXPORT_CLIENT_CERTIFICATE_FILE` | `traces.export.client-certificate-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_CLIENT_KEY_FILE` | `traces.export.client-key-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_HEADERS_FILE` | `traces.export.headers-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_TIMEOUT` | `traces.export.timeout` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_COMPRESSION` | `traces.export.compression` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_QUEUE_MAX_SIZE` | `traces.export.queue-max-size` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_ALLOW_EXTERNAL` | `traces.export.allow-external` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_TRACES_EXPORT_0_CLIENT_CERTIFICATE_FILE` | `traces.export[0].client-certificate-file` | fallback/default | See per-destination table | Destination 0 client-certificate-file. |
| `COLLECTOR_TRACES_EXPORT_0_CLIENT_KEY_FILE` | `traces.export[0].client-key-file` | fallback/default | See per-destination table | Destination 0 client-key-file. |
| `COLLECTOR_TRACES_EXPORT_0_HEADERS_FILE` | `traces.export[0].headers-file` | fallback/default | See per-destination table | Destination 0 headers-file. |
| `COLLECTOR_TRACES_EXPORT_0_TIMEOUT` | `traces.export[0].timeout` | fallback/default | See per-destination table | Destination 0 timeout. |
| `COLLECTOR_TRACES_EXPORT_0_COMPRESSION` | `traces.export[0].compression` | fallback/default | See per-destination table | Destination 0 compression. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_MAX_SIZE` | `traces.export[0].queue-max-size` | fallback/default | See per-destination table | Destination 0 queue-max-size. |
| `COLLECTOR_TRACES_EXPORT_0_ALLOW_EXTERNAL` | `traces.export[0].allow-external` | fallback/default | See per-destination table | Destination 0 allow-external. |
| `COLLECTOR_TRACES_EXPORT_1_CLIENT_CERTIFICATE_FILE` | `traces.export[1].client-certificate-file` | fallback/default | See per-destination table | Destination 1 client-certificate-file. |
| `COLLECTOR_TRACES_EXPORT_1_CLIENT_KEY_FILE` | `traces.export[1].client-key-file` | fallback/default | See per-destination table | Destination 1 client-key-file. |
| `COLLECTOR_TRACES_EXPORT_1_HEADERS_FILE` | `traces.export[1].headers-file` | fallback/default | See per-destination table | Destination 1 headers-file. |
| `COLLECTOR_TRACES_EXPORT_1_TIMEOUT` | `traces.export[1].timeout` | fallback/default | See per-destination table | Destination 1 timeout. |
| `COLLECTOR_TRACES_EXPORT_1_COMPRESSION` | `traces.export[1].compression` | fallback/default | See per-destination table | Destination 1 compression. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_MAX_SIZE` | `traces.export[1].queue-max-size` | fallback/default | See per-destination table | Destination 1 queue-max-size. |
| `COLLECTOR_TRACES_EXPORT_1_ALLOW_EXTERNAL` | `traces.export[1].allow-external` | fallback/default | See per-destination table | Destination 1 allow-external. |
| `COLLECTOR_TRACES_EXPORT_2_CLIENT_CERTIFICATE_FILE` | `traces.export[2].client-certificate-file` | fallback/default | See per-destination table | Destination 2 client-certificate-file. |
| `COLLECTOR_TRACES_EXPORT_2_CLIENT_KEY_FILE` | `traces.export[2].client-key-file` | fallback/default | See per-destination table | Destination 2 client-key-file. |
| `COLLECTOR_TRACES_EXPORT_2_HEADERS_FILE` | `traces.export[2].headers-file` | fallback/default | See per-destination table | Destination 2 headers-file. |
| `COLLECTOR_TRACES_EXPORT_2_TIMEOUT` | `traces.export[2].timeout` | fallback/default | See per-destination table | Destination 2 timeout. |
| `COLLECTOR_TRACES_EXPORT_2_COMPRESSION` | `traces.export[2].compression` | fallback/default | See per-destination table | Destination 2 compression. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_MAX_SIZE` | `traces.export[2].queue-max-size` | fallback/default | See per-destination table | Destination 2 queue-max-size. |
| `COLLECTOR_TRACES_EXPORT_2_ALLOW_EXTERNAL` | `traces.export[2].allow-external` | fallback/default | See per-destination table | Destination 2 allow-external. |
| `COLLECTOR_TRACES_EXPORT_3_CLIENT_CERTIFICATE_FILE` | `traces.export[3].client-certificate-file` | fallback/default | See per-destination table | Destination 3 client-certificate-file. |
| `COLLECTOR_TRACES_EXPORT_3_CLIENT_KEY_FILE` | `traces.export[3].client-key-file` | fallback/default | See per-destination table | Destination 3 client-key-file. |
| `COLLECTOR_TRACES_EXPORT_3_HEADERS_FILE` | `traces.export[3].headers-file` | fallback/default | See per-destination table | Destination 3 headers-file. |
| `COLLECTOR_TRACES_EXPORT_3_TIMEOUT` | `traces.export[3].timeout` | fallback/default | See per-destination table | Destination 3 timeout. |
| `COLLECTOR_TRACES_EXPORT_3_COMPRESSION` | `traces.export[3].compression` | fallback/default | See per-destination table | Destination 3 compression. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_MAX_SIZE` | `traces.export[3].queue-max-size` | fallback/default | See per-destination table | Destination 3 queue-max-size. |
| `COLLECTOR_TRACES_EXPORT_3_ALLOW_EXTERNAL` | `traces.export[3].allow-external` | fallback/default | See per-destination table | Destination 3 allow-external. |
| `COLLECTOR_METRICS_EXPORT_CLIENT_CERTIFICATE_FILE` | `metrics.export.client-certificate-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_CLIENT_KEY_FILE` | `metrics.export.client-key-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_HEADERS_FILE` | `metrics.export.headers-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_TIMEOUT` | `metrics.export.timeout` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_COMPRESSION` | `metrics.export.compression` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_QUEUE_MAX_SIZE` | `metrics.export.queue-max-size` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_ALLOW_EXTERNAL` | `metrics.export.allow-external` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_METRICS_EXPORT_0_CLIENT_CERTIFICATE_FILE` | `metrics.export[0].client-certificate-file` | fallback/default | See per-destination table | Destination 0 client-certificate-file. |
| `COLLECTOR_METRICS_EXPORT_0_CLIENT_KEY_FILE` | `metrics.export[0].client-key-file` | fallback/default | See per-destination table | Destination 0 client-key-file. |
| `COLLECTOR_METRICS_EXPORT_0_HEADERS_FILE` | `metrics.export[0].headers-file` | fallback/default | See per-destination table | Destination 0 headers-file. |
| `COLLECTOR_METRICS_EXPORT_0_TIMEOUT` | `metrics.export[0].timeout` | fallback/default | See per-destination table | Destination 0 timeout. |
| `COLLECTOR_METRICS_EXPORT_0_COMPRESSION` | `metrics.export[0].compression` | fallback/default | See per-destination table | Destination 0 compression. |
| `COLLECTOR_METRICS_EXPORT_0_QUEUE_MAX_SIZE` | `metrics.export[0].queue-max-size` | fallback/default | See per-destination table | Destination 0 queue-max-size. |
| `COLLECTOR_METRICS_EXPORT_0_ALLOW_EXTERNAL` | `metrics.export[0].allow-external` | fallback/default | See per-destination table | Destination 0 allow-external. |
| `COLLECTOR_METRICS_EXPORT_1_CLIENT_CERTIFICATE_FILE` | `metrics.export[1].client-certificate-file` | fallback/default | See per-destination table | Destination 1 client-certificate-file. |
| `COLLECTOR_METRICS_EXPORT_1_CLIENT_KEY_FILE` | `metrics.export[1].client-key-file` | fallback/default | See per-destination table | Destination 1 client-key-file. |
| `COLLECTOR_METRICS_EXPORT_1_HEADERS_FILE` | `metrics.export[1].headers-file` | fallback/default | See per-destination table | Destination 1 headers-file. |
| `COLLECTOR_METRICS_EXPORT_1_TIMEOUT` | `metrics.export[1].timeout` | fallback/default | See per-destination table | Destination 1 timeout. |
| `COLLECTOR_METRICS_EXPORT_1_COMPRESSION` | `metrics.export[1].compression` | fallback/default | See per-destination table | Destination 1 compression. |
| `COLLECTOR_METRICS_EXPORT_1_QUEUE_MAX_SIZE` | `metrics.export[1].queue-max-size` | fallback/default | See per-destination table | Destination 1 queue-max-size. |
| `COLLECTOR_METRICS_EXPORT_1_ALLOW_EXTERNAL` | `metrics.export[1].allow-external` | fallback/default | See per-destination table | Destination 1 allow-external. |
| `COLLECTOR_METRICS_EXPORT_2_CLIENT_CERTIFICATE_FILE` | `metrics.export[2].client-certificate-file` | fallback/default | See per-destination table | Destination 2 client-certificate-file. |
| `COLLECTOR_METRICS_EXPORT_2_CLIENT_KEY_FILE` | `metrics.export[2].client-key-file` | fallback/default | See per-destination table | Destination 2 client-key-file. |
| `COLLECTOR_METRICS_EXPORT_2_HEADERS_FILE` | `metrics.export[2].headers-file` | fallback/default | See per-destination table | Destination 2 headers-file. |
| `COLLECTOR_METRICS_EXPORT_2_TIMEOUT` | `metrics.export[2].timeout` | fallback/default | See per-destination table | Destination 2 timeout. |
| `COLLECTOR_METRICS_EXPORT_2_COMPRESSION` | `metrics.export[2].compression` | fallback/default | See per-destination table | Destination 2 compression. |
| `COLLECTOR_METRICS_EXPORT_2_QUEUE_MAX_SIZE` | `metrics.export[2].queue-max-size` | fallback/default | See per-destination table | Destination 2 queue-max-size. |
| `COLLECTOR_METRICS_EXPORT_2_ALLOW_EXTERNAL` | `metrics.export[2].allow-external` | fallback/default | See per-destination table | Destination 2 allow-external. |
| `COLLECTOR_METRICS_EXPORT_3_CLIENT_CERTIFICATE_FILE` | `metrics.export[3].client-certificate-file` | fallback/default | See per-destination table | Destination 3 client-certificate-file. |
| `COLLECTOR_METRICS_EXPORT_3_CLIENT_KEY_FILE` | `metrics.export[3].client-key-file` | fallback/default | See per-destination table | Destination 3 client-key-file. |
| `COLLECTOR_METRICS_EXPORT_3_HEADERS_FILE` | `metrics.export[3].headers-file` | fallback/default | See per-destination table | Destination 3 headers-file. |
| `COLLECTOR_METRICS_EXPORT_3_TIMEOUT` | `metrics.export[3].timeout` | fallback/default | See per-destination table | Destination 3 timeout. |
| `COLLECTOR_METRICS_EXPORT_3_COMPRESSION` | `metrics.export[3].compression` | fallback/default | See per-destination table | Destination 3 compression. |
| `COLLECTOR_METRICS_EXPORT_3_QUEUE_MAX_SIZE` | `metrics.export[3].queue-max-size` | fallback/default | See per-destination table | Destination 3 queue-max-size. |
| `COLLECTOR_METRICS_EXPORT_3_ALLOW_EXTERNAL` | `metrics.export[3].allow-external` | fallback/default | See per-destination table | Destination 3 allow-external. |

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_LOGS_EXPORT_0_URL` | `logs.export[0].url` | none | HTTP or HTTPS URL | Logs destination 0. |
| `COLLECTOR_LOGS_EXPORT_0_AUTHORIZATION_FILE` | `logs.export[0].authorization-file` | fallback | File path | Logs destination 0 authorization. |
| `COLLECTOR_LOGS_EXPORT_0_TENANT` | `logs.export[0].tenant` | fallback | Printable ASCII | Logs destination 0 tenant. |
| `COLLECTOR_LOGS_EXPORT_0_CA_FILE` | `logs.export[0].ca-file` | fallback | File path | Logs destination 0 CA. |
| `COLLECTOR_LOGS_EXPORT_1_URL` | `logs.export[1].url` | none | HTTP or HTTPS URL | Logs destination 1. |
| `COLLECTOR_LOGS_EXPORT_1_AUTHORIZATION_FILE` | `logs.export[1].authorization-file` | fallback | File path | Logs destination 1 authorization. |
| `COLLECTOR_LOGS_EXPORT_1_TENANT` | `logs.export[1].tenant` | fallback | Printable ASCII | Logs destination 1 tenant. |
| `COLLECTOR_LOGS_EXPORT_1_CA_FILE` | `logs.export[1].ca-file` | fallback | File path | Logs destination 1 CA. |
| `COLLECTOR_LOGS_EXPORT_2_URL` | `logs.export[2].url` | none | HTTP or HTTPS URL | Logs destination 2. |
| `COLLECTOR_LOGS_EXPORT_2_AUTHORIZATION_FILE` | `logs.export[2].authorization-file` | fallback | File path | Logs destination 2 authorization. |
| `COLLECTOR_LOGS_EXPORT_2_TENANT` | `logs.export[2].tenant` | fallback | Printable ASCII | Logs destination 2 tenant. |
| `COLLECTOR_LOGS_EXPORT_2_CA_FILE` | `logs.export[2].ca-file` | fallback | File path | Logs destination 2 CA. |
| `COLLECTOR_LOGS_EXPORT_3_URL` | `logs.export[3].url` | none | HTTP or HTTPS URL | Logs destination 3. |
| `COLLECTOR_LOGS_EXPORT_3_AUTHORIZATION_FILE` | `logs.export[3].authorization-file` | fallback | File path | Logs destination 3 authorization. |
| `COLLECTOR_LOGS_EXPORT_3_TENANT` | `logs.export[3].tenant` | fallback | Printable ASCII | Logs destination 3 tenant. |
| `COLLECTOR_LOGS_EXPORT_3_CA_FILE` | `logs.export[3].ca-file` | fallback | File path | Logs destination 3 CA. |
| `COLLECTOR_TRACES_EXPORT_0_URL` | `traces.export[0].url` | none | HTTP or HTTPS URL | Traces destination 0. |
| `COLLECTOR_TRACES_EXPORT_0_AUTHORIZATION_FILE` | `traces.export[0].authorization-file` | fallback | File path | Traces destination 0 authorization. |
| `COLLECTOR_TRACES_EXPORT_0_TENANT` | `traces.export[0].tenant` | fallback | Printable ASCII | Traces destination 0 tenant. |
| `COLLECTOR_TRACES_EXPORT_0_CA_FILE` | `traces.export[0].ca-file` | fallback | File path | Traces destination 0 CA. |
| `COLLECTOR_TRACES_EXPORT_1_URL` | `traces.export[1].url` | none | HTTP or HTTPS URL | Traces destination 1. |
| `COLLECTOR_TRACES_EXPORT_1_AUTHORIZATION_FILE` | `traces.export[1].authorization-file` | fallback | File path | Traces destination 1 authorization. |
| `COLLECTOR_TRACES_EXPORT_1_TENANT` | `traces.export[1].tenant` | fallback | Printable ASCII | Traces destination 1 tenant. |
| `COLLECTOR_TRACES_EXPORT_1_CA_FILE` | `traces.export[1].ca-file` | fallback | File path | Traces destination 1 CA. |
| `COLLECTOR_TRACES_EXPORT_2_URL` | `traces.export[2].url` | none | HTTP or HTTPS URL | Traces destination 2. |
| `COLLECTOR_TRACES_EXPORT_2_AUTHORIZATION_FILE` | `traces.export[2].authorization-file` | fallback | File path | Traces destination 2 authorization. |
| `COLLECTOR_TRACES_EXPORT_2_TENANT` | `traces.export[2].tenant` | fallback | Printable ASCII | Traces destination 2 tenant. |
| `COLLECTOR_TRACES_EXPORT_2_CA_FILE` | `traces.export[2].ca-file` | fallback | File path | Traces destination 2 CA. |
| `COLLECTOR_TRACES_EXPORT_3_URL` | `traces.export[3].url` | none | HTTP or HTTPS URL | Traces destination 3. |
| `COLLECTOR_TRACES_EXPORT_3_AUTHORIZATION_FILE` | `traces.export[3].authorization-file` | fallback | File path | Traces destination 3 authorization. |
| `COLLECTOR_TRACES_EXPORT_3_TENANT` | `traces.export[3].tenant` | fallback | Printable ASCII | Traces destination 3 tenant. |
| `COLLECTOR_TRACES_EXPORT_3_CA_FILE` | `traces.export[3].ca-file` | fallback | File path | Traces destination 3 CA. |
| `COLLECTOR_METRICS_EXPORT_0_URL` | `metrics.export[0].url` | none | HTTP or HTTPS URL | Metrics destination 0. |
| `COLLECTOR_METRICS_EXPORT_0_AUTHORIZATION_FILE` | `metrics.export[0].authorization-file` | fallback | File path | Metrics destination 0 authorization. |
| `COLLECTOR_METRICS_EXPORT_0_TENANT` | `metrics.export[0].tenant` | fallback | Printable ASCII | Metrics destination 0 tenant. |
| `COLLECTOR_METRICS_EXPORT_0_CA_FILE` | `metrics.export[0].ca-file` | fallback | File path | Metrics destination 0 CA. |
| `COLLECTOR_METRICS_EXPORT_1_URL` | `metrics.export[1].url` | none | HTTP or HTTPS URL | Metrics destination 1. |
| `COLLECTOR_METRICS_EXPORT_1_AUTHORIZATION_FILE` | `metrics.export[1].authorization-file` | fallback | File path | Metrics destination 1 authorization. |
| `COLLECTOR_METRICS_EXPORT_1_TENANT` | `metrics.export[1].tenant` | fallback | Printable ASCII | Metrics destination 1 tenant. |
| `COLLECTOR_METRICS_EXPORT_1_CA_FILE` | `metrics.export[1].ca-file` | fallback | File path | Metrics destination 1 CA. |
| `COLLECTOR_METRICS_EXPORT_2_URL` | `metrics.export[2].url` | none | HTTP or HTTPS URL | Metrics destination 2. |
| `COLLECTOR_METRICS_EXPORT_2_AUTHORIZATION_FILE` | `metrics.export[2].authorization-file` | fallback | File path | Metrics destination 2 authorization. |
| `COLLECTOR_METRICS_EXPORT_2_TENANT` | `metrics.export[2].tenant` | fallback | Printable ASCII | Metrics destination 2 tenant. |
| `COLLECTOR_METRICS_EXPORT_2_CA_FILE` | `metrics.export[2].ca-file` | fallback | File path | Metrics destination 2 CA. |
| `COLLECTOR_METRICS_EXPORT_3_URL` | `metrics.export[3].url` | none | HTTP or HTTPS URL | Metrics destination 3. |
| `COLLECTOR_METRICS_EXPORT_3_AUTHORIZATION_FILE` | `metrics.export[3].authorization-file` | fallback | File path | Metrics destination 3 authorization. |
| `COLLECTOR_METRICS_EXPORT_3_TENANT` | `metrics.export[3].tenant` | fallback | Printable ASCII | Metrics destination 3 tenant. |
| `COLLECTOR_METRICS_EXPORT_3_CA_FILE` | `metrics.export[3].ca-file` | fallback | File path | Metrics destination 3 CA. |
| `COLLECTOR_LOGS_EXPORT_0_QUEUE_DIRECTORY` | `logs.export[0].queue-directory` | fallback | Directory path | Logs destination 0 queue. |
| `COLLECTOR_LOGS_EXPORT_1_QUEUE_DIRECTORY` | `logs.export[1].queue-directory` | fallback | Directory path | Logs destination 1 queue. |
| `COLLECTOR_LOGS_EXPORT_2_QUEUE_DIRECTORY` | `logs.export[2].queue-directory` | fallback | Directory path | Logs destination 2 queue. |
| `COLLECTOR_LOGS_EXPORT_3_QUEUE_DIRECTORY` | `logs.export[3].queue-directory` | fallback | Directory path | Logs destination 3 queue. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_DIRECTORY` | `traces.export[0].queue-directory` | fallback | Directory path | Traces destination 0 queue. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_DIRECTORY` | `traces.export[1].queue-directory` | fallback | Directory path | Traces destination 1 queue. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_DIRECTORY` | `traces.export[2].queue-directory` | fallback | Directory path | Traces destination 2 queue. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_DIRECTORY` | `traces.export[3].queue-directory` | fallback | Directory path | Traces destination 3 queue. |
| `COLLECTOR_METRICS_EXPORT_0_QUEUE_DIRECTORY` | `metrics.export[0].queue-directory` | fallback | Directory path | Metrics destination 0 queue. |
| `COLLECTOR_METRICS_EXPORT_1_QUEUE_DIRECTORY` | `metrics.export[1].queue-directory` | fallback | Directory path | Metrics destination 1 queue. |
| `COLLECTOR_METRICS_EXPORT_2_QUEUE_DIRECTORY` | `metrics.export[2].queue-directory` | fallback | Directory path | Metrics destination 2 queue. |
| `COLLECTOR_METRICS_EXPORT_3_QUEUE_DIRECTORY` | `metrics.export[3].queue-directory` | fallback | Directory path | Metrics destination 3 queue. |

### Central instance (REST)

When a central instance is used, set exactly one of REST and Kafka; both are refused. Without a
central instance, set at least one export URL instead. REST posts to
`/api/v1/intake/telemetry`:

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_CENTRAL_URL` | `central.url` | none | HTTP or HTTPS URL | Log Sentinel API base URL. Needs its token. |
| `COLLECTOR_CENTRAL_TOKEN_FILE` | `central.token-file` | none | File path | Cluster token. Required with the REST URL. |
| `COLLECTOR_CENTRAL_OTLP_URL` | `central.otlp-url` | none | HTTP or HTTPS URL | Central OTLP receiver for logs and traces. |
| `COLLECTOR_CENTRAL_OTLP_TOKEN_FILE` | `central.otlp-token-file` | REST central token | File path | OTLP token; needed with Kafka for logs or traces. |

Kafka publishes to `telemetry.<cluster>`, with an idempotent producer that waits at most 10 seconds
for every in-sync replica:

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_KAFKA_BOOTSTRAP_SERVERS` | `kafka.bootstrap-servers` | none | `host:port` list; at most 2,048 characters | Selects Kafka and names brokers. |
| `COLLECTOR_KAFKA_USERNAME` | `kafka.username` | required with Kafka | Non-empty; at most 256 characters | SCRAM producer user. |
| `COLLECTOR_KAFKA_PASSWORD_FILE` | `kafka.password-file` | required with Kafka | File path | SCRAM password. |
| `COLLECTOR_KAFKA_CA_FILE` | `kafka.ca-file` | system trust store | File path | CA for broker TLS. |
| `COLLECTOR_KAFKA_SASL_MECHANISM` | `kafka.sasl-mechanism` | `SCRAM-SHA-512` | `SCRAM-SHA-256` or `SCRAM-SHA-512` | SCRAM mechanism. |
| `COLLECTOR_KAFKA_ALLOW_PLAINTEXT` | `kafka.allow-plaintext` | `false` | `true`, `false` | Disable TLS for local development. |

### Delivery

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_DELIVERY_BATCH_SIZE` | `delivery.batch-size` | `1000` | `1` to `10000` | Maximum items in a central delivery batch. |
| `COLLECTOR_DELIVERY_MAX_AGE` | `delivery.max-age` | `15m` | `1m` to `24h` | Maximum age of an undelivered batch. |

The Kubernetes token and the central token are read again on every request, so a rotated Secret is
used without a restart. The Kafka password is not: restart the collector after changing it.

For logs and traces the central instance needs `INGEST__OTLP__CLUSTER_TOKENS=true`, and
`TRACES__ENABLED=true` for traces. See the configuration documentation in the Log Sentinel
repository.

### Extra OTLP destination

See [Optional OTLP destinations](#optional-otlp-destinations). The URL of each signal is in the table of the signal; the shared settings are in the
Export table above.

### Old names

The collector does not start with one of these, and the error says the new name. A number of seconds or
KB now needs its unit: `60` becomes `60s`, and `4096` becomes `4096KB`.

| Old | New |
| --- | --- |
| `COLLECTOR_CLUSTER` | `COLLECTOR_CLUSTER_NAME` |
| `COLLECTOR_NAMESPACES` | `COLLECTOR_KUBERNETES_NAMESPACES` |
| `COLLECTOR_KUBE_API_URL` | `COLLECTOR_KUBERNETES_URL` |
| `COLLECTOR_KUBE_TOKEN_PATH` | `COLLECTOR_KUBERNETES_TOKEN_FILE` |
| `COLLECTOR_KUBE_CA_PATH` | `COLLECTOR_KUBERNETES_CA_FILE` |
| `COLLECTOR_CENTRAL_TOKEN_PATH` | `COLLECTOR_CENTRAL_TOKEN_FILE` |
| `COLLECTOR_OTLP_URL` | `COLLECTOR_CENTRAL_OTLP_URL` |
| `COLLECTOR_OTLP_TOKEN_PATH` | `COLLECTOR_CENTRAL_OTLP_TOKEN_FILE` |
| `COLLECTOR_SAMPLING_INTERVAL_SECONDS` | `COLLECTOR_METRICS_INTERVAL` |
| `COLLECTOR_MAX_CACHE_ITEMS` | `COLLECTOR_METRICS_MAX_OBJECTS` |
| `COLLECTOR_MAX_BATCH_ITEMS` | `COLLECTOR_DELIVERY_BATCH_SIZE` |
| `COLLECTOR_BUFFER_SECONDS` | `COLLECTOR_DELIVERY_MAX_AGE` |
| `COLLECTOR_LOG_NAMESPACES` | `COLLECTOR_LOGS_NAMESPACES` |
| `COLLECTOR_LOG_MAX_CYCLE_KB` | `COLLECTOR_LOGS_MAX_SIZE` |
| `COLLECTOR_TRACE_NAMESPACES` | `COLLECTOR_TRACES_NAMESPACES` |
| `COLLECTOR_TRACE_PORT` | `COLLECTOR_TRACES_PORT` |
| `COLLECTOR_RESOURCES` | `COLLECTOR_RESOURCES_KINDS` |
| `COLLECTOR_RESOURCES_INTERVAL_SECONDS` | `COLLECTOR_RESOURCES_INTERVAL` |
| `COLLECTOR_EXPORT_METRICS_URL` | `COLLECTOR_METRICS_EXPORT_URL` |
| `COLLECTOR_EXPORT_LOGS_URL` | `COLLECTOR_LOGS_EXPORT_URL` |
| `COLLECTOR_EXPORT_TRACES_URL` | `COLLECTOR_TRACES_EXPORT_URL` |
| `COLLECTOR_EXPORT_AUTH_PATH` | `COLLECTOR_EXPORT_AUTHORIZATION_FILE` |
| `COLLECTOR_EXPORT_CA_PATH` | `COLLECTOR_EXPORT_CA_FILE` |
| `COLLECTOR_KAFKA_PASSWORD_PATH` | `COLLECTOR_KAFKA_PASSWORD_FILE` |
| `COLLECTOR_KAFKA_CA_PATH` | `COLLECTOR_KAFKA_CA_FILE` |

Every old name is refused at startup. Unknown `COLLECTOR_*` names fail startup with at most 20
sanitized names and no values. Kubernetes Service-link names are ignored.

The Kubernetes token and the central token are read again on every request, so a rotated Secret is
used without a restart. The Kafka password is not: restart the collector after changing it.

## Delivery

Disk-backed export queues keep one CRC-32C file per admitted batch (see Delivery like Alloy). A
sender checks the file when it reads it; a checksum failure drops that batch and increments the
`items_dropped_total{reason="corrupt"}` counter. Deleting the file is the acknowledgement, so the
queue is at-least-once across restarts: only a batch whose answer arrived but whose file was not yet
deleted may be sent again after a restart. Linux uses a kernel advisory lock that is released if the
collector crashes; non-Linux lock files are a development-only fallback.

| Answer | What happens to the batch |
| --- | --- |
| 2xx, or the Kafka acknowledgement | Delivered. |
| 408, 425, 429, 500, 502, 503, 504 or no answer | Up to 4 attempts, honoring `Retry-After` up to 60 seconds; then it waits for the next cycle. |
| 101, 401, 403 and any other status | It waits for the next cycle: a credential is fixed outside the collector. |
| 400, 404, 409, 413, 415, 422, or a Kafka message too large | Dropped, so it does not block the ones behind it. |

A 101 connection is closed without reading from it. Waiting batches are compressed in memory. The
oldest are dropped when they have waited longer than `COLLECTOR_DELIVERY_MAX_AGE` or when the buffer
passes 16 MiB. Age starts when the batch enters the pending queue, including time behind a slow
send. The sender checks expiry before selecting each batch. A batch sent twice keeps its
`batch_id`, and the central instance stores it once.

## Security

- Event messages lose control and bidirectional characters, have credentials (key/value pairs,
  `Bearer` and `Basic` values, JWTs, passwords in URLs) and e-mail addresses masked, and are cut to
  1 KiB. Masking is a best effort on free text.
- Logs go to stderr with counts and fixed reasons only.
- Container logs get the same masking, plus private keys and common cloud and Git tokens, before
  they leave the cluster.
- The image is one static binary on an empty base, running as user 10001 or, on OpenShift, as the
  user the namespace assigns. It serves health checks on its health port and opens trace ports when
  traces are on.

## Memory

The manifests request 50m of CPU and 64 MiB, and allow 1 CPU and 128 MiB. Measured on 2026-12-14 in
Linux containers with a fake Kubernetes API: 2,000 pods with 4,000 containers in 100 namespaces, 80,000
log lines and 6,000 spans per minute, and 9,700 objects for the cluster resources, read every minute
instead of every 5:

| What is on | Limits | CPU on average | Peak of the container's memory | Result |
| --- | --- | --- | --- | --- |
| Metrics and resources | 0.25 CPU, 64 MiB | 0.05 | 39 MiB | All delivered |
| Metrics, resources, logs, traces and export | 1 CPU, 128 MiB | 0.22 | 57 MiB | All delivered |
| The same | 0.2 CPU, 128 MiB | 0.20 | 52 MiB | Logs fell behind: about 1,500 of 4,000 containers per cycle |

With logs on, the CPU limit matters more than the memory. The central instance answered all the time
in this test.

The Python collector was compared on 2026-12-13, in containers limited to 64 MiB, with a
fake Kubernetes API serving 2,000 pods of 3 containers (about 7 KB per pod), a 15-second interval
and REST delivery:

| Collector | Result after 65 seconds |
| --- | --- |
| Go, image settings `GOGC=50` | Running; peak resident memory 19 MiB |
| Go, default `GOGC` | Running; peak resident memory 24 MiB |
| Python | Killed for lack of memory (exit code 137) |

The buffer was empty in this test. After a long outage it can add up to 16 MiB.

## Troubleshooting

| Log or symptom | Cause and fix |
| --- | --- |
| `kubernetes pods: http_401` or `http_403` | The service account or its RBAC. Run `deploy/k8s/collector-rbac-test.sh`. |
| `kubernetes pods: certificate_refused` | `COLLECTOR_KUBERNETES_CA_FILE` is not the CA of `COLLECTOR_KUBERNETES_URL`. |
| `kubernetes pods: timeout` or `unreachable` | The NetworkPolicy or the API address. |
| `namespaces skipped` | The service account has no role in those namespaces. Bind one, or remove them from `COLLECTOR_KUBERNETES_NAMESPACES`. |
| `container logs` with `forbidden` above 0 | `pods/log` is not allowed: apply the generated collector Role and RoleBinding or the `collector-logs` component. |
| `log delivery postponed` with `http_401` | `INGEST__OTLP__CLUSTER_TOKENS` is off in the central instance, or the cluster is revoked. |
| `traces` with `unknown_sender` above 0 | A pod newer than the last cycle, on the host network, or behind a proxy that hides its address. |
| `traces rejected` with `http_404` | `TRACES__ENABLED` is off in the central instance. |
| `resources left out` with `http_403` | The service account may not list that kind there: see [Cluster resources](#cluster-resources). |
| `metrics=false` | metrics-server is missing or down. |
| `telemetry delivery postponed` with `http_401` or `http_403` | The cluster token is wrong, revoked or belongs to another cluster. Rotate it; the file is read again. |
| `telemetry batch rejected` with `http_422` | The central instance is older than the collector, or the data is older than its retention. |
| `telemetry delivery postponed` with `kafka_error` or `kafka_timeout` | Broker address, CA, SCRAM user, topic `telemetry.<cluster>` or its ACL. |
| `skipped` above 0 | Objects with invalid fields, or more objects than `COLLECTOR_METRICS_MAX_OBJECTS`. |

## Testing

The public repository runs format, vet, module verification, tidy, race tests with at least 85%
statement coverage, and a pinned `govulncheck` scan on pushes and pull requests to `main`.
The tests use local HTTP servers and an in-process Kafka (`kfake`, a test-only dependency), so
they need no Docker.
