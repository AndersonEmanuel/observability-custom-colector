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
It installs in `log-sentinel-collector`, has no Secret, and needs one `view` RoleBinding per
monitored namespace. Replace the three destination URLs, then apply it:

```bash
oc apply -k deploy/k8s/overlays/collector-example-grafana
oc -n log-sentinel-collector rollout status deployment/log-sentinel-collector
oc -n log-sentinel-collector logs deployment/log-sentinel-collector
```

Apply one `view` RoleBinding for each monitored namespace. The trace Service accepts traffic only
from namespaces labelled for traces. Adjust the NetworkPolicy egress address to the Loki, Tempo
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
4. packs everything into batches below 900 KiB and sends them, oldest first.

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

Set `COLLECTOR_LOGS_ENABLED=true` and `COLLECTOR_CENTRAL_OTLP_URL`, and allow `get` on
`pods/log` in those namespaces. In every interval the collector asks the Kubernetes API for the new
lines of each container and sends them to the central OTLP receiver, where they follow the same
analysis as a log file. The service is named `cluster/namespace/workload`.

- Lines that continue a stack trace (indented, or starting with `Caused by:`) join the line before
  them. The level is taken from JSON (`level`, `severity`, `lvl`), `level=` or a word such as
  `ERROR` at the start of the line.
- A line is sent once. If the central instance is unavailable nothing is kept in memory: the lines
  are read again in the next cycle.
- When a container restarts, the end of the previous run is sent first. It usually says why.
- Nothing from before the collector started is sent.
- Limits: 8 KiB per record, 256 KiB per container and read, `COLLECTOR_LOGS_MAX_SIZE` per cycle.
  A cycle that reaches its limit continues with the next container in the following one. A
  container more than 10 minutes behind jumps forward and is counted in `gaps`.

Not collected: init containers, pods that finished, and lines that the node rotated away between
two cycles. For an application that writes more than a few MiB per minute, mount its log volume in
Log Sentinel instead.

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
tokens, message contents, arrays, links and other events. In database statements the values become
`?`; for Redis and Memcached only the command is kept.

HTTP traces use `/v1/traces` on `COLLECTOR_TRACES_PORT`. When enabled, cleartext OTLP/gRPC uses
`COLLECTOR_TRACES_GRPC_PORT` and the unary `TraceService/Export` method; the HTTP listener does not
serve that method. It accepts one uncompressed, length-prefixed protobuf message per request. Every
gRPC answer is HTTP 200 with `Content-Type: application/grpc` and a non-empty fixed gRPC status
trailer; success contains exactly one empty response message frame (five bytes). A configured
`COLLECTOR_TRACES_TOKEN_FILE` requires the same bearer token on both endpoints. Sampling uses the
first eight bytes of the trace ID, so every span in one trace has the same decision, including spans
received in different requests.

Log filters are applied before forwarding. Excluded container names are never read; excluded pod or
container entries ending in `*` match prefixes. `COLLECTOR_LOGS_MIN_LEVEL` drops only lines with a
detected level below the setting; lines without a detected level remain.

Limits: 2 MiB per request after decompression, 2,000 spans, 3 requests at a time and 512
connections. A busy collector answers 503 with `Retry-After`.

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
addresses before applying it. Use `scripts/namespaces.sh add` to print the per-namespace RoleBinding
and trace label command; the script never invokes `oc`.

Limits: the three signals share 8 MiB of memory, and the oldest request is dropped when it is full. A
request is tried 3 times. What was sent and dropped is logged once a minute, with the last reason. A
trace may arrive twice when the application retries because Log Sentinel did not accept it.

## Settings

### Delivery reliability settings
| `COLLECTOR_EXPORT_RETRY_INITIAL_INTERVAL` | `export.retry-initial-interval` | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_MAX_INTERVAL` | `export.retry-max-interval` | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_MAX_ELAPSED_TIME` | `export.retry-max-elapsed-time` | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_SENDERS` | `export.senders` | 4 | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_ENABLED` | `logs.retry-enabled` | true | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_INITIAL_INTERVAL` | `logs.retry-initial-interval` | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_INTERVAL` | `logs.retry-max-interval` | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_ELAPSED_TIME` | `logs.retry-max-elapsed-time` | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_SENDERS` | `logs.senders` | 4 | configured destination value | Delivery setting. |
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
| `COLLECTOR_TRACES_EXPORT_SENDERS` | `traces.senders` | 4 | configured destination value | Delivery setting. |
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

Retry settings use destination to signal to shared fallback. Durations use units such as 5s; RETRY_MAX_ELAPSED_TIME=0s retries forever.

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_EXPORT_RETRY_ENABLED` | `export.retry-enabled` | true | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_INITIAL_INTERVAL` | export.retry-initial-interval | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_MAX_INTERVAL` | export.retry-max-interval | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_RETRY_MAX_ELAPSED_TIME` | export.retry-max-elapsed-time | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_EXPORT_SENDERS` | export.senders | 4 | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_ENABLED` | logs.retry-enabled | true | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_INITIAL_INTERVAL` | logs.retry-initial-interval | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_INTERVAL` | logs.retry-max-interval | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_RETRY_MAX_ELAPSED_TIME` | logs.retry-max-elapsed-time | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_SENDERS` | logs.senders | 4 | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_ENABLED` | logs.export[0].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_INITIAL_INTERVAL` | logs.export[0].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_MAX_INTERVAL` | logs.export[0].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_RETRY_MAX_ELAPSED_TIME` | logs.export[0].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_0_SENDERS` | logs.export[0].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_ENABLED` | logs.export[1].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_INITIAL_INTERVAL` | logs.export[1].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_MAX_INTERVAL` | logs.export[1].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_RETRY_MAX_ELAPSED_TIME` | logs.export[1].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_1_SENDERS` | logs.export[1].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_ENABLED` | logs.export[2].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_INITIAL_INTERVAL` | logs.export[2].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_MAX_INTERVAL` | logs.export[2].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_RETRY_MAX_ELAPSED_TIME` | logs.export[2].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_2_SENDERS` | logs.export[2].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_ENABLED` | logs.export[3].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_INITIAL_INTERVAL` | logs.export[3].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_MAX_INTERVAL` | logs.export[3].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_RETRY_MAX_ELAPSED_TIME` | logs.export[3].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_LOGS_EXPORT_3_SENDERS` | logs.export[3].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_ENABLED` | traces.retry-enabled | true | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_INITIAL_INTERVAL` | traces.retry-initial-interval | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_MAX_INTERVAL` | traces.retry-max-interval | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_RETRY_MAX_ELAPSED_TIME` | traces.retry-max-elapsed-time | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_SENDERS` | traces.senders | 4 | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_ENABLED` | traces.export[0].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_INITIAL_INTERVAL` | traces.export[0].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_MAX_INTERVAL` | traces.export[0].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_MAX_ELAPSED_TIME` | traces.export[0].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_0_SENDERS` | traces.export[0].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_ENABLED` | traces.export[1].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_INITIAL_INTERVAL` | traces.export[1].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_MAX_INTERVAL` | traces.export[1].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_MAX_ELAPSED_TIME` | traces.export[1].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_1_SENDERS` | traces.export[1].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_ENABLED` | traces.export[2].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_INITIAL_INTERVAL` | traces.export[2].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_MAX_INTERVAL` | traces.export[2].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_MAX_ELAPSED_TIME` | traces.export[2].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_2_SENDERS` | traces.export[2].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_ENABLED` | traces.export[3].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_INITIAL_INTERVAL` | traces.export[3].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_MAX_INTERVAL` | traces.export[3].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_RETRY_MAX_ELAPSED_TIME` | traces.export[3].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_TRACES_EXPORT_3_SENDERS` | traces.export[3].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_ENABLED` | metrics.retry-enabled | true | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_INITIAL_INTERVAL` | metrics.retry-initial-interval | 5s | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_MAX_INTERVAL` | metrics.retry-max-interval | 30s | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_RETRY_MAX_ELAPSED_TIME` | metrics.retry-max-elapsed-time | 5m | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_SENDERS` | metrics.senders | 4 | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_ENABLED` | metrics.export[0].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_INITIAL_INTERVAL` | metrics.export[0].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_MAX_INTERVAL` | metrics.export[0].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_RETRY_MAX_ELAPSED_TIME` | metrics.export[0].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_0_SENDERS` | metrics.export[0].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_ENABLED` | metrics.export[1].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_INITIAL_INTERVAL` | metrics.export[1].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_MAX_INTERVAL` | metrics.export[1].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_RETRY_MAX_ELAPSED_TIME` | metrics.export[1].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_1_SENDERS` | metrics.export[1].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_ENABLED` | metrics.export[2].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_INITIAL_INTERVAL` | metrics.export[2].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_MAX_INTERVAL` | metrics.export[2].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_RETRY_MAX_ELAPSED_TIME` | metrics.export[2].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_2_SENDERS` | metrics.export[2].senders | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_ENABLED` | metrics.export[3].retry-enabled | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_INITIAL_INTERVAL` | metrics.export[3].retry-initial-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_MAX_INTERVAL` | metrics.export[3].retry-max-interval | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_RETRY_MAX_ELAPSED_TIME` | metrics.export[3].retry-max-elapsed-time | fallback/default | configured destination value | Delivery setting. |
| `COLLECTOR_METRICS_EXPORT_3_SENDERS` | metrics.export[3].senders | fallback/default | configured destination value | Delivery setting. |


`/metrics` on the health port serves Prometheus text format 0.0.4 when
`COLLECTOR_SELF_METRICS_ENABLED=true`. Its labels are fixed words only. The metrics signal also
exports resource requests, pod phases, last termination reasons, and Deployment and StatefulSet
replica families.

The endpoint is GET-only for metrics and returns fixed Prometheus names under the
`log_sentinel_collector_` prefix: delivery counters, queue size, cycle duration, cycle results,
trace and log counts, and `build_info{version}`. Labels use only the documented signal,
destination, reason and result values; cluster names, request text and destination URLs are never
labels. Each metric family has a Prometheus `# TYPE` line; gauges, including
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

### Metrics

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_METRICS_ENABLED` | `metrics.enabled` | `true` | `true`, `false` | Read and send container metrics. |
| `COLLECTOR_METRICS_EXPORT_URL` | `metrics.export-url` | none | HTTP or HTTPS URL | OTLP/HTTP metrics endpoint. |
| `COLLECTOR_METRICS_INTERVAL` | `metrics.interval` | `60s` | `15s` to `5m` | Time between collection cycles. |
| `COLLECTOR_METRICS_MAX_OBJECTS` | `metrics.max-objects` | `10000` | `1` to `100000` | Object, event ID and resource limit. |
| `COLLECTOR_SELF_METRICS_ENABLED` | `self.metrics.enabled` | `true` | `true`, `false` | Expose fixed-word collector metrics and include them in metrics export. |

### Logs

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_LOGS_ENABLED` | `logs.enabled` | `false` | `true`, `false` | Read and send container logs. |
| `COLLECTOR_LOGS_EXPORT_URL` | `logs.export-url` | none | HTTP or HTTPS URL | OTLP/HTTP logs endpoint. |
| `COLLECTOR_LOGS_NAMESPACES` | `logs.namespaces` | all monitored | Non-empty monitored subset | Namespaces whose logs are read. |
| `COLLECTOR_LOGS_MAX_SIZE` | `logs.max-size` | `4MB` | `256KB` to `64MB` | Log text read in one cycle. |
| `COLLECTOR_LOGS_EXCLUDE_CONTAINERS` | `logs.exclude-containers` | none | At most 50 names or prefixes ending in `*` | Containers whose logs are not read. |
| `COLLECTOR_LOGS_EXCLUDE_PODS` | `logs.exclude-pods` | none | At most 50 names or prefixes ending in `*` | Pods whose logs are not read. |
| `COLLECTOR_LOGS_MIN_LEVEL` | `logs.min-level` | none | `trace`, `debug`, `info`, `warn`, `error`, `fatal` | Drop detected lines below this level; unknown levels are kept. |

### Traces

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_TRACES_ENABLED` | `traces.enabled` | `false` | `true`, `false` | Receive traces from pods. |
| `COLLECTOR_TRACES_EXPORT_URL` | `traces.export-url` | none | HTTP or HTTPS URL | OTLP/HTTP traces endpoint. |
| `COLLECTOR_TRACES_NAMESPACES` | `traces.namespaces` | all monitored | Non-empty monitored subset | Namespaces allowed to send traces. |
| `COLLECTOR_TRACES_PORT` | `traces.port` | `4318` | `1024` to `65535` | Local OTLP/HTTP trace receiver port. |
| `COLLECTOR_TRACES_GRPC_PORT` | `traces.grpc-port` | `4317` | `0` or `1024` to `65535`, different from other ports | Local cleartext OTLP/gRPC receiver port; `0` disables it. |
| `COLLECTOR_TRACES_TOKEN_FILE` | `traces.token-file` | none | File path | Bearer token required by HTTP and gRPC trace requests. |
| `COLLECTOR_TRACES_SAMPLING_PERCENT` | `traces.sampling-percent` | `100` | `0` to `100`, at most two decimals | Deterministic head sampling percentage by trace ID. |

### Health

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_HEALTH_PORT` | `health.port` | `8081` | `1024` to `65535`, different from trace port | Private `/livez` and `/readyz` endpoints. |

The health port is not exposed by a Service. Both paths accept GET and HEAD and return only the
fixed words `ok` (200) or `not ready` (503); any other path answers 404. `/readyz` succeeds after
the first successful cycle and, with traces on, while the trace receiver serves. `/livez` fails when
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

All destination sub-settings use the complete fallback chain destination → signal → shared →
default: `AUTHORIZATION_FILE`, `TENANT`, `CA_FILE`, `CLIENT_CERTIFICATE_FILE`,
(`0`–`5`, default `2`), `COMPRESSION` (`none` or `gzip`, default `none`),
`QUEUE_MAX_SIZE` (`256KB`–`64MB`, default `4MB`) and `ALLOW_EXTERNAL` (default `false`).
Client certificate and key must be supplied together. Header files contain at most 16 `Name:
value` lines and 8 KiB; control characters and forwarding, framing, authentication and tenant
headers are refused. Gzip requests carry `Content-Encoding: gzip`.

The concrete sub-setting names are:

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
| `COLLECTOR_EXPORT_ALLOW_EXTERNAL` | `export.allow-external` | fallback/default | See per-destination table | Shared export default. |
| `COLLECTOR_LOGS_EXPORT_CLIENT_CERTIFICATE_FILE` | `logs.export.client-certificate-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_CLIENT_KEY_FILE` | `logs.export.client-key-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_HEADERS_FILE` | `logs.export.headers-file` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_TIMEOUT` | `logs.export.timeout` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_COMPRESSION` | `logs.export.compression` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_MAX_SIZE` | `logs.export.queue-max-size` | fallback/default | See per-destination table | Signal export default. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY` | `logs.export.queue-directory` | fallback/default | See per-destination table | Signal export default. |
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
| `COLLECTOR_TRACES_EXPORT_QUEUE_DIRECTORY` | `traces.export.queue-directory` | fallback/default | See per-destination table | Signal export default. |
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
| `COLLECTOR_METRICS_EXPORT_QUEUE_DIRECTORY` | `metrics.export.queue-directory` | fallback/default | See per-destination table | Signal export default. |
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

Disk-backed export queues are append-only and use CRC-32C records. A sender reads and checks the
record body when it takes an item; a later checksum failure drops that item and increments the
`items_dropped_total{reason="corrupt"}` counter. A segment is removed only after all of its
records are acknowledged, so acknowledging one record does not rewrite the segment. The queue is
at-least-once across restarts: acknowledgements are held in memory, and unacknowledged records of
a partly acknowledged segment are replayed after a restart. Consequently an acknowledged record
may be sent again after a restart. Linux uses a kernel advisory lock that is released if the
collector crashes; non-Linux lock files are a development-only fallback.

| Answer | What happens to the batch |
| --- | --- |
| 2xx, or the Kafka acknowledgement | Delivered. |
| 408, 425, 429, 500, 502, 503, 504 or no answer | Up to 4 attempts, honoring `Retry-After` up to 60 seconds; then it waits for the next cycle. |
| 401, 403 and any other status | It waits for the next cycle: a credential is fixed outside the collector. |
| 400, 404, 409, 413, 415, 422, or a Kafka message too large | Dropped, so it does not block the ones behind it. |

Waiting batches are compressed in memory. The oldest are dropped when they have waited longer than
`COLLECTOR_DELIVERY_MAX_AGE` or when the buffer passes 16 MiB. A batch sent twice keeps its
`batch_id`, and the central instance stores it once.

## Security

- Event messages lose control and bidirectional characters, have credentials (key/value pairs,
  `Bearer` and `Basic` values, JWTs, passwords in URLs) and e-mail addresses masked, and are cut to
  1 KiB. Masking is a best effort on free text.
- Logs go to stderr with counts and fixed reasons only.
- Container logs get the same masking, plus private keys and common cloud and Git tokens, before
  they leave the cluster.
- The image is one static binary on an empty base, running as user 10001 or, on OpenShift, as the
  user the namespace assigns. It opens a port only when traces are on.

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
| `container logs` with `forbidden` above 0 | `pods/log` is not allowed: apply the `collector-logs` component or bind `view`. |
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

`bash scripts/ci/go.sh` runs every gate. The tests use local HTTP servers and an in-process Kafka
(`kfake`, a test-only dependency), so they need no Docker.
