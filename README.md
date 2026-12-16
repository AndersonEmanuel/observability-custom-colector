# Log Sentinel collector

This repository is a small Go collector for Kubernetes metrics, container logs and traces.
It can send data to Log Sentinel or directly to Grafana-compatible OTLP destinations.

Build the image from this directory:

```bash
docker build -t log-sentinel-collector:dev .
```

See [docs/README.md](docs/README.md) for the detailed guide, security notes and operations.

Operational material: [capacity](docs/capacity.md), [operations](docs/operations.md), and the
optional [Prometheus rules](deploy/openshift/alerts.yaml).

The public OpenShift starting point is `deploy/openshift/`; replace its `REPLACE_*` values before
applying. `scripts/namespaces.sh` prints validated RoleBinding YAML and trace-label commands for
namespace onboarding without contacting the cluster.

When enabled, `/metrics` on the health port serves Prometheus text format 0.0.4. The metrics
signal also includes container resource requests, pod phase, last termination reason, and
Deployment and StatefulSet replica families. OTLP/gRPC traces use port 4317 by default; the
HTTP receiver uses 4318.

Self-metric labels are fixed words only. The endpoint exposes send/drop/export counters, queue
size, cycle duration and results, trace and log counts, and `build_info{version}` under the
`log_sentinel_collector_` prefix; it never exposes cluster names, URLs, tokens or request text.
Prometheus output includes a `# TYPE` line for every metric family; gauges retain fractional values.

The gRPC listener serves only the unary `TraceService/Export` method. Every gRPC response uses HTTP
200, `Content-Type: application/grpc`, and a non-empty `grpc-status` trailer. A successful response
contains one empty protobuf message frame (five bytes); failures are reported through the trailer.

## Configuration

Settings come from environment variables only. There is no configuration file. Names use
`COLLECTOR_<GROUP>_<PROPERTY>`. The Property column below is the same setting's Spring Boot
style name. A value such as `60s` is a duration. A value such as `4MB` is a size; `KB` is
1,024 bytes and `MB` is 1,048,576 bytes.

Every setting ending in `_FILE` is a path to a mounted file, normally from a Kubernetes
Secret. Unknown `COLLECTOR_` names fail startup, listing at most 20 sanitized names. Kubernetes
Service-link names are ignored. Names from the old
scheme are refused; use the replacements below.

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
| `COLLECTOR_SELF_METRICS_ENABLED` | `self.metrics.enabled` | `true` | `true`, `false` | Expose collector metrics on the health port and send them with the metrics signal. |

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
| `COLLECTOR_HEALTH_PORT` | `health.port` | `8081` | `1024` to `65535`, different from trace port | Private `/livez` and `/readyz` HTTP endpoints. |

The health port is not exposed by a Service. `/livez` and `/readyz` accept GET and HEAD and return
only `ok` (200) or `not ready` (503); any other path answers 404. `/readyz` succeeds after the
first successful cycle and, with traces on, while the trace receiver serves. `/livez` fails when no
cycle, successful or not, finished in three metrics intervals. Kubernetes Service-link variables are ignored; every other unknown
`COLLECTOR_` name stops startup.

### Cluster resources

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_RESOURCES_ENABLED` | `resources.enabled` | `false` | `true`, `false` | Send resource state to a central instance. |
| `COLLECTOR_RESOURCES_KINDS` | `resources.kinds` | `all` | One or more supported kinds | Comma-separated resource kinds. |
| `COLLECTOR_RESOURCES_INTERVAL` | `resources.interval` | `5m` | `1m` to `1h` | Time between resource readings. |
| `COLLECTOR_RESOURCES_VOLUME_USAGE_URL` | `resources.volume-usage-url` | none | HTTPS URL | Namespace-scoped PVC usage API. |
| `COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE` | `resources.volume-usage-ca-file` | OpenShift service CA | File path | CA for the usage URL. |

Supported kinds are `persistentvolumeclaims`, `ingresses`, `routes`, `services`, `deployments`,
`statefulsets`, `daemonsets`, `horizontalpodautoscalers`, `cronjobs`, `resourcequotas`, `jobs`,
`poddisruptionbudgets`, `deploymentconfigs`, `builds`, `imagestreams`, `certificates` and
`httproutes`.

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

### Central instance (REST)

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_CENTRAL_URL` | `central.url` | none | HTTP or HTTPS URL | Log Sentinel API base URL. Needs its token. |
| `COLLECTOR_CENTRAL_TOKEN_FILE` | `central.token-file` | none | File path | Cluster token. Required with the REST URL. |
| `COLLECTOR_CENTRAL_OTLP_URL` | `central.otlp-url` | none | HTTP or HTTPS URL | Central OTLP receiver for logs and traces. |
| `COLLECTOR_CENTRAL_OTLP_TOKEN_FILE` | `central.otlp-token-file` | REST central token | File path | OTLP token; needed with Kafka for logs or traces. |

### Kafka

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

## Sending traces

Send OTLP/HTTP traces to `http://log-sentinel-collector-traces.<collector namespace>.svc:4318/v1/traces`.
The NetworkPolicy of the example accepts traces only from namespaces with the label
`log-sentinel.io/traces=enabled`. Label each application namespace with
`oc label namespace <ns> log-sentinel.io/traces=enabled` and give the collector the `view` role in it:
`oc adm policy add-role-to-user view system:serviceaccount:<collector namespace>:log-sentinel-collector -n <ns>`. Applications must generate traces through
environment variables, an agent, or the OpenTelemetry Operator.

## Rules checked at startup

- `COLLECTOR_CLUSTER_NAME` and `COLLECTOR_KUBERNETES_NAMESPACES` are required.
- URLs must be HTTP or HTTPS and must not contain credentials, a query or a fragment.
- A logs or traces `*_ENABLED=true` needs its signal export URL in standalone mode.
- A signal export URL is refused when that signal is disabled.
- Metrics are off if no destination exists and `COLLECTOR_METRICS_ENABLED` was not set.
  An explicit enabled value without its export URL is refused.
- Central logs or traces need `COLLECTOR_CENTRAL_OTLP_URL`; they also need its token file
  unless REST supplies the central token.
- Central OTLP settings are refused when both logs and traces are off.
- Export authentication, CA, tenant and external access settings need an export URL.
- At least one REST, Kafka or signal export URL is required.
- REST needs both `COLLECTOR_CENTRAL_URL` and `COLLECTOR_CENTRAL_TOKEN_FILE`.
- Kafka needs bootstrap servers, username and password file. REST and Kafka together are refused.
- Kafka CA is refused with `COLLECTOR_KAFKA_ALLOW_PLAINTEXT=true`.
- Resource settings are refused when resources are off or when there is no central instance.
- Volume usage needs PVCs in the selected kinds and requires HTTPS. Its CA file needs its URL.
- Old names are refused. Unknown `COLLECTOR_` names fail startup; Kubernetes Service-link names are ignored.
- Export connections refuse public addresses unless `COLLECTOR_EXPORT_ALLOW_EXTERNAL=true`.
  Plain HTTP is refused for public addresses even when external access is allowed.

## Examples

Each block is complete for the stated destination. For Kubernetes permissions and Secret mounts,
see [docs/README.md](docs/README.md). The examples need read access to pods, ReplicaSets, Jobs,
events and metrics in each monitored namespace. A `_FILE` setting needs the named Secret mounted
as a file; the standalone examples need no central Secret.

### Grafana: Loki, Tempo and Mimir, without authentication

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_URL=http://loki.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_TRACES_EXPORT_URL=http://tempo.monitoring.svc:4318/v1/traces
COLLECTOR_METRICS_ENABLED=true
COLLECTOR_METRICS_EXPORT_URL=http://mimir.monitoring.svc:8080/otlp/v1/metrics
COLLECTOR_EXPORT_TENANT=anonymous
```

Needs namespace read permissions and no Secret. Plain HTTP is for private service addresses only.
Mimir answers 401 without a tenant unless its multitenancy is off; use the tenant your Grafana
data sources read.

### Grafana with an Authorization file and a private CA

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_URL=https://loki.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_TRACES_EXPORT_URL=https://tempo.monitoring.svc:4318/v1/traces
COLLECTOR_METRICS_ENABLED=true
COLLECTOR_METRICS_EXPORT_URL=https://mimir.monitoring.svc:8080/otlp/v1/metrics
COLLECTOR_EXPORT_AUTHORIZATION_FILE=/var/run/secrets/grafana/authorization
COLLECTOR_EXPORT_CA_FILE=/var/run/secrets/grafana/ca.crt
```

Needs namespace read permissions and a Secret mounted at both export file paths.

### Grafana Cloud

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_URL=https://otlp-gateway.example.internal/otlp/v1/logs
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_TRACES_EXPORT_URL=https://otlp-gateway.example.internal/otlp/v1/traces
COLLECTOR_METRICS_EXPORT_URL=https://otlp-gateway.example.internal/otlp/v1/metrics
COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE=/var/run/secrets/grafana-cloud/logs-authorization
COLLECTOR_TRACES_EXPORT_AUTHORIZATION_FILE=/var/run/secrets/grafana-cloud/traces-authorization
COLLECTOR_METRICS_EXPORT_AUTHORIZATION_FILE=/var/run/secrets/grafana-cloud/metrics-authorization
COLLECTOR_LOGS_EXPORT_TENANT=logs-tenant
COLLECTOR_TRACES_EXPORT_TENANT=traces-tenant
COLLECTOR_METRICS_EXPORT_TENANT=metrics-tenant
COLLECTOR_EXPORT_ALLOW_EXTERNAL=true
```

Needs namespace read permissions and one Secret file per signal. Use the provider's real gateway
host and keep the destination HTTPS. If all signals share credentials, the shared authorization
file and tenant settings remain available.

### Central instance by REST

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_CENTRAL_URL=https://central.example.internal
COLLECTOR_CENTRAL_TOKEN_FILE=/var/run/secrets/central/token
```

Needs namespace read permissions and a Secret mounted at the central token path.

### Central instance by Kafka

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_KAFKA_BOOTSTRAP_SERVERS=kafka.monitoring.svc:9093
COLLECTOR_KAFKA_USERNAME=collector-prod
COLLECTOR_KAFKA_PASSWORD_FILE=/var/run/secrets/kafka/password
COLLECTOR_KAFKA_CA_FILE=/var/run/secrets/kafka/ca.crt
```

Needs namespace read permissions and a Secret for the Kafka password and CA files.

### Central instance plus Grafana

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_CENTRAL_URL=https://central.example.internal
COLLECTOR_CENTRAL_TOKEN_FILE=/var/run/secrets/central/token
COLLECTOR_CENTRAL_OTLP_URL=https://central.example.internal/otlp
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_LOGS_EXPORT_URL=https://loki.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_TRACES_EXPORT_URL=https://tempo.monitoring.svc:4318/v1/traces
COLLECTOR_METRICS_ENABLED=true
COLLECTOR_METRICS_EXPORT_URL=https://mimir.monitoring.svc:8080/otlp/v1/metrics
```

Needs namespace read permissions and a Secret for the central token. REST reuses it for central
OTLP; add `COLLECTOR_CENTRAL_OTLP_TOKEN_FILE` only when it differs.

### Metrics only

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_METRICS_EXPORT_URL=https://mimir.monitoring.svc:8080/otlp/v1/metrics
```

Needs namespace read permissions and no Secret.

### Logs and metrics without traces

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_URL=https://loki.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_METRICS_EXPORT_URL=https://mimir.monitoring.svc:8080/otlp/v1/metrics
```

Needs namespace read permissions and no Secret.

### Cluster resources and volume usage

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_CENTRAL_URL=https://central.example.internal
COLLECTOR_CENTRAL_TOKEN_FILE=/var/run/secrets/central/token
COLLECTOR_RESOURCES_ENABLED=true
COLLECTOR_RESOURCES_KINDS=persistentvolumeclaims,services,deployments
COLLECTOR_RESOURCES_VOLUME_USAGE_URL=https://prometheus.monitoring.svc
COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE=/var/run/secrets/prometheus/ca.crt
```

Needs namespace read permissions for the selected kinds and a Secret for the central token and
Prometheus CA. Volume usage also needs access to the namespace-scoped Prometheus API.

## Old names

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

The exported metrics and their labels are documented in [docs/README.md](docs/README.md). CPU is
an estimated cumulative counter, and `rate()` needs a window containing at least two samples.

The gates are `gofmt -l .`, `go mod verify`, `go mod tidy -diff`, `go vet ./...` and
`go test ./...` with at least 85% total coverage.

## License

MIT. See [LICENSE](LICENSE).
