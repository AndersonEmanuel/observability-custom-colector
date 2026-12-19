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

For an optional persistent queue, review and apply the restricted-v2-compatible
`deploy/openshift/disk-queue-patch.yaml`; it mounts a bounded `emptyDir` at
`/var/lib/log-sentinel-collector/queue` and sets `COLLECTOR_EXPORT_QUEUE_DIRECTORY`.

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
| `COLLECTOR_EXPORT_QUEUE_DIRECTORY` | `export.queue-directory` | none | Directory path | Optional persistent queue root; use an emptyDir or PVC. |
| `COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY` | `logs.export.queue-directory` | shared value | Directory path | Logs persistent queue root. |
| `COLLECTOR_TRACES_EXPORT_QUEUE_DIRECTORY` | `traces.export.queue-directory` | shared value | Directory path | Traces persistent queue root. |
| `COLLECTOR_METRICS_EXPORT_QUEUE_DIRECTORY` | `metrics.export.queue-directory` | shared value | Directory path | Metrics persistent queue root. |

Indexed fan-out settings use the same row for each signal and destination index (0 through 3):

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_LOGS_EXPORT_0_URL` | `logs.export[0].url` | none | HTTP or HTTPS URL | First logs destination. |
| `COLLECTOR_LOGS_EXPORT_0_AUTHORIZATION_FILE` | `logs.export[0].authorization-file` | signal/shared value | File path | First logs destination authorization. |
| `COLLECTOR_LOGS_EXPORT_0_TENANT` | `logs.export[0].tenant` | signal/shared value | Printable ASCII | First logs destination tenant. |
| `COLLECTOR_LOGS_EXPORT_0_CA_FILE` | `logs.export[0].ca-file` | shared value | File path | First logs destination CA bundle. |
| `COLLECTOR_LOGS_EXPORT_1_URL` | `logs.export[1].url` | none | HTTP or HTTPS URL | Second logs destination. |
| `COLLECTOR_LOGS_EXPORT_1_AUTHORIZATION_FILE` | `logs.export[1].authorization-file` | signal/shared value | File path | Second logs destination authorization. |
| `COLLECTOR_LOGS_EXPORT_1_TENANT` | `logs.export[1].tenant` | signal/shared value | Printable ASCII | Second logs destination tenant. |
| `COLLECTOR_LOGS_EXPORT_1_CA_FILE` | `logs.export[1].ca-file` | shared value | File path | Second logs destination CA bundle. |
| `COLLECTOR_LOGS_EXPORT_2_URL` | `logs.export[2].url` | none | HTTP or HTTPS URL | Third logs destination. |
| `COLLECTOR_LOGS_EXPORT_2_AUTHORIZATION_FILE` | `logs.export[2].authorization-file` | signal/shared value | File path | Third logs destination authorization. |
| `COLLECTOR_LOGS_EXPORT_2_TENANT` | `logs.export[2].tenant` | signal/shared value | Printable ASCII | Third logs destination tenant. |
| `COLLECTOR_LOGS_EXPORT_2_CA_FILE` | `logs.export[2].ca-file` | shared value | File path | Third logs destination CA bundle. |
| `COLLECTOR_LOGS_EXPORT_3_URL` | `logs.export[3].url` | none | HTTP or HTTPS URL | Fourth logs destination. |
| `COLLECTOR_LOGS_EXPORT_3_AUTHORIZATION_FILE` | `logs.export[3].authorization-file` | signal/shared value | File path | Fourth logs destination authorization. |
| `COLLECTOR_LOGS_EXPORT_3_TENANT` | `logs.export[3].tenant` | signal/shared value | Printable ASCII | Fourth logs destination tenant. |
| `COLLECTOR_LOGS_EXPORT_3_CA_FILE` | `logs.export[3].ca-file` | shared value | File path | Fourth logs destination CA bundle. |
| `COLLECTOR_TRACES_EXPORT_0_URL` | `traces.export[0].url` | none | HTTP or HTTPS URL | First traces destination. |
| `COLLECTOR_TRACES_EXPORT_0_AUTHORIZATION_FILE` | `traces.export[0].authorization-file` | signal/shared value | File path | First traces destination authorization. |
| `COLLECTOR_TRACES_EXPORT_0_TENANT` | `traces.export[0].tenant` | signal/shared value | Printable ASCII | First traces destination tenant. |
| `COLLECTOR_TRACES_EXPORT_0_CA_FILE` | `traces.export[0].ca-file` | shared value | File path | First traces destination CA bundle. |
| `COLLECTOR_TRACES_EXPORT_1_URL` | `traces.export[1].url` | none | HTTP or HTTPS URL | Second traces destination. |
| `COLLECTOR_TRACES_EXPORT_1_AUTHORIZATION_FILE` | `traces.export[1].authorization-file` | signal/shared value | File path | Second traces destination authorization. |
| `COLLECTOR_TRACES_EXPORT_1_TENANT` | `traces.export[1].tenant` | signal/shared value | Printable ASCII | Second traces destination tenant. |
| `COLLECTOR_TRACES_EXPORT_1_CA_FILE` | `traces.export[1].ca-file` | shared value | File path | Second traces destination CA bundle. |
| `COLLECTOR_TRACES_EXPORT_2_URL` | `traces.export[2].url` | none | HTTP or HTTPS URL | Third traces destination. |
| `COLLECTOR_TRACES_EXPORT_2_AUTHORIZATION_FILE` | `traces.export[2].authorization-file` | signal/shared value | File path | Third traces destination authorization. |
| `COLLECTOR_TRACES_EXPORT_2_TENANT` | `traces.export[2].tenant` | signal/shared value | Printable ASCII | Third traces destination tenant. |
| `COLLECTOR_TRACES_EXPORT_2_CA_FILE` | `traces.export[2].ca-file` | shared value | File path | Third traces destination CA bundle. |
| `COLLECTOR_TRACES_EXPORT_3_URL` | `traces.export[3].url` | none | HTTP or HTTPS URL | Fourth traces destination. |
| `COLLECTOR_TRACES_EXPORT_3_AUTHORIZATION_FILE` | `traces.export[3].authorization-file` | signal/shared value | File path | Fourth traces destination authorization. |
| `COLLECTOR_TRACES_EXPORT_3_TENANT` | `traces.export[3].tenant` | signal/shared value | Printable ASCII | Fourth traces destination tenant. |
| `COLLECTOR_TRACES_EXPORT_3_CA_FILE` | `traces.export[3].ca-file` | shared value | File path | Fourth traces destination CA bundle. |
| `COLLECTOR_METRICS_EXPORT_0_URL` | `metrics.export[0].url` | none | HTTP or HTTPS URL | First metrics destination. |
| `COLLECTOR_METRICS_EXPORT_0_AUTHORIZATION_FILE` | `metrics.export[0].authorization-file` | signal/shared value | File path | First metrics destination authorization. |
| `COLLECTOR_METRICS_EXPORT_0_TENANT` | `metrics.export[0].tenant` | signal/shared value | Printable ASCII | First metrics destination tenant. |
| `COLLECTOR_METRICS_EXPORT_0_CA_FILE` | `metrics.export[0].ca-file` | shared value | File path | First metrics destination CA bundle. |
| `COLLECTOR_METRICS_EXPORT_1_URL` | `metrics.export[1].url` | none | HTTP or HTTPS URL | Second metrics destination. |
| `COLLECTOR_METRICS_EXPORT_1_AUTHORIZATION_FILE` | `metrics.export[1].authorization-file` | signal/shared value | File path | Second metrics destination authorization. |
| `COLLECTOR_METRICS_EXPORT_1_TENANT` | `metrics.export[1].tenant` | signal/shared value | Printable ASCII | Second metrics destination tenant. |
| `COLLECTOR_METRICS_EXPORT_1_CA_FILE` | `metrics.export[1].ca-file` | shared value | File path | Second metrics destination CA bundle. |
| `COLLECTOR_METRICS_EXPORT_2_URL` | `metrics.export[2].url` | none | HTTP or HTTPS URL | Third metrics destination. |
| `COLLECTOR_METRICS_EXPORT_2_AUTHORIZATION_FILE` | `metrics.export[2].authorization-file` | signal/shared value | File path | Third metrics destination authorization. |
| `COLLECTOR_METRICS_EXPORT_2_TENANT` | `metrics.export[2].tenant` | signal/shared value | Printable ASCII | Third metrics destination tenant. |
| `COLLECTOR_METRICS_EXPORT_2_CA_FILE` | `metrics.export[2].ca-file` | shared value | File path | Third metrics destination CA bundle. |
| `COLLECTOR_METRICS_EXPORT_3_URL` | `metrics.export[3].url` | none | HTTP or HTTPS URL | Fourth metrics destination. |
| `COLLECTOR_METRICS_EXPORT_3_AUTHORIZATION_FILE` | `metrics.export[3].authorization-file` | signal/shared value | File path | Fourth metrics destination authorization. |
| `COLLECTOR_METRICS_EXPORT_3_TENANT` | `metrics.export[3].tenant` | signal/shared value | Printable ASCII | Fourth metrics destination tenant. |
| `COLLECTOR_METRICS_EXPORT_3_CA_FILE` | `metrics.export[3].ca-file` | shared value | File path | Fourth metrics destination CA bundle. |
| `COLLECTOR_LOGS_EXPORT_0_QUEUE_DIRECTORY` | `logs.export[0].queue-directory` | signal/shared value | Directory path | First logs persistent queue root. |
| `COLLECTOR_LOGS_EXPORT_1_QUEUE_DIRECTORY` | `logs.export[1].queue-directory` | signal/shared value | Directory path | Second logs persistent queue root. |
| `COLLECTOR_LOGS_EXPORT_2_QUEUE_DIRECTORY` | `logs.export[2].queue-directory` | signal/shared value | Directory path | Third logs persistent queue root. |
| `COLLECTOR_LOGS_EXPORT_3_QUEUE_DIRECTORY` | `logs.export[3].queue-directory` | signal/shared value | Directory path | Fourth logs persistent queue root. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_DIRECTORY` | `traces.export[0].queue-directory` | signal/shared value | Directory path | First traces persistent queue root. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_DIRECTORY` | `traces.export[1].queue-directory` | signal/shared value | Directory path | Second traces persistent queue root. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_DIRECTORY` | `traces.export[2].queue-directory` | signal/shared value | Directory path | Third traces persistent queue root. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_DIRECTORY` | `traces.export[3].queue-directory` | signal/shared value | Directory path | Fourth traces persistent queue root. |
| `COLLECTOR_METRICS_EXPORT_0_QUEUE_DIRECTORY` | `metrics.export[0].queue-directory` | signal/shared value | Directory path | First metrics persistent queue root. |
| `COLLECTOR_METRICS_EXPORT_1_QUEUE_DIRECTORY` | `metrics.export[1].queue-directory` | signal/shared value | Directory path | Second metrics persistent queue root. |
| `COLLECTOR_METRICS_EXPORT_2_QUEUE_DIRECTORY` | `metrics.export[2].queue-directory` | signal/shared value | Directory path | Third metrics persistent queue root. |
| `COLLECTOR_METRICS_EXPORT_3_QUEUE_DIRECTORY` | `metrics.export[3].queue-directory` | signal/shared value | Directory path | Fourth metrics persistent queue root. |

Each indexed destination also accepts `COLLECTOR_<SIGNAL>_EXPORT_<N>_QUEUE_DIRECTORY`.
`QUEUE_DIRECTORY` follows destination, signal, shared and default fallback order. When set, the
collector creates `<signal>-<index>` directories below it, persists length-prefixed CRC-32C
records, replays them after restart, and refuses a second collector using the same root. The
directory is mode 0700 and queue files are mode 0600. `COLLECTOR_EXPORT_QUEUE_MAX_SIZE` (or its
destination/signal override) is 256KB to 1GB and bounds on-disk records.

Concrete indexed setting names are `COLLECTOR_LOGS_EXPORT_0_QUEUE_DIRECTORY`,
`COLLECTOR_LOGS_EXPORT_1_QUEUE_DIRECTORY`, `COLLECTOR_LOGS_EXPORT_2_QUEUE_DIRECTORY`,
`COLLECTOR_LOGS_EXPORT_3_QUEUE_DIRECTORY`, `COLLECTOR_TRACES_EXPORT_0_QUEUE_DIRECTORY`,
`COLLECTOR_TRACES_EXPORT_1_QUEUE_DIRECTORY`, `COLLECTOR_TRACES_EXPORT_2_QUEUE_DIRECTORY`,
`COLLECTOR_TRACES_EXPORT_3_QUEUE_DIRECTORY`, `COLLECTOR_METRICS_EXPORT_0_QUEUE_DIRECTORY`,
`COLLECTOR_METRICS_EXPORT_1_QUEUE_DIRECTORY`, `COLLECTOR_METRICS_EXPORT_2_QUEUE_DIRECTORY`, and
`COLLECTOR_METRICS_EXPORT_3_QUEUE_DIRECTORY`.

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

The optional queue setting is also accepted on each legacy signal destination as
`COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY`, `COLLECTOR_TRACES_EXPORT_QUEUE_DIRECTORY`, or
`COLLECTOR_METRICS_EXPORT_QUEUE_DIRECTORY`. Indexed names are
`COLLECTOR_LOGS_EXPORT_0_QUEUE_DIRECTORY` through `_3_`, and equivalently for traces and metrics.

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

### Two Loki, Tempo and Mimir destinations

```text
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_0_URL=http://loki-team.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_LOGS_EXPORT_1_URL=http://loki-central.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_TRACES_EXPORT_0_URL=http://tempo-team.monitoring.svc:4318/v1/traces
COLLECTOR_TRACES_EXPORT_1_URL=http://tempo-central.monitoring.svc:4318/v1/traces
COLLECTOR_METRICS_EXPORT_0_URL=http://mimir-team.monitoring.svc:8080/otlp/v1/metrics
COLLECTOR_METRICS_EXPORT_1_URL=http://mimir-central.monitoring.svc:8080/otlp/v1/metrics
COLLECTOR_LOGS_EXPORT_0_TENANT=team
COLLECTOR_LOGS_EXPORT_1_TENANT=central
COLLECTOR_TRACES_EXPORT_0_TENANT=team
COLLECTOR_TRACES_EXPORT_1_TENANT=central
COLLECTOR_METRICS_EXPORT_0_TENANT=team
COLLECTOR_METRICS_EXPORT_1_TENANT=central
```

Each batch is sent to both destinations. Configure indexes contiguously from 0; each destination
has its own 4 MiB queue and endpoint-labelled metrics.

#### Per-destination sub-settings

Every setting below is accepted as `COLLECTOR_<SIGNAL>_EXPORT_<N>_<NAME>`, with the same
`COLLECTOR_<SIGNAL>_EXPORT_<NAME>` and `COLLECTOR_EXPORT_<NAME>` fallbacks. The single URL form
uses the signal and shared values. The first matching value wins.

| Name | Default | Allowed values/range | Meaning |
| --- | --- | --- | --- |
| `AUTHORIZATION_FILE` | none | file path, at most 64 KiB | Authorization header value. |
| `TENANT` | none | printable ASCII, at most 256 characters | `X-Scope-OrgID`. |
| `CA_FILE` | system roots | PEM file, at most 64 KiB | Additional server CA bundle. |
| `CLIENT_CERTIFICATE_FILE` + `CLIENT_KEY_FILE` | none | PEM files, each at most 64 KiB; both or neither | Mutual TLS client identity. |
| `HEADERS_FILE` | none | up to 16 `Name: value` lines, 8 KiB total | Additional safe request headers. |
| `TIMEOUT` | `30s` | duration from `1s` to `60s` | Per-request timeout. |
| `RETRY_ENABLED` | `true` | `true` or `false` | Retry 429, 5xx and connection errors. |
| `RETRY_INITIAL_INTERVAL` | `5s` | duration from `1s` to `1m` | Initial exponential-backoff interval. |
| `RETRY_MAX_INTERVAL` | `30s` | initial interval to `5m` | Backoff cap; Retry-After is capped here. |
| `RETRY_MAX_ELAPSED_TIME` | `5m` | `0s` or up to `24h` | Maximum retry time; `0s` means forever. |
| `COMPRESSION` | `gzip` | `none` or `gzip` | Body encoding; gzip sets `Content-Encoding: gzip`. |
| `QUEUE_MAX_SIZE` | `4MB` | `256KB` to `64MB` | Bounded bytes retained by this queue. |
| `SENDERS` | `4` | integer `1` to `16` | Parallel consumers; ordering is not guaranteed. |
| `ALLOW_EXTERNAL` | `false` | `true` or `false` | Allow HTTPS public destinations. |

The concrete shared, signal and indexed variable names are listed here so deployments can copy them directly:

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

For example, the second Loki uses mutual TLS and a headers file while the other destinations use
their own settings:

```text
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_LOGS_EXPORT_0_URL=http://loki-team.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_LOGS_EXPORT_1_URL=https://loki-central.example/otlp/v1/logs
COLLECTOR_LOGS_EXPORT_1_CLIENT_CERTIFICATE_FILE=/var/run/secrets/grafana/client.crt
COLLECTOR_LOGS_EXPORT_1_CLIENT_KEY_FILE=/var/run/secrets/grafana/client.key
COLLECTOR_LOGS_EXPORT_1_HEADERS_FILE=/var/run/secrets/grafana/headers.txt
COLLECTOR_LOGS_EXPORT_1_ALLOW_EXTERNAL=true
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_TRACES_EXPORT_0_URL=http://tempo-team.monitoring.svc:4318/v1/traces
COLLECTOR_TRACES_EXPORT_1_URL=https://tempo-central.example/v1/traces
COLLECTOR_METRICS_EXPORT_0_URL=http://mimir-team.monitoring.svc:8080/otlp/v1/metrics
COLLECTOR_METRICS_EXPORT_1_URL=https://mimir-central.example/otlp/v1/metrics
COLLECTOR_EXPORT_COMPRESSION=gzip
COLLECTOR_METRICS_EXPORT_1_COMPRESSION=none
COLLECTOR_EXPORT_ALLOW_EXTERNAL=true
```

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
