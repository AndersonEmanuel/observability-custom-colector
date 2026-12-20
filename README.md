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
applying. `scripts/namespaces.sh` prints validated Role and RoleBinding YAML and trace-label
commands for namespace onboarding without contacting the cluster.

For an optional persistent queue, review and apply the restricted-v2-compatible
`deploy/openshift/disk-queue-patch.yaml`; it mounts a bounded `emptyDir` at
`/var/lib/log-sentinel-collector/queue` and sets `COLLECTOR_EXPORT_QUEUE_DIRECTORY`.

When enabled, `/metrics` on the health port serves Prometheus text format 0.0.4. The metrics
signal also includes container resource requests, pod phase, last termination reason, and
Deployment and StatefulSet replica families. OTLP/gRPC traces use port 4317 by default; the
HTTP receiver uses 4318.

Every `/metrics` sample and every OTLP self-metric data point carries a `cluster` label from
`COLLECTOR_CLUSTER_NAME`. Use a distinct name per cluster. The endpoint exposes delivery
counters, queue size, cycle duration and results, trace and log counts, and build info
under the `log_sentinel_collector_` prefix.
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
| `COLLECTOR_SELF_METRICS_ENABLED` | `self.metrics.enabled` | `true` | `true`, `false` | Expose collector metrics on the health port and send them with the metrics signal. |
| `COLLECTOR_METRICS_KUBE_STATE_ENABLED` | `metrics.kube-state-enabled` | `true` | `true`, `false` | Send the kube-state-metrics families, which need no metrics-server. |
| `COLLECTOR_METRICS_KUBE_STATE_RESOURCES` | `metrics.kube-state-resources` | `pods,deployments,statefulsets` | Each once: `pods`, `deployments`, `statefulsets`, `daemonsets`, `replicasets`, `jobs`, `cronjobs`, `horizontalpodautoscalers`, `poddisruptionbudgets`, `persistentvolumeclaims`, `services`, `endpointslices`, `resourcequotas`, `deploymentconfigs` | Resources the state families come from; each needs `list` and `watch` RBAC. |
| `COLLECTOR_METRICS_USAGE_ENABLED` | `metrics.usage-enabled` | `true` | `true`, `false` | Read container CPU and memory from metrics-server. |
| `COLLECTOR_METRICS_USAGE_SOURCE` | `metrics.usage-source` | `metrics-server` | `metrics-server` | Source of container usage. |
| `COLLECTOR_SELF_METRICS_INTERVAL` | `self.metrics-interval` | `60s` | `5s` to `1h` | How often the self metrics are sent, independently of the cycle (Alloy's scrape interval). |

### Logs

The collector follows regular, init and ephemeral containers. It drains terminated runs, including
Jobs discovered after completion, and remembers clean EOF in the positions file when configured.
An open response can drain for 15 seconds after removal. Pod and container exclusions still apply.

Extracted fields become masked OTLP string attributes and Loki structured metadata. The limit is
16 attributes, 512 bytes per value and 2 KiB of keys and values per record. Use `COLLECTOR_LOGS_ATTRIBUTES`
to select a subset. Trusted identity keys are reserved. Extract `trace_id` and `span_id` for native
correlation using nonzero hexadecimal IDs of 32 and 16 digits respectively.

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
| `COLLECTOR_LOGS_ROTATION_DETECTION` | `logs.rotation-detection` | `auto` | `auto`, `always`, `disabled` | Reopen silent streams; `auto` only before Kubernetes 1.29. |
| `COLLECTOR_LOGS_EXCLUDE_CONTAINERS` | `logs.exclude-containers` | none | At most 50 names or prefixes ending in `*` | Containers whose logs are not read. |
| `COLLECTOR_LOGS_EXCLUDE_PODS` | `logs.exclude-pods` | none | At most 50 names or prefixes ending in `*` | Pods whose logs are not read. |
| `COLLECTOR_LOGS_MIN_LEVEL` | `logs.min-level` | none | `trace`, `debug`, `info`, `warn`, `error`, `fatal` | Drop detected lines below this level; unknown levels are kept. |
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
| `COLLECTOR_HEALTH_PORT` | `health.port` | `8081` | `1024` to `65535`, different from trace port | Private `/livez` and `/readyz` HTTP endpoints. |
| `COLLECTOR_HEALTH_BIND_ADDRESS` | `health.bind-address` | every address | IP address | Address of the health listener, such as `127.0.0.1`. |

The health port is not exposed by a Service. `/livez` and `/readyz` accept GET and HEAD and return
`ok` (200) or `not ready` (503). Readiness includes fixed component details when degraded.
Discovery and the enabled trace receiver must be ready. Log failures set `component_healthy{component="logs"}`
to zero. They fail readiness only after two minutes with targets and no successful stream.
`/livez` fails when no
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
collector creates one `<signal>-<identity>` directory per destination below it (see Delivery like
Alloy), writes one CRC-32C file per admitted batch, replays them after restart, and refuses a second
collector using the same root. The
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
`log-sentinel.io/traces=enabled`. Use the namespace commands in the
[OpenShift example](deploy/openshift/README.md) to grant the collector a read-only Role and
add the trace label.
Applications must generate traces through environment variables, an agent, or the OpenTelemetry
Operator.

A span with a malformed or all-zero parent span ID is forwarded as a root span. Repairs are counted
in `log_sentinel_collector_trace_spans_repaired_total{reason="invalid_parent"}`.

## Turning traces off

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
has its own queue (10 MiB for logs, 4 MiB for traces and metrics) and endpoint-labelled metrics.

### Delivery like Alloy

Behavior, defaults per signal and metrics: see docs/README.md, section Delivery like Alloy.

| Variable | Property | Default | Allowed values | Meaning |
| --- | --- | --- | --- | --- |
| `COLLECTOR_EXPORT_MEMORY_MAX_SIZE` | `export.memory-max-size` | none | 4MB to 4GB | Optional memory envelope for all export queues, in-flight and compressed requests; when set, startup fails if the configured queues need more. Without it, as in Alloy, each queue keeps its own bound. |
| `COLLECTOR_EXPORT_NAME` | `export.name` | none | 1 to 128 printable ASCII characters, no spaces | Shared value. Stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_EXPORT_QUEUE_MAX_ITEMS` | `export.queue-max-items` | 4096 logs, 1000 traces, 4096 metrics | integer 1 to 16384 | Shared value. Queued batches per destination, split evenly between its senders. |
| `COLLECTOR_EXPORT_QUEUE_DRAIN_TIMEOUT` | `export.queue-drain-timeout` | 15s | duration from 0s to 5m | Shared value. How long Close keeps sending queued data before it cancels. |
| `COLLECTOR_EXPORT_QUEUE_BLOCK_ON_OVERFLOW` | `export.queue-block-on-overflow` | true | true or false | Shared value. A full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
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
| `COLLECTOR_TRACES_EXPORT_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export.queue-block-on-overflow` | true | true or false | A full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_TRACES_EXPORT_WAL_ENABLED` | `traces.export.wal-enabled` | QUEUE_DIRECTORY is set | true or false, matching QUEUE_DIRECTORY | Alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_WAL_MAX_SEGMENT_AGE` | `traces.export.wal-max-segment-age` | 1h | duration from 1m to 720h | Disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_ENABLE_HTTP2` | `traces.export.enable-http2` | true | true or false | Negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_RETRY_ON_HTTP_429` | `traces.export.retry-on-http-429` | true | true or false | Retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_RETRY_MAX_RETRIES` | `traces.export.retry-max-retries` | 0 | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_0_NAME` | `traces.export[0].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | First traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_MAX_ITEMS` | `traces.export[0].queue-max-items` | signal/shared value | integer 1 to 16384 | First traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_DRAIN_TIMEOUT` | `traces.export[0].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | First traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_0_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[0].queue-block-on-overflow` | signal/shared value | true or false | First traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_TRACES_EXPORT_0_WAL_ENABLED` | `traces.export[0].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | First traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_0_WAL_MAX_SEGMENT_AGE` | `traces.export[0].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | First traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_0_ENABLE_HTTP2` | `traces.export[0].enable-http2` | signal/shared value | true or false | First traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_ON_HTTP_429` | `traces.export[0].retry-on-http-429` | signal/shared value | true or false | First traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_0_RETRY_MAX_RETRIES` | `traces.export[0].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | First traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_1_NAME` | `traces.export[1].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Second traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_MAX_ITEMS` | `traces.export[1].queue-max-items` | signal/shared value | integer 1 to 16384 | Second traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_DRAIN_TIMEOUT` | `traces.export[1].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Second traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_1_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[1].queue-block-on-overflow` | signal/shared value | true or false | Second traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_TRACES_EXPORT_1_WAL_ENABLED` | `traces.export[1].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Second traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_1_WAL_MAX_SEGMENT_AGE` | `traces.export[1].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Second traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_1_ENABLE_HTTP2` | `traces.export[1].enable-http2` | signal/shared value | true or false | Second traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_ON_HTTP_429` | `traces.export[1].retry-on-http-429` | signal/shared value | true or false | Second traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_1_RETRY_MAX_RETRIES` | `traces.export[1].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Second traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_2_NAME` | `traces.export[2].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Third traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_MAX_ITEMS` | `traces.export[2].queue-max-items` | signal/shared value | integer 1 to 16384 | Third traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_DRAIN_TIMEOUT` | `traces.export[2].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Third traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_2_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[2].queue-block-on-overflow` | signal/shared value | true or false | Third traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
| `COLLECTOR_TRACES_EXPORT_2_WAL_ENABLED` | `traces.export[2].wal-enabled` | signal/shared value | true or false, matching QUEUE_DIRECTORY | Third traces destination: alloy name for the disk queue; must agree with QUEUE_DIRECTORY. |
| `COLLECTOR_TRACES_EXPORT_2_WAL_MAX_SEGMENT_AGE` | `traces.export[2].wal-max-segment-age` | signal/shared value | duration from 1m to 720h | Third traces destination: disk records older than this are dropped as expired. |
| `COLLECTOR_TRACES_EXPORT_2_ENABLE_HTTP2` | `traces.export[2].enable-http2` | signal/shared value | true or false | Third traces destination: negotiate HTTP/2 over TLS. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_ON_HTTP_429` | `traces.export[2].retry-on-http-429` | signal/shared value | true or false | Third traces destination: retry HTTP 429; false drops the batch as rate_limited. |
| `COLLECTOR_TRACES_EXPORT_2_RETRY_MAX_RETRIES` | `traces.export[2].retry-max-retries` | signal/shared value | integer 0 to 1000; 0 needs a RETRY_MAX_ELAPSED_TIME | Third traces destination: total HTTP attempts of one batch (Alloy max_retries). |
| `COLLECTOR_TRACES_EXPORT_3_NAME` | `traces.export[3].name` | signal/shared value | 1 to 128 printable ASCII characters, no spaces | Fourth traces destination: stable queue identity; without it the URL and tenant identify the disk queue. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_MAX_ITEMS` | `traces.export[3].queue-max-items` | signal/shared value | integer 1 to 16384 | Fourth traces destination: queued batches per destination, split evenly between its senders. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_DRAIN_TIMEOUT` | `traces.export[3].queue-drain-timeout` | signal/shared value | duration from 0s to 5m | Fourth traces destination: how long Close keeps sending queued data before it cancels. |
| `COLLECTOR_TRACES_EXPORT_3_QUEUE_BLOCK_ON_OVERFLOW` | `traces.export[3].queue-block-on-overflow` | signal/shared value | true or false | Fourth traces destination: a full queue blocks SubmitLogs/SubmitTraces; false drops and counts queue_is_full. |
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
| `TIMEOUT` | `10s` logs, `30s` traces and metrics | duration from `1s` to `60s` | Per-attempt timeout. |
| `RETRY_ENABLED` | `true` | `true` or `false` | Retry 429, 5xx (logs) or 502/503/504 (traces, metrics) and connection errors. |
| `RETRY_INITIAL_INTERVAL` | `500ms` logs, `5s` traces and metrics | duration from `500ms` to `1m` | Initial backoff interval. |
| `RETRY_MAX_INTERVAL` | `5m` logs, `30s` traces and metrics | initial interval to `5m` | Backoff cap; Retry-After is capped here. |
| `RETRY_MAX_ELAPSED_TIME` | `0s` logs, `5m` traces and metrics | `0s` or up to `24h` | Maximum retry time; `0s` means only `RETRY_MAX_RETRIES` bounds the attempts. |
| `COMPRESSION` | `gzip` | `none` or `gzip` | Body encoding; gzip sets `Content-Encoding: gzip`. |
| `QUEUE_MAX_SIZE` | `10MB` logs, `4MB` traces and metrics | `256KB` to `1GB`, at least 64KB per sender | Bytes retained by this destination, in memory or on disk. |
| `SENDERS` | `1` logs, `10` traces, `4` metrics | integer `1` to `16` | Shards, each with one ordered worker; a stream stays on one shard. |
| `ALLOW_EXTERNAL` | `false` | `true` or `false` | Allow HTTPS public destinations. |

The concrete shared, signal and indexed variable names are listed here so deployments can copy them directly:

#### Retry and sender variables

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
