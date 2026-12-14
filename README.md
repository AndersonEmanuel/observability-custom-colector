# Log Sentinel collector

This repository is a small Go collector for Kubernetes metrics, container logs and traces.
It can send data to Log Sentinel or directly to Grafana-compatible OTLP destinations.

Build the image from this directory:

```bash
docker build -t log-sentinel-collector:dev .
```

The smallest Grafana example needs a cluster name, monitored namespaces and these settings:

```text
COLLECTOR_CLUSTER_NAME=prod-a
COLLECTOR_KUBERNETES_NAMESPACES=shop
COLLECTOR_LOGS_ENABLED=true
COLLECTOR_TRACES_ENABLED=true
COLLECTOR_METRICS_ENABLED=true
COLLECTOR_TRACES_PORT=4318
COLLECTOR_EXPORT_LOGS_URL=http://loki.monitoring.svc:3100/otlp/v1/logs
COLLECTOR_EXPORT_TRACES_URL=http://tempo.monitoring.svc:4318/v1/traces
COLLECTOR_EXPORT_METRICS_URL=http://mimir.monitoring.svc:8080/otlp/v1/metrics
```

See [docs/README.md](docs/README.md) for all settings, security notes and operations.

The exported metrics and their labels are documented in [docs/README.md](docs/README.md). CPU is an
estimated cumulative counter, and `rate()` needs a window containing at least two samples.

The gates are `gofmt -l .`, `go mod verify`, `go mod tidy -diff`, `go vet ./...` and
`go test ./...` with at least 85% total coverage.
