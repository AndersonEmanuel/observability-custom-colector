# Collector end-to-end validation

This test creates a disposable kind cluster named `log-sentinel-e2e`, builds the
collector and three OpenTelemetry applications, and checks real Loki, Tempo,
Mimir, and metrics-server integrations. It also exercises a restricted Pod
Security namespace and measures delivery during a destination outage and a
collector restart.

The test needs Docker, kind, kubectl, curl, and a working internet connection for
the pinned container images and application packages. Run it from the repository
root:

```bash
bash go/log-sentinel-collector/test/e2e/run.sh
```

Use `REUSE=1` only for an existing cluster with this test's name, and `KEEP=1`
to retain the cluster for investigation. `run.sh` prints a step before each
operation and prints collector and component logs after a failure. The default
kind CNI (`kindnet`) does not enforce NetworkPolicy; the policies are still
applied so that the manifests remain reviewable and can be tested with a CNI
that enforces them.

The test proves the collector's wiring, OTLP SDK compatibility, service-name
fallback, masking, basic Kubernetes metrics, readiness after restart, and
observed loss counters in this local kind topology. It does not prove OpenShift
behavior, SCC admission, NetworkPolicy enforcement by kindnet, production
capacity, durable buffering, or Grafana Cloud authentication.

