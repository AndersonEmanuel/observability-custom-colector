# Validation

## End-to-end test

The kind test in [test/e2e](../test/e2e/) builds the collector and tiny Python, Go, and Node applications, then sends logs and traces through the collector to real Loki, Tempo, and Mimir instances. It also installs metrics-server, restricts the `apps` and `log-sentinel-collector` namespaces with Pod Security labels, checks the collector health and self-metrics endpoints, and verifies the fallback service name for an application without `OTEL_SERVICE_NAME`.

It proves local Kubernetes wiring, the real SDK protocol paths (HTTP and gRPC), log masking, basic metric delivery, readiness after a restart, and measured delivery counters during a Loki outage. It does not prove OpenShift behavior, SCC admission, production capacity, durable buffering, authentication, or NetworkPolicy enforcement: kind's default kindnet CNI does not enforce NetworkPolicy, although the policies are applied by the test.

Run from the repository root with Docker, kind, kubectl, and curl:

```bash
bash go/log-sentinel-collector/test/e2e/run.sh
```

Set `KEEP=1` to retain the cluster after the run. Set `REUSE=1` only when the named cluster already exists and is intended for this test.

## Results


