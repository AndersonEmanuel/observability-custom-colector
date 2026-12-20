package collector

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/metricpoint"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const richPodJSON = `{
	"metadata": {"name": "pay-1", "namespace": "shop", "uid": "u1", "creationTimestamp": "2026-12-10T10:00:00Z",
		"ownerReferences": [{"kind": "ReplicaSet", "name": "pay-7d9f8", "uid": "rs", "controller": true}]},
	"spec": {"nodeName": "node-1",
		"initContainers": [{"name": "init"}],
		"containers": [
			{"name": "app", "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"memory": "512M", "cpu": "250m"}}},
			{"name": "sidecar"}]},
	"status": {"phase": "Running", "qosClass": "Burstable", "startTime": "2026-12-10T10:00:05Z",
		"conditions": [{"type": "Ready", "status": "False"}, {"type": "PodScheduled", "status": "True"}],
		"initContainerStatuses": [{"name": "init", "state": {"terminated": {"reason": "Completed", "exitCode": 0}}}],
		"containerStatuses": [
			{"name": "app", "image": "registry/pay:1", "ready": true, "restartCount": 2,
				"state": {"running": {"startedAt": "2026-12-10T10:01:00Z"}},
				"lastState": {"terminated": {"reason": "<script>", "exitCode": 137, "finishedAt": "2026-12-10T10:00:59Z"}}},
			{"name": "sidecar", "state": {"waiting": {"reason": "CrashLoopBackOff"}}}]}}`

func findPoint(points []metricpoint.Point, name string, labels ...string) (metricpoint.Point, bool) {
	for _, point := range points {
		if point.Name != name {
			continue
		}
		matched := true
		for index := 0; index+1 < len(labels); index += 2 {
			if !slices.Contains(point.Labels, metricpoint.Label{Name: labels[index], Value: labels[index+1]}) {
				matched = false
			}
		}
		if matched {
			return point, true
		}
	}
	return metricpoint.Point{}, false
}

func expectPoint(t *testing.T, points []metricpoint.Point, want float64, name string, labels ...string) {
	t.Helper()
	point, ok := findPoint(points, name, labels...)
	if !ok || point.Value != want {
		t.Errorf("%s %v: got %v (found %v), want %v", name, labels, point.Value, ok, want)
	}
}

func richSnapshot(t *testing.T) kube.Snapshot {
	replicas := int64(5)
	statefulSet := kube.StateObject{Kind: "statefulsets"}
	statefulSet.Metadata = kube.Metadata{Name: "db", Namespace: "shop", Generation: 4}
	statefulSet.Spec.Replicas = &replicas
	statefulSet.Status.ReadyReplicas, statefulSet.Status.AvailableReplicas, statefulSet.Status.UpdatedReplicas = 4, 2, 3
	statefulSet.Status.ObservedGeneration = 3
	return kube.Snapshot{
		Pods: []kube.Pod{parse[kube.Pod](t, richPodJSON)},
		Owners: kube.Controllers{"rs": {Name: "pay-7d9f8", Namespace: "shop", OwnerReferences: []kube.Owner{
			{Kind: "Deployment", Name: "pay", UID: "dep", Controller: true}}}},
		States: []kube.StateObject{statefulSet,
			parse[kube.StateObject](t, `{"metadata":{"name":"web","namespace":"shop","generation":2},
				"spec":{"replicas":3},"status":{"replicas":3,"availableReplicas":2,"readyReplicas":3,"updatedReplicas":1,
				"unavailableReplicas":1,"conditions":[{"type":"Available","status":"True"},{"type":"Bogus","status":"True"}]}}`)},
		MetricsIn: map[string]bool{"shop": true},
		Usage: map[kube.ContainerKey]kube.Usage{
			{Namespace: "shop", Pod: "pay-1", Container: "app"}: {MemoryBytes: 32 << 20, CPUMillicores: 500,
				PodUID: "u1", Timestamp: now.Add(-time.Second), Window: 15 * time.Second},
		},
	}
}

func TestStateMetricsNeedNoMetricsServerAndKeepTheirMeaning(t *testing.T) {
	state := richSnapshot(t)
	state.States[1].Kind = "deployments"
	points, dropped, missing := statePoints("prod-a", state, now, newCPUEstimator())
	if dropped != 0 || missing != 1 { // the sidecar has no usage: counted, never sent as 0
		t.Fatalf("dropped %d, missing %d", dropped, missing)
	}
	// The StatefulSet values keep their own meaning: ready is not available.
	expectPoint(t, points, 5, "kube_statefulset_replicas", "statefulset", "db")
	expectPoint(t, points, 4, "kube_statefulset_status_replicas_ready", "statefulset", "db")
	expectPoint(t, points, 2, "kube_statefulset_status_replicas_available", "statefulset", "db")
	expectPoint(t, points, 3, "kube_statefulset_status_replicas_updated", "statefulset", "db")
	expectPoint(t, points, 4, "kube_statefulset_metadata_generation", "statefulset", "db")
	expectPoint(t, points, 2, "kube_deployment_status_replicas_available", "deployment", "web")
	expectPoint(t, points, 1, "kube_deployment_status_condition", "condition", "Available", "status", "true")
	if _, ok := findPoint(points, "kube_deployment_status_condition", "condition", "Bogus"); ok {
		t.Error("an unknown condition became a series")
	}
	expectPoint(t, points, 1, "kube_pod_status_phase", "phase", "Running", "uid", "u1")
	expectPoint(t, points, 0, "kube_pod_status_phase", "phase", "Failed")
	expectPoint(t, points, 1, "kube_pod_status_ready", "condition", "false")
	expectPoint(t, points, 1, "kube_pod_status_scheduled", "condition", "true")
	expectPoint(t, points, 1, "kube_pod_status_qos_class", "qos_class", "Burstable")
	expectPoint(t, points, 1, "kube_pod_info", "created_by_kind", "Deployment", "created_by_name", "pay", "node", "node-1")
	expectPoint(t, points, 1, "kube_pod_owner", "owner_kind", "ReplicaSet", "owner_name", "pay-7d9f8")
	expectPoint(t, points, float64(time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC).Unix()), "kube_pod_created")
	expectPoint(t, points, 1, "kube_pod_container_status_ready", "container", "app")
	expectPoint(t, points, 1, "kube_pod_container_status_running", "container", "app")
	expectPoint(t, points, 1, "kube_pod_container_status_waiting_reason", "container", "sidecar", "reason", "CrashLoopBackOff")
	expectPoint(t, points, 2, "kube_pod_container_status_restarts_total", "container", "app")
	expectPoint(t, points, 137, "kube_pod_container_status_last_terminated_exitcode", "container", "app")
	expectPoint(t, points, 1, "kube_pod_container_status_last_terminated_reason", "reason", "Other")
	expectPoint(t, points, 0.1, "kube_pod_container_resource_requests", "container", "app", "resource", "cpu")
	expectPoint(t, points, 512e6, "kube_pod_container_resource_limits", "container", "app", "resource", "memory")
	expectPoint(t, points, 1, "kube_pod_init_container_status_terminated_reason", "container", "init", "reason", "Completed")
	expectPoint(t, points, 32<<20, "container_memory_working_set_bytes", "container", "app")
	expectPoint(t, points, 0.5, "log_sentinel_container_cpu_usage_cores", "container", "app")
	if _, ok := findPoint(points, "container_memory_working_set_bytes", "container", "sidecar"); ok {
		t.Error("a container without usage got a usage point")
	}
	if point, _ := findPoint(points, "container_memory_working_set_bytes"); !point.Time.Equal(now.Add(-time.Second)) {
		t.Errorf("usage time is %v, want the metrics-server timestamp", point.Time)
	}
	for _, point := range points {
		for _, label := range point.Labels {
			if strings.Contains(label.Value, "<") {
				t.Errorf("%s carries %q", point.Name, label.Value)
			}
		}
	}
	// Without metrics-server, every state family is still there and no usage is.
	state.MetricsIn, state.Usage = nil, nil
	withoutUsage, _, _ := statePoints("prod-a", state, now, newCPUEstimator())
	expectPoint(t, withoutUsage, 2, "kube_pod_container_status_restarts_total", "container", "app")
	if _, ok := findPoint(withoutUsage, "container_memory_working_set_bytes"); ok {
		t.Error("usage without metrics-server")
	}
}

func TestEstimatedCPUFollowsWindowsAndIdentity(t *testing.T) {
	estimator := newCPUEstimator()
	key := cpuKey{"u1", "shop", "pay-1", "app", 0}
	used := kube.Usage{CPUMillicores: 1000, Window: 10 * time.Second}
	first := estimator.update(key, used, now)
	if first.seconds != 10 || !first.start.Equal(now.Add(-10*time.Second)) {
		t.Fatalf("got %+v", first)
	}
	if again := estimator.update(key, used, now); again.seconds != 10 { // the same window is not added twice
		t.Errorf("duplicate window added: %v", again.seconds)
	}
	if later := estimator.update(key, used, now.Add(30*time.Second)); later.seconds != 40 {
		t.Errorf("got %v", later.seconds)
	}
	recreated := estimator.update(cpuKey{"u2", "shop", "pay-1", "app", 0}, used, now.Add(30*time.Second))
	if recreated.seconds != 10 {
		t.Errorf("a recreated pod inherited CPU history: %v", recreated.seconds)
	}
	if gap := estimator.update(key, used, now.Add(time.Hour)); gap.seconds != 10 {
		t.Errorf("a gap kept history: %v", gap.seconds)
	}
	estimator.forgetUnseen()
	estimator.forgetUnseen()
	if len(estimator.totals) != 0 {
		t.Errorf("%d totals kept for gone containers", len(estimator.totals))
	}
}

func TestEveryStateKindHasFamilies(t *testing.T) {
	suspend := true
	builder := &points{at: now}
	for kind, raw := range map[string]string{
		"daemonsets":               `{"status":{"desiredNumberScheduled":3,"numberReady":2,"numberMisscheduled":1}}`,
		"replicasets":              `{"metadata":{"ownerReferences":[{"kind":"Deployment","name":"web","controller":true}]},"status":{"readyReplicas":1}}`,
		"jobs":                     `{"status":{"active":1,"failed":2,"startTime":"2026-12-10T10:00:00Z","conditions":[{"type":"Failed","status":"True"}]}}`,
		"cronjobs":                 `{"status":{"active":[{}],"lastScheduleTime":"2026-12-10T10:00:00Z"}}`,
		"horizontalpodautoscalers": `{"spec":{"maxReplicas":5},"status":{"currentReplicas":2,"desiredReplicas":3}}`,
		"poddisruptionbudgets":     `{"status":{"currentHealthy":2,"desiredHealthy":2,"disruptionsAllowed":0}}`,
		"persistentvolumeclaims":   `{"spec":{"resources":{"requests":{"storage":"1Gi"}}},"status":{"phase":"Bound"}}`,
		"services":                 `{"spec":{"type":"NodePort"}}`,
		"endpointslices":           `{"metadata":{"labels":{"kubernetes.io/service-name":"web"}},"endpoints":[{"conditions":{"ready":false}},{}]}`,
		"resourcequotas":           `{"status":{"hard":{"pods":"10","BAD KEY":"1","requests.cpu":"nan"},"used":{"pods":"4"}}}`,
		"deploymentconfigs":        `{"status":{"availableReplicas":1}}`,
	} {
		object := parse[kube.StateObject](t, raw)
		object.Kind, object.Metadata.Name, object.Metadata.Namespace = kind, "x", "shop"
		if kind == "cronjobs" {
			object.Spec.Suspend = &suspend
		}
		builder.object("prod-a", &object)
	}
	result := builder.result
	expectPoint(t, result, 1, "kube_daemonset_status_number_misscheduled")
	expectPoint(t, result, 1, "kube_replicaset_owner", "owner_kind", "Deployment", "owner_name", "web")
	expectPoint(t, result, 2, "kube_job_status_failed")
	expectPoint(t, result, 1, "kube_job_status_condition", "condition", "Failed", "status", "true")
	expectPoint(t, result, 1, "kube_cronjob_status_active")
	expectPoint(t, result, 1, "kube_cronjob_spec_suspend")
	expectPoint(t, result, 1, "kube_horizontalpodautoscaler_spec_min_replicas")
	expectPoint(t, result, 3, "kube_horizontalpodautoscaler_status_desired_replicas")
	expectPoint(t, result, 0, "kube_poddisruptionbudget_status_pod_disruptions_allowed")
	expectPoint(t, result, 1, "kube_persistentvolumeclaim_status_phase", "phase", "Bound")
	expectPoint(t, result, 1<<30, "kube_persistentvolumeclaim_resource_requests_storage_bytes")
	expectPoint(t, result, 1, "kube_service_spec_type", "type", "NodePort")
	expectPoint(t, result, 1, "kube_endpoint_address_available", "endpoint", "web")
	expectPoint(t, result, 1, "kube_endpoint_address_not_ready", "endpoint", "web")
	expectPoint(t, result, 10, "kube_resourcequota", "resource", "pods", "type", "hard")
	expectPoint(t, result, 4, "kube_resourcequota", "resource", "pods", "type", "used")
	if _, ok := findPoint(result, "kube_resourcequota", "resource", "BAD KEY"); ok {
		t.Error("a hostile quota key became a label")
	}
	expectPoint(t, result, 1, "openshift_deploymentconfig_status_replicas_available")
}

func TestSecurityPointsAreBounded(t *testing.T) {
	builder := &points{at: now}
	for range maxPoints + 5 {
		builder.gauge("kube_service_info", nil, 1)
	}
	builder.gauge("kube_service_info", nil, nan())
	if len(builder.result) != maxPoints || builder.dropped != 6 {
		t.Errorf("%d points, %d dropped", len(builder.result), builder.dropped)
	}
	hostile := kube.StateObject{Kind: "services"}
	hostile.Metadata.Name, hostile.Metadata.Namespace = "../etc", "shop"
	small := &points{at: now}
	small.object("prod-a", &hostile)
	if len(small.result) != 0 {
		t.Error("an object with an invalid name made points")
	}
}

func nan() float64 { zero := 0.0; return zero / zero }

// pointExporter takes points, as the export will.
type pointExporter struct {
	standaloneSink
	points []metricpoint.Point
}

func (sink *pointExporter) OfferPoints(value []metricpoint.Point) { sink.points = value }

type legacyExporter struct {
	standaloneSink
	samples   []telemetry.MetricSample
	workloads []telemetry.WorkloadMetric
}

func (sink *legacyExporter) OfferMetricsAndWorkloads(samples []telemetry.MetricSample, workloads []telemetry.WorkloadMetric) {
	sink.samples, sink.workloads = samples, workloads
}

type snapshotReader struct{ state kube.Snapshot }

func (reader snapshotReader) Read(context.Context) (kube.Snapshot, error) { return reader.state, nil }

func TestTheExportGetsPointsOrOnlyMeasuredSamples(t *testing.T) {
	state := richSnapshot(t)
	registry := selfmetrics.New("test")
	newStandalone := func(sink interface {
		OfferMetrics([]telemetry.MetricSample)
	}) *Loop {
		loop := NewLoop("prod-a", snapshotReader{state}, delivery.Noop{}, telemetry.NewBuilder("prod-a", "test", 1_000),
			delivery.NewBuffer(time.Hour), 10, &inventory.Inventory{}, slog.New(slog.DiscardHandler), nil)
		loop.now = func() time.Time { return now }
		loop.SetSelfMetrics(registry)
		return loop
	}
	points := &pointExporter{}
	loop := newStandalone(points)
	loop.SetExporter(points)
	cycle(t, loop)
	if len(points.points) == 0 || points.metrics != 0 {
		t.Fatalf("%d points, %d samples", len(points.points), points.metrics)
	}
	loop.AllowStateMetrics(false)
	cycle(t, loop)
	for _, point := range points.points {
		if strings.HasPrefix(point.Name, "kube_") {
			t.Fatalf("state family %s while state metrics are off", point.Name)
		}
	}
	legacy := &legacyExporter{}
	loop = newStandalone(legacy)
	loop.SetExporter(legacy)
	cycle(t, loop)
	if len(legacy.samples) != 1 || legacy.samples[0].Container != "app" || len(legacy.workloads) != 1 ||
		legacy.workloads[0].Available != 4 {
		t.Errorf("samples %+v, workloads %+v", legacy.samples, legacy.workloads)
	}
	var rendered strings.Builder
	_ = registry.Render(&rendered)
	if !strings.Contains(rendered.String(), `usage_missing_total{reason="absent"}`) {
		t.Errorf("missing usage was not counted: %s", rendered.String())
	}
}

func TestPublishedInventoryIsNotReplacedByTheCycle(t *testing.T) {
	state := richSnapshot(t)
	pods := &inventory.Inventory{}
	loop := NewLoop("prod-a", snapshotReader{kube.Snapshot{}}, delivery.Noop{}, telemetry.NewBuilder("prod-a", "test", 1_000),
		delivery.NewBuffer(time.Hour), 10, pods, slog.New(slog.DiscardHandler), nil)
	changed := pods.Changed()
	loop.Publish(state)
	select {
	case <-changed:
	default:
		t.Fatal("publishing did not notify")
	}
	cycle(t, loop)
	if got := pods.Pods(); len(got) != 1 || got[0].Workload != "pay" || got[0].Containers[0].Restarts != 2 {
		t.Errorf("got %+v", got)
	}
}

func TestSeparateDeliveryDoesNotHoldTheCycle(t *testing.T) {
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}}
	var output bytes.Buffer
	started := make(chan struct{}, 10)
	release := make(chan struct{})
	transport := &blockingTransport{started: started, release: release}
	registry := selfmetrics.New("test")
	loop := NewLoop("prod-a", reader, transport, telemetry.NewBuilder("prod-a", "test", 1_000),
		delivery.NewBuffer(time.Hour), 10, &inventory.Inventory{}, slog.New(slog.NewTextHandler(&output, nil)), nil)
	loop.SetSelfMetrics(registry)
	loop.EnableSeparateDelivery()
	deliveryContext, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { loop.RunDelivery(deliveryContext, time.Hour); close(done) }()
	cycle(t, loop)
	<-started // the sender is stuck on the central instance
	for range maxPendingBatches + 3 {
		if report := cycle(t, loop); report.Batches != 1 {
			t.Fatalf("got %+v", report)
		}
	}
	close(release)
	cancel()
	<-done
	var rendered strings.Builder
	_ = registry.Render(&rendered)
	if !strings.Contains(rendered.String(), `items_dropped_total{destination="central",reason="queue_full"}`) {
		t.Errorf("dropped batches were not counted: %s", rendered.String())
	}
}

type blockingTransport struct {
	started chan struct{}
	release chan struct{}
}

func (transport *blockingTransport) Send(sendContext context.Context, _ []byte) (delivery.Result, string) {
	select {
	case transport.started <- struct{}{}:
	default:
	}
	select {
	case <-transport.release:
	case <-sendContext.Done():
	}
	return delivery.Retry, "test"
}

func (transport *blockingTransport) Close() {}

// The series of a pod carry the application they belong to, as the log and trace resources do, so
// a Grafana user finds them by service_name.
func TestPodSeriesNameTheirApplication(t *testing.T) {
	points, _, _ := statePoints("prod-a", richSnapshot(t), now, newCPUEstimator())
	for _, name := range []string{"kube_pod_info", "kube_pod_status_phase", "container_memory_working_set_bytes"} {
		if _, ok := findPoint(points, name, "service_name", "pay", "workload", "pay", "workload_type", "deployment"); !ok {
			t.Errorf("%s has no service_name, workload and workload_type of its Deployment", name)
		}
	}
}

func TestDisabledStateLeavesThePointBudgetForUsage(t *testing.T) {
	state := richSnapshot(t)
	state.Pods = slices.Repeat(state.Pods, 3000)
	sink := &pointExporter{}
	loop := &Loop{cluster: "prod-a", exporter: sink, cpu: newCPUEstimator()}
	loop.offerMetrics(state, nil, 0, now)
	if len(sink.points) != 3*len(state.Pods) {
		t.Fatalf("got %d usage points for %d pods", len(sink.points), len(state.Pods))
	}
}

func TestUsageOfReplacedPodIsMissing(t *testing.T) {
	state := richSnapshot(t)
	state.Pods[0].Metadata.UID = "replacement"
	samples, measured, _, _ := observe("prod-a", state, now, true)
	if len(samples) != 2 || samples[0].MemoryBytes != 0 || samples[0].CPUMillicores != 0 || samples[0].Restarts != 2 {
		t.Errorf("unexpected central samples: %+v", samples)
	}
	sink := &pointExporter{}
	loop := &Loop{cluster: "prod-a", exporter: sink, cpu: newCPUEstimator(), stateEnabled: true}
	loop.offerMetrics(state, measured, len(samples)-len(measured), now)
	if _, ok := findPoint(sink.points, "container_memory_working_set_bytes"); ok || len(loop.cpu.totals) != 0 {
		t.Error("previous pod contributed usage")
	}
	legacy := &legacyExporter{}
	loop.SetExporter(legacy)
	loop.offerMetrics(state, measured, len(samples)-len(measured), now)
	if len(legacy.samples) != 0 {
		t.Error("previous pod appeared as measured")
	}
}

func TestSecurityStateAndUsageMatchTheSameContainerStatus(t *testing.T) {
	for _, count := range []int{1, 16} {
		state := richSnapshot(t)
		pod := &state.Pods[0]
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, make([]kube.ContainerStatus, count)...)
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, kube.ContainerStatus{Name: "app", RestartCount: 9})
		estimator := newCPUEstimator()
		points, _, _ := statePoints("prod-a", state, now, estimator)
		expectPoint(t, points, 2, "kube_pod_container_status_restarts_total", "container", "app")
		if _, ok := estimator.totals[cpuKey{"u1", "shop", "pay-1", "app", 2}]; !ok {
			t.Error("usage used a different restart generation")
		}
	}
}

func TestPendingAgeIncludesWaitForSender(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop, transport, _ := newTestLoop(t, &fakeReader{})
		loop.EnableSeparateDelivery()
		loop.enqueue([]byte("{}"))
		time.Sleep(16 * time.Minute)
		loop.enqueue([]byte(`{"sequence":2}`))
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		go loop.RunDelivery(parent, time.Hour)
		synctest.Wait()
		if len(transport.sent) != 1 || transport.sent[0].Sequence != 2 {
			t.Errorf("sent %+v", transport.sent)
		}
	})
}

func TestFlushExpiresBatchesBetweenSends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loop, transport, _ := newTestLoop(t, &fakeReader{})
		transport.answer = func(batch) delivery.Result { time.Sleep(16 * time.Minute); return delivery.Delivered }
		for range 2 {
			if err := loop.buffer.Append([]byte("{}")); err != nil {
				t.Fatal(err)
			}
		}
		delivered, err := loop.flush(t.Context())
		if err != nil || delivered != 1 || loop.buffer.TakeDropped() != 1 {
			t.Fatalf("delivered %d, error %v", delivered, err)
		}
	})
}

func TestPodStateSelectionPreservesUsageAndOtherResources(t *testing.T) {
	state := richSnapshot(t)
	state.SkipPodState = true
	points, _, _ := statePoints("prod-a", state, now, newCPUEstimator())
	expectPoint(t, points, 32<<20, "container_memory_working_set_bytes", "service_name", "pay")
	expectPoint(t, points, 5, "kube_statefulset_replicas")
	for _, point := range points {
		if strings.HasPrefix(point.Name, "kube_pod_") {
			t.Fatalf("excluded family %s", point.Name)
		}
	}
}

func TestPendingNotificationSurvivesABoundedDrain(t *testing.T) {
	loop := &Loop{}
	loop.EnableSeparateDelivery()
	for range maxPendingBatches {
		loop.enqueue(nil)
	}
	<-loop.pending.ready
	for range maxPendingBatches {
		loop.pending.pop()
		loop.enqueue(nil)
	}
	select {
	case <-loop.pending.ready:
	default:
		t.Fatal("a full queue was left waiting for the retry interval")
	}
}

func TestConcurrentDrainDoesNotEvictAnExtraBatch(t *testing.T) {
	for range 1000 {
		loop := &Loop{}
		loop.EnableSeparateDelivery()
		for i := range maxPendingBatches {
			loop.enqueue([]byte{byte(i)})
		}
		first := make(chan byte, 1)
		go func() { batch, _ := loop.pending.pop(); first <- batch.body[0] }()
		loop.enqueue([]byte{maxPendingBatches})
		// Either the producer evicted batch zero or the sender took it. No other gap is valid.
		received := <-first
		if received > 1 {
			t.Fatalf("first batch %d", received)
		}
		for i := int(received) + 1; i <= maxPendingBatches; i++ {
			if batch, ok := loop.pending.pop(); !ok || int(batch.body[0]) != i {
				t.Fatalf("lost batch %d", i)
			}
		}
	}
}
