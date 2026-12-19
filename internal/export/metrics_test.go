package export

import (
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

var cycleStart = time.Unix(1_800_000_000, 0)

// encodeFirst encodes samples as the first ones of an exporter.
func encodeFirst(samples []telemetry.MetricSample) []byte {
	return encodeMetrics(samples, (&cpuCounter{}).update(samples))
}

func usage(container string, after time.Duration, millicores float64, restarts int64) telemetry.MetricSample {
	return telemetry.MetricSample{
		Timestamp: cycleStart.Add(after), Container: container, CPUMillicores: millicores, Restarts: restarts,
		Identity: telemetry.PodIdentity{Cluster: "prod-a", Namespace: "shop", Workload: "my-app-dpl-2", Pod: "my-app-dpl-2-x"},
	}
}

// readMetrics describes every point as name{labels}, with its type, unit, value and times.
func readMetrics(t *testing.T, data []byte) map[string]string {
	t.Helper()
	result := map[string]string{}
	for _, resource := range readWireMust(t, data) {
		for _, item := range readWireMust(t, field(t, readWireMust(t, resource.value), 2).value) {
			metric := readWireMust(t, item.value)
			name, unit, kind := text(t, metric, 1), text(t, metric, 3), "gauge"
			body := metric[len(metric)-1]
			fields := readWireMust(t, body.value)
			if body.number == 7 {
				kind = "sum"
				if one(t, fields, 2, 0).fixed != 2 || one(t, fields, 3, 0).fixed != 1 {
					t.Fatalf("%s is not cumulative and monotonic", name)
				}
			} else if body.number != 5 {
				t.Fatalf("%s has data of type %d", name, body.number)
			}
			for _, candidate := range fields {
				if candidate.number != 1 {
					continue
				}
				labels, value, times := map[string]string{}, "", ""
				for _, part := range readWireMust(t, candidate.value) {
					switch part.number {
					case 2:
						if name == "container_cpu_usage_seconds_total" {
							times += fmt.Sprintf(" start=%d", int64(part.fixed)-cycleStart.UnixNano())
						}
					case 3:
						times += fmt.Sprintf(" at=%d", int64(part.fixed)-cycleStart.UnixNano())
					case 4:
						value = fmt.Sprint(math.Float64frombits(part.fixed))
					case 6:
						value = fmt.Sprint(int64(part.fixed))
					case 7:
						pair := readWireMust(t, part.value)
						key := strings.ReplaceAll(text(t, pair, 1), ".", "_")
						if _, repeated := labels[key]; repeated {
							t.Fatalf("%s repeats the label %s", name, key)
						}
						labels[key] = text(t, readWireMust(t, field(t, pair, 2).value), 1)
					}
				}
				key := name + " " + labels["container"] + labels["resource"]
				if _, repeated := result[key]; repeated {
					t.Fatalf("two points for %s", key)
				}
				result[key] = fmt.Sprintf("%s unit=%q %v value=%s%s", kind, unit, labels, value, times)
			}
		}
	}
	return result
}

func TestMetricsHaveTheStandardNamesTypesAndLabels(t *testing.T) {
	memory, cpu := int64(256), 500.0
	app := usage("app", 0, 100, 3)
	app.MemoryBytes, app.MemoryLimitBytes, app.CPULimitMillicores = 128, &memory, &cpu
	app.Node, app.Image, app.WorkloadKind = "node-1.example", "registry/app:1", "Deployment"
	proxy := app
	proxy.Container, proxy.MemoryLimitBytes, proxy.Image, proxy.Restarts = "istio-proxy", nil, "", 0
	const pod = " namespace:shop node:node-1.example pod:my-app-dpl-2-x"
	const service = " service_name:my-app-dpl-2"
	const workload = " workload:my-app-dpl-2 workload_type:deployment]"
	want := map[string]string{
		"container_memory_working_set_bytes app": `gauge unit="By" map[cluster:prod-a container:app image:registry/app:1` +
			pod + service + workload + " value=128 at=0",
		"container_memory_working_set_bytes istio-proxy": `gauge unit="By" map[cluster:prod-a container:istio-proxy` +
			pod + service + workload + " value=128 at=0",
		"container_cpu_usage_seconds_total app": `sum unit="s" map[cluster:prod-a container:app image:registry/app:1` +
			pod + service + workload + " value=0 start=0 at=0",
		"container_cpu_usage_seconds_total istio-proxy": `sum unit="s" map[cluster:prod-a container:istio-proxy` +
			pod + service + workload + " value=0 start=0 at=0",
		"kube_pod_container_resource_limits appmemory": `gauge unit="" map[cluster:prod-a container:app` +
			pod + " resource:memory" + service + " unit:byte" + workload + " value=256 at=0",
		"kube_pod_container_resource_limits appcpu": `gauge unit="" map[cluster:prod-a container:app` +
			pod + " resource:cpu" + service + " unit:core" + workload + " value=0.5 at=0",
		"kube_pod_container_resource_limits istio-proxycpu": `gauge unit="" map[cluster:prod-a container:istio-proxy` +
			pod + " resource:cpu" + service + " unit:core" + workload + " value=0.5 at=0",
		"kube_pod_container_status_restarts_total app": `sum unit="" map[cluster:prod-a container:app` +
			pod + service + workload + " value=3 at=0",
		"kube_pod_container_status_restarts_total istio-proxy": `sum unit="" map[cluster:prod-a container:istio-proxy` +
			pod + service + workload + " value=0 at=0",
	}
	got := readMetrics(t, encodeFirst([]telemetry.MetricSample{app, proxy}))
	if !maps.Equal(got, want) {
		for key := range want {
			if got[key] != want[key] {
				t.Errorf("%s\n got %s\nwant %s", key, got[key], want[key])
			}
		}
		t.Fatalf("%d points, want %d", len(got), len(want))
	}
}

func TestCPUIsACounterThatRateTurnsBackIntoCores(t *testing.T) {
	type step struct {
		after           time.Duration
		millicores      float64
		restarts        int64
		seconds         float64
		start           time.Duration
		absent, noStart bool
	}
	for name, steps := range map[string][]step{
		"half a core for a minute grows by 30, and the start stays": {
			{millicores: 500}, {after: time.Minute, millicores: 500, seconds: 30},
			{after: 2 * time.Minute, millicores: 1000, seconds: 90}},
		"a restart begins again": {
			{millicores: 500}, {after: time.Minute, millicores: 500, seconds: 30},
			{after: 2 * time.Minute, millicores: 500, restarts: 1, start: 2 * time.Minute},
			{after: 3 * time.Minute, millicores: 500, restarts: 1, seconds: 30, start: 2 * time.Minute}},
		"a pod that returns begins again": {
			{millicores: 500}, {after: time.Minute, absent: true},
			{after: 2 * time.Minute, millicores: 500, start: 2 * time.Minute}},
		"ten minutes count, more begins again": {
			{millicores: 500}, {after: 10 * time.Minute, millicores: 500, seconds: 300},
			{after: 21 * time.Minute, millicores: 500, start: 21 * time.Minute}},
		"time going back adds nothing, then counts once": {
			{after: time.Minute, millicores: 500, start: time.Minute}, {millicores: 500, start: time.Minute},
			{after: 2 * time.Minute, millicores: 500, seconds: 30, start: time.Minute}},
		"values that are not a rate add nothing": {
			{millicores: 500}, {after: time.Minute, millicores: math.NaN()},
			{after: 2 * time.Minute, millicores: math.Inf(1)}, {after: 3 * time.Minute, millicores: -500},
			{after: 4 * time.Minute, millicores: 500, seconds: 30}},
	} {
		t.Run(name, func(t *testing.T) {
			var counter cpuCounter
			for i, step := range steps {
				if step.absent {
					counter.update(nil)
					continue
				}
				got := counter.update([]telemetry.MetricSample{usage("app", step.after, step.millicores, step.restarts)})[0]
				if math.Abs(got.seconds-step.seconds) > 1e-9 || !got.start.Equal(cycleStart.Add(step.start)) {
					t.Fatalf("step %d: %v s since %v, want %v since %v", i, got.seconds,
						got.start.Sub(cycleStart), step.seconds, step.start)
				}
			}
		})
	}
}

func TestCPUStateHoldsOnlyTheLastCycle(t *testing.T) {
	var counter cpuCounter
	for i := range 100 {
		samples := []telemetry.MetricSample{usage("app", time.Duration(i)*time.Minute, 500, 0), usage("app", 0, 1, 0)}
		samples[1].Identity.Pod = fmt.Sprintf("job-%d", i)
		if counter.update(samples); len(counter.totals) != 2 {
			t.Fatalf("cycle %d: %d containers kept", i, len(counter.totals))
		}
	}
}

func TestDroppedMetricsKeepTheCPUTime(t *testing.T) {
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{2: {{URL: "http://127.0.0.1:1", QueueMaxSize: 256 << 10,
		DeliveryOptions: config.DeliveryOptions{QueueMaxItems: 1, QueueDrainTimeout: time.Millisecond}}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	for i := range 3 {
		exporter.OfferMetrics([]telemetry.MetricSample{usage("app", time.Duration(i)*time.Minute, 500, 0)})
	}
	for _, total := range exporter.cpu.totals {
		if total.seconds != 60 {
			t.Fatalf("%v seconds", total.seconds)
		}
	}
}

func TestSecurityHostileNodeAndImage(t *testing.T) {
	sample := usage("app", 0, 0, 0)
	sample.Node, sample.Image = "node\"} evil{", "reg/app\x00\x1b[31m\u202e\n:1"
	got := readMetrics(t, encodeFirst([]telemetry.MetricSample{sample}))["container_memory_working_set_bytes app"]
	if strings.Contains(got, "node:") || strings.ContainsAny(got, "\x00\x1b\u202e\n") || !strings.Contains(got, "image:reg/app") {
		t.Fatalf("got %q", got)
	}
}
