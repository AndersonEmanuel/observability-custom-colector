package export

import (
	"bytes"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/metricpoint"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// metricsCapture is a metrics destination that keeps every request body.
func metricsCapture(t *testing.T, queueMaxSize int) (*Exporter, chan []byte) {
	t.Helper()
	bodies := make(chan []byte, 256)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		bodies <- body
		writer.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	destination := logDestination(server.URL)
	destination.QueueMaxSize = queueMaxSize
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{}, {}, {destination}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(exporter.Close)
	return exporter, bodies
}

func receive(t *testing.T, bodies chan []byte) []byte {
	t.Helper()
	select {
	case body := <-bodies:
		return body
	case <-time.After(3 * time.Second):
		t.Fatal("nothing delivered")
	}
	return nil
}

// decodedPoint is one data point as it was sent.
type decodedPoint struct {
	family  string
	counter bool
	labels  map[string]string
	start   uint64
	at      uint64
	value   float64
}

func decodePoints(t *testing.T, body []byte) []decodedPoint {
	t.Helper()
	validateMetricExport(t, body)
	var result []decodedPoint
	for _, resourceMetrics := range readWireMust(t, body) {
		for _, scope := range fieldsWithNumber(t, readWireMust(t, resourceMetrics.value), 2) {
			for _, metric := range fieldsWithNumber(t, readWireMust(t, scope.value), 2) {
				fields := readWireMust(t, metric.value)
				name := text(t, fields, 1)
				data := fields[len(fields)-1]
				for _, point := range fieldsWithNumber(t, readWireMust(t, data.value), 1) {
					decoded := decodedPoint{family: name, counter: data.number == 7, labels: map[string]string{}}
					for _, part := range readWireMust(t, point.value) {
						switch part.number {
						case 2:
							decoded.start = part.fixed
						case 3:
							decoded.at = part.fixed
						case 4:
							decoded.value = math.Float64frombits(part.fixed)
						case 7:
							pair := readWireMust(t, part.value)
							decoded.labels[text(t, pair, 1)] = text(t, readWireMust(t, field(t, pair, 2).value), 1)
						}
					}
					result = append(result, decoded)
				}
			}
		}
	}
	return result
}

func TestOfferPointsSendsGaugesAndCountersWithTheirStart(t *testing.T) {
	exporter, bodies := metricsCapture(t, 1<<20)
	observed := time.Unix(1_800_000_100, 0)
	started := time.Unix(1_800_000_000, 0)
	exporter.OfferPoints([]metricpoint.Point{
		{Name: "kube_pod_status_ready", Kind: metricpoint.Gauge, Value: 1, Time: observed,
			Labels: []metricpoint.Label{{Name: "namespace", Value: "shop"}, {Name: "condition", Value: "true"}}},
		{Name: "container_cpu_usage_seconds_total", Kind: metricpoint.Counter, Value: 2.5, Time: observed, Start: started,
			Labels: []metricpoint.Label{{Name: "container", Value: "api"}, {Name: "estimated", Value: "true"}}},
		{Name: "kube_pod_status_ready", Kind: metricpoint.Gauge, Value: 0, Time: observed,
			Labels: []metricpoint.Label{{Name: "namespace", Value: "shop"}, {Name: "condition", Value: "false"}}},
	})
	points := decodePoints(t, receive(t, bodies))
	if len(points) != 3 {
		t.Fatalf("points=%d", len(points))
	}
	families := map[string]int{}
	for _, point := range points {
		families[point.family]++
		switch point.family {
		case "kube_pod_status_ready":
			if point.counter || point.start != 0 || point.at != uint64(observed.UnixNano()) {
				t.Fatalf("gauge %+v", point)
			}
		case "container_cpu_usage_seconds_total":
			if !point.counter || point.start != uint64(started.UnixNano()) || point.value != 2.5 || point.labels["estimated"] != "true" {
				t.Fatalf("counter %+v", point)
			}
		}
	}
	if families["kube_pod_status_ready"] != 2 || families["container_cpu_usage_seconds_total"] != 1 {
		t.Fatalf("families %v", families)
	}
}

func TestOfferPointsCounterWithoutStartUsesTheProcessStart(t *testing.T) {
	exporter, bodies := metricsCapture(t, 1<<20)
	exporter.OfferPoints([]metricpoint.Point{{Name: "kube_pod_container_status_restarts_total", Kind: metricpoint.Counter, Value: 3}})
	points := decodePoints(t, receive(t, bodies))
	if len(points) != 1 || points[0].start == 0 || points[0].start > points[0].at {
		t.Fatalf("points %+v", points)
	}
	exporter.OfferPoints(nil) // nothing to send
}

func TestOfferPointsSplitsALargeCycleIntoRequestsThatFit(t *testing.T) {
	exporter, bodies := metricsCapture(t, 64<<10)
	const total = 4000
	value := make([]metricpoint.Point, total)
	for index := range value {
		value[index] = metricpoint.Point{Name: "kube_pod_info", Value: 1, Time: time.Unix(1_800_000_000, 0),
			Labels: []metricpoint.Label{{Name: "namespace", Value: "shop"}, {Name: "pod", Value: strings.Repeat("p", 40)}}}
	}
	exporter.OfferPoints(value)
	target := exporter.destinations[signalMetrics][0]
	// The cycle is larger than this small queue: what the senders cannot drain in time is dropped
	// and counted as a full queue, never cut into a request that does not fit.
	received, requests := 0, 0
	for received+int(dropped(target, reasonQueueFull)) < total {
		body := receive(t, bodies)
		if len(body) > target.fragmentLimit {
			t.Fatalf("request of %d bytes", len(body))
		}
		received += len(decodePoints(t, body))
		requests++
	}
	if requests < 2 || received+int(dropped(target, reasonQueueFull)) != total {
		t.Fatalf("requests=%d points=%d dropped=%d", requests, received, dropped(target, reasonQueueFull))
	}
	if dropped(exporter.destinations[signalMetrics][0], reasonBatchTooLarge) != 0 {
		t.Fatal("points were dropped")
	}
}

func TestSecurityOfferPointsBoundsHostileLabelsAndValues(t *testing.T) {
	exporter, bodies := metricsCapture(t, 1<<20)
	labels := []metricpoint.Label{{Name: "reason", Value: "bad\x1b[31m‮" + strings.Repeat("x", 100_000)}}
	for index := range 100 {
		labels = append(labels, metricpoint.Label{Name: "extra", Value: strings.Repeat("y", index)})
	}
	exporter.OfferPoints([]metricpoint.Point{
		{Name: "kube_pod_status_reason", Value: math.NaN()},
		{Name: "kube_pod_status_reason", Value: math.Inf(1)},
		{Name: "", Value: 1},
		{Name: "kube_pod_status_reason", Value: 1, Labels: labels},
	})
	body := receive(t, bodies)
	points := decodePoints(t, body)
	if len(points) != 1 {
		t.Fatalf("points=%d", len(points))
	}
	reason := points[0].labels["reason"]
	if len(reason) > maxPointLabelValue || strings.ContainsFunc(reason, func(character rune) bool {
		return unicode.IsControl(character) || unicode.Is(unicode.Bidi_Control, character)
	}) {
		t.Fatalf("label value not bounded: %d bytes", len(reason))
	}
	if attributes := bytes.Count(body, []byte("extra")); attributes > maxPointLabels {
		t.Fatalf("labels not bounded: %d", attributes)
	}
}

func TestOfferMetricsLeavesTheSelfMetricsToTheirWorker(t *testing.T) {
	exporter, bodies := metricsCapture(t, 1<<20)
	registry := selfmetrics.NewForCluster("test-version", "prod-east")
	registry.Set("cycle_duration_seconds", 0.3)
	exporter.SetSelfMetrics(registry)
	exporter.OfferMetricsAndWorkloads([]telemetry.MetricSample{usage("api", 0, 10, 0)},
		[]telemetry.WorkloadMetric{{Namespace: "shop", Name: "api", Cluster: "prod", ServiceName: "api", Kind: "deployments", Desired: 1, Available: 1}})
	if body := receive(t, bodies); bytes.Contains(body, []byte("log_sentinel_collector_")) {
		t.Fatal("the metrics cycle carried the self metrics")
	}
	exporter.OfferSelfMetrics(registry.Samples())
	body := receive(t, bodies)
	if bytes.Count(body, []byte("log_sentinel_collector_cycle_duration_seconds")) != 1 {
		t.Fatal("the self metrics were not sent once")
	}
	for _, point := range decodePoints(t, body) {
		if point.labels["cluster"] != "prod-east" {
			t.Errorf("%s has no configured cluster label", point.family)
		}
	}
	resourceMetrics := readWireMust(t, body)[0]
	resource := field(t, readWireMust(t, resourceMetrics.value), 1)
	for _, pair := range readWireMust(t, resource.value) {
		parts := readWireMust(t, pair.value)
		if text(t, parts, 1) == "service.version" {
			if version := text(t, readWireMust(t, field(t, parts, 2).value), 1); version != "test-version" {
				t.Fatalf("resource service.version = %q", version)
			}
			return
		}
	}
	t.Fatal("resource service.version missing")
}
