package export

import (
	"bytes"
	"encoding/binary"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/netguard"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// readWire is deliberately independent from the encoder helpers above.
type wireField struct {
	number, wire uint64
	value        []byte
	fixed        uint64
}

func readWire(data []byte) ([]wireField, error) {
	var result []wireField
	for len(data) > 0 {
		tag, n := binary.Uvarint(data)
		if n <= 0 {
			return nil, os.ErrInvalid
		}
		data = data[n:]
		f := wireField{number: tag >> 3, wire: tag & 7}
		switch f.wire {
		case 0:
			v, n := binary.Uvarint(data)
			if n <= 0 {
				return nil, os.ErrInvalid
			}
			f.fixed = v
			data = data[n:]
		case 1:
			if len(data) < 8 {
				return nil, os.ErrInvalid
			}
			f.fixed = binary.LittleEndian.Uint64(data[:8])
			data = data[8:]
		case 2:
			l, n := binary.Uvarint(data)
			if n <= 0 || l > uint64(len(data)-n) {
				return nil, os.ErrInvalid
			}
			f.value = data[n : n+int(l)]
			data = data[n+int(l):]
		default:
			return nil, os.ErrInvalid
		}
		result = append(result, f)
	}
	return result, nil
}
func one(t *testing.T, fields []wireField, number, wire uint64) wireField {
	t.Helper()
	for _, f := range fields {
		if f.number == number {
			if f.wire != wire {
				t.Fatalf("field %d wire %d, want %d", number, f.wire, wire)
			}
			return f
		}
	}
	t.Fatalf("missing field %d", number)
	return wireField{}
}

func TestProtobufUsesOTLPFieldNumbersAndWireTypes(t *testing.T) {
	logs := encodeLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{Resource: otlp.Resource{Attributes: []otlp.Attribute{otlp.String("k8s.cluster.name", "c")}}, ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{TimeUnixNano: 7, SeverityNumber: 17, SeverityText: "ERROR", Body: otlp.Value{StringValue: "x"}}}}}}}})
	root, _ := readWire(logs)
	rl := one(t, root, 1, 2)
	rlf, _ := readWire(rl.value)
	one(t, rlf, 1, 2)
	sl := one(t, rlf, 2, 2)
	slf, _ := readWire(sl.value)
	lr := one(t, slf, 2, 2)
	lrf, _ := readWire(lr.value)
	one(t, lrf, 1, 1)
	if number, text := one(t, lrf, 2, 0).fixed, string(one(t, lrf, 3, 2).value); number != 17 || text != "ERROR" {
		t.Errorf("severity %d %q", number, text)
	}
	body, _ := readWire(one(t, lrf, 5, 2).value)
	if got := string(one(t, body, 1, 2).value); got != "x" {
		t.Errorf("body %q", got)
	}
	traces := encodeTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", Name: "n", StartTimeUnixNano: 1, EndTimeUnixNano: 2}}}}}}})
	root, _ = readWire(traces)
	rs := one(t, root, 1, 2)
	rsf, _ := readWire(rs.value)
	ss := one(t, rsf, 2, 2)
	ssf, _ := readWire(ss.value)
	sp := one(t, ssf, 2, 2)
	spf, _ := readWire(sp.value)
	one(t, spf, 1, 2)
	one(t, spf, 2, 2)
	one(t, spf, 5, 2)
	one(t, spf, 7, 1)
	one(t, spf, 8, 1)
}

func field(t *testing.T, fields []wireField, number uint64) wireField {
	return one(t, fields, number, 2)
}
func text(t *testing.T, fields []wireField, number uint64) string {
	return string(field(t, fields, number).value)
}

func TestProtobufValuesAndMetricGrouping(t *testing.T) {
	firstLimit, secondLimit := int64(8), int64(9)
	secondCPU := 4.0
	samples := []telemetry.MetricSample{
		{Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w1", Pod: "p1"}, Container: "a", Timestamp: time.Unix(1, 0), MemoryBytes: 4, MemoryLimitBytes: &firstLimit, CPUMillicores: 2, Restarts: 3},
		{Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w2", Pod: "p2"}, Container: "b", Timestamp: time.Unix(2, 0), MemoryBytes: 5, MemoryLimitBytes: &secondLimit, CPUMillicores: 7, CPULimitMillicores: &secondCPU, Restarts: 4},
	}
	root, err := readWire(encodeFirst(samples))
	if err != nil {
		t.Fatal(err)
	}
	if len(root) != 2 {
		t.Fatalf("resource metrics=%d", len(root))
	}
	for i, resourceMetric := range root {
		rm, _ := readWire(resourceMetric.value)
		resource := field(t, rm, 1)
		resourceFields, _ := readWire(resource.value)
		wantResource := map[string]string{
			"k8s.cluster.name": "c", "k8s.namespace.name": "n", "k8s.pod.name": samples[i].Identity.Pod,
			otlp.WorkloadKey: samples[i].Identity.Workload, "service.name": samples[i].Identity.Workload,
			"service.namespace": "n", "service.instance.id": "n/" + samples[i].Identity.Pod,
		}
		gotResource := map[string]string{}
		for _, attributes := range resourceFields {
			if attributes.number != 1 {
				continue
			}
			kv, _ := readWire(attributes.value)
			key := text(t, kv, 1)
			any, _ := readWire(field(t, kv, 2).value)
			gotResource[key] = text(t, any, 1)
		}
		if !reflect.DeepEqual(gotResource, wantResource) {
			t.Fatalf("resource=%v want=%v", gotResource, wantResource)
		}
		scope := field(t, rm, 2)
		scopeFields, _ := readWire(scope.value)
		metrics := []wireField{}
		for _, candidate := range scopeFields {
			if candidate.number == 2 {
				metrics = append(metrics, candidate)
			}
		}
		wantMetrics := 4
		if len(metrics) != wantMetrics {
			t.Fatalf("pod %d metrics=%d", i, len(metrics))
		}
		for _, metric := range metrics {
			metricFields, _ := readWire(metric.value)
			name := text(t, metricFields, 1)
			container := wireField{}
			for _, candidate := range metricFields {
				if candidate.number == 5 || candidate.number == 7 {
					container = candidate
					break
				}
			}
			if container.number == 0 {
				t.Fatal("metric has no data points")
			}
			gaugeFields, _ := readWire(container.value)
			point := field(t, gaugeFields, 1)
			pointFields, _ := readWire(point.value)
			attributeNumber := uint64(7)
			pointAttributes := map[string]string{}
			for _, candidate := range pointFields {
				if candidate.number != attributeNumber {
					continue
				}
				kv, _ := readWire(candidate.value)
				pointAttributes[text(t, kv, 1)] = text(t, readWireMust(t, mustField(t, kv, 2).value), 1)
			}
			wantPoint := map[string]string{
				"cluster": "c", "namespace": "n", "pod": samples[i].Identity.Pod,
				"service.name": samples[i].Identity.Workload,
				"container":    samples[i].Container,
				"workload":     samples[i].Identity.Workload, "workload_type": "",
			}
			if name == "kube_pod_container_resource_limits" {
				wantPoint["resource"], wantPoint["unit"] = "memory", "byte"
			}
			if !reflect.DeepEqual(pointAttributes, wantPoint) {
				t.Fatalf("point attributes=%v want=%v", pointAttributes, wantPoint)
			}
			if one(t, pointFields, 3, 1).fixed != uint64(samples[i].Timestamp.UnixNano()) {
				t.Fatal("timestamp mismatch")
			}
			if name == "container_cpu_usage_seconds_total" {
				if math.Float64frombits(one(t, pointFields, 4, 1).fixed) != 0 {
					t.Fatal("cpu value mismatch")
				}
			} else {
				got := int64(one(t, pointFields, 6, 1).fixed)
				var want int64
				switch name {
				case "container_memory_working_set_bytes":
					want = samples[i].MemoryBytes
				case "kube_pod_container_resource_limits":
					want = *samples[i].MemoryLimitBytes
				case "kube_pod_container_status_restarts_total":
					want = samples[i].Restarts
				}
				if got != want {
					t.Fatalf("%s=%d want=%d", name, got, want)
				}
			}
			if name == "kube_pod_container_resource_limits" {
				one(t, pointFields, 6, 1)
			}
		}
	}
	withoutLimits := encodeFirst([]telemetry.MetricSample{{Identity: samples[0].Identity, Container: "a"}})
	if strings.Contains(string(withoutLimits), "memory.limit") || strings.Contains(string(withoutLimits), "cpu.limit") {
		t.Fatal("missing limits were emitted")
	}
}

func mustField(t *testing.T, fields []wireField, number uint64) wireField {
	t.Helper()
	return field(t, fields, number)
}

func TestMetricPointsKeepSameContainerNamesDistinct(t *testing.T) {
	samples := []telemetry.MetricSample{
		{Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "shop", Workload: "web", Pod: "web-1"}, Container: "app"},
		{Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "payments", Workload: "web", Pod: "web-2"}, Container: "app"},
	}
	root, err := readWire(encodeFirst(samples))
	if err != nil || len(root) != 2 {
		t.Fatalf("resources=%d, err=%v", len(root), err)
	}
	for i, resourceMetric := range root {
		rm, _ := readWire(resourceMetric.value)
		metrics := readWireMust(t, field(t, rm, 2).value)
		metricFields := readWireMust(t, metrics[0].value)
		gaugeFields := readWireMust(t, field(t, metricFields, 5).value)
		point := readWireMust(t, field(t, gaugeFields, 1).value)
		got := map[string]string{}
		for _, item := range point {
			if item.number != 7 {
				continue
			}
			kv := readWireMust(t, item.value)
			got[text(t, kv, 1)] = text(t, readWireMust(t, field(t, kv, 2).value), 1)
		}
		if got["namespace"] != samples[i].Identity.Namespace || got["pod"] != samples[i].Identity.Pod || got["container"] != "app" {
			t.Fatalf("point %d attributes=%v", i, got)
		}
	}
}

func TestMetricPointsUseEachContainerName(t *testing.T) {
	identity := telemetry.PodIdentity{Cluster: "c", Namespace: "shop", Workload: "app", Pod: "app-1"}
	data := encodeFirst([]telemetry.MetricSample{
		{Identity: identity, Container: "app"},
		{Identity: identity, Container: "istio-proxy"},
	})
	root := readWireMust(t, data)
	rm := readWireMust(t, root[0].value)
	metrics := readWireMust(t, field(t, rm, 2).value)
	metric := readWireMust(t, metrics[0].value)
	gauge := readWireMust(t, field(t, metric, 5).value)
	points := []wireField{}
	for _, point := range gauge {
		if point.number == 1 {
			points = append(points, point)
		}
	}
	if len(points) != 2 {
		t.Fatalf("points=%d", len(points))
	}
	for index, point := range points {
		attributes := readWireMust(t, point.value)
		values := map[string]string{}
		for _, item := range attributes {
			if item.number != 7 {
				continue
			}
			pair := readWireMust(t, item.value)
			values[text(t, pair, 1)] = text(t, readWireMust(t, field(t, pair, 2).value), 1)
		}
		want := []string{"app", "istio-proxy"}[index]
		if values["container"] != want {
			t.Fatalf("point %d attributes=%v, want container %q", index, values, want)
		}
	}
}

func TestSecurityMetricLabelsDropHostileNodeAndBoundImage(t *testing.T) {
	identity := telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w", Pod: "p"}
	data := encodeFirst([]telemetry.MetricSample{{Identity: identity, Container: "app",
		Node: "../node\x00", Image: strings.Repeat("x", 2_000)}})
	root := readWireMust(t, data)
	rm := readWireMust(t, root[0].value)
	metrics := readWireMust(t, field(t, rm, 2).value)
	metric := readWireMust(t, metrics[0].value)
	points := readWireMust(t, field(t, metric, 5).value)
	point := readWireMust(t, points[0].value)
	for _, item := range point {
		if item.number != 7 {
			continue
		}
		pair := readWireMust(t, item.value)
		key := text(t, pair, 1)
		if key == "node" {
			t.Fatal("hostile node was exported")
		}
		if key == "image" && len(text(t, readWireMust(t, field(t, pair, 2).value), 1)) > 512 {
			t.Fatal("image label was not bounded")
		}
	}
}

func readWireMust(t *testing.T, value []byte) []wireField {
	t.Helper()
	fields, err := readWire(value)
	if err != nil {
		t.Fatal(err)
	}
	return fields
}

func TestSecurityOfferDoesNotUseCentralToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth")
	if err := os.WriteFile(path, []byte("ApiKey destination\n"), 0600); err != nil {
		t.Fatal(err)
	}
	seen := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("Authorization")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	e, err := New(config.Export{LogsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	logRecord := otlp.LogRecord{Body: otlp.Value{StringValue: "central token must not be copied"}}
	e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{logRecord}}}}}})
	select {
	case got := <-seen:
		if got != "ApiKey destination" || strings.Contains(got, "central") {
			t.Fatalf("authorization %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("destination was not offered")
	}
}

func TestSecurityOfferReturnsWhenDestinationHangs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth")
	if err := os.WriteFile(path, []byte("Bearer destination"), 0600); err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release) // before Close, which waits for the handler
	e, err := New(config.Export{LogsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	logRecord := otlp.LogRecord{Body: otlp.Value{StringValue: "x"}}
	e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{logRecord}}}}}})
	for i := 0; i < 1100; i++ {
		e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: strings.Repeat("x", 8<<10)}}}}}}}})
	}
	if time.Since(start) > 5*time.Second { // the destination never answers
		t.Fatal("Offer blocked")
	}
	e.mu.Lock()
	total, dropped := e.totalBytes(), e.queues[0].dropped
	e.mu.Unlock()
	if total > maxQueueBytes || dropped == 0 {
		t.Fatalf("queued %d bytes, dropped %d", total, dropped)
	}
	e.Close()
}

func TestSecurityAddressRules(t *testing.T) {
	d := netguard.Dialer(false)
	for _, address := range []string{"127.0.0.1:443", "[::1]:443", "10.1.2.3:443", "[fc00::1]:443", "100.64.1.2:443"} {
		if err := d.Control("tcp", address, nil); err != nil {
			t.Errorf("%s: %v", address, err)
		}
	}
	for _, address := range []string{"0.0.0.0:443", "[fe80::1]:443", "[::ffff:169.254.169.254]:443", "[::ffff:8.8.8.8]:443", "[::]:443", "[ff02::1]:443", "224.0.0.1:443", "169.254.169.254:80", "198.51.100.4:443"} {
		if err := d.Control("tcp", address, nil); err == nil {
			t.Errorf("accepted %s", address)
		}
	}
	if err := netguard.Dialer(true).Control("tcp", "198.51.100.4:443", nil); err != nil {
		t.Fatal(err)
	}
	if err := netguard.Dialer(true).Control("tcp", "169.254.169.254:443", nil); err == nil {
		t.Error("link-local accepted with external export")
	}
}

func TestSecurityPlainHTTPStaysInsideEvenWithExternalExport(t *testing.T) {
	c, err := newClient(config.Export{LogsURL: "http://198.51.100.4/v1/logs", AllowExternal: true})
	if err != nil {
		t.Fatal(err)
	}
	if ok, reason := c.send(t.Context(), "http://198.51.100.4/v1/logs", "", "", nil); ok || reason != "address refused" {
		t.Fatalf("%v %q", ok, reason)
	}
}

func TestInvalidIDsAreNotEncoded(t *testing.T) {
	for _, span := range []otlp.Span{
		{TraceID: "not-hex", SpanID: "0011223344556677"},
		{TraceID: "00112233445566778899aabbccddeeff", SpanID: ""},
		{TraceID: "00000000000000000000000000000000", SpanID: "0011223344556677"},
	} {
		body := encodeTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{
			ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{span}}},
		}}})
		if string(body) != "\x0a\x04\x0a\x00\x12\x00" {
			t.Errorf("%+v: %x", span, body)
		}
	}
}

func TestSecurityRedirectAndProxyAreDisabled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://127.0.0.1/other")
		w.WriteHeader(http.StatusFound)
	}))
	defer server.Close()
	e, err := New(config.Export{LogsURL: server.URL, AuthPath: ""}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if ok, reason := e.client.send(t.Context(), server.URL, "", "", []byte("x")); ok || reason != "status 302" {
		t.Fatalf("redirect: %v %s", ok, reason)
	}
	for _, httpClient := range e.client.clients {
		if httpClient.Transport.(*http.Transport).Proxy != nil {
			t.Fatal("proxy configured")
		}
	}
}

func TestExportRetriesAndEncodesMetrics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth")
	if err := os.WriteFile(path, []byte("Bearer export"), 0600); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	third := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current := requests.Add(1)
		if current < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		close(third)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	e, err := New(config.Export{MetricsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.OfferMetrics([]telemetry.MetricSample{{Timestamp: time.Unix(1, 2), Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w", Pod: "p"}, Container: "x", MemoryBytes: 2, MemoryLimitBytes: new(int64), CPUMillicores: 3.5, CPULimitMillicores: new(float64), Restarts: 1}})
	defer e.Close()
	select {
	case <-third:
	case <-time.After(2 * time.Second):
		t.Fatalf("requests=%d", requests.Load())
	}
}

func TestExportRetriesWithHTTPRetryAfter(t *testing.T) {
	var requests atomic.Int32
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		close(done)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	e, err := New(config.Export{LogsURL: server.URL}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{}}})
	defer e.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("requests=%d", requests.Load())
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests=%d, want 2", got)
	}
}

func TestExportClientBoundsAndRetryAfter(t *testing.T) {
	for raw, want := range map[string]time.Duration{"2": 2 * time.Second, "999": time.Minute, "-1": -1, "bad": -1} {
		if got := retryAfter(raw); got != want {
			t.Errorf("%q: %v", raw, got)
		}
	}
	path := filepath.Join(t.TempDir(), "ca")
	if err := os.WriteFile(path, []byte("not a certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(config.Export{LogsURL: "http://127.0.0.1:1", CAPath: path}, slog.Default()); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_CA_FILE") {
		t.Fatalf("CA: %v", err)
	}
	if got := signalName(0) + signalName(1) + signalName(2); got != "logstracesmetrics" {
		t.Fatal(got)
	}
}

func TestExportTraceOfferAndDropAccounting(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusAccepted) }))
	defer server.Close()
	e, err := New(config.Export{TracesURL: server.URL}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.OfferTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677"}}}}}}})
	e.Close()
	if len(e.queues[1].items) != 0 {
		t.Fatal("trace queue not drained")
	}
	e.dropAll(1, "test")
}

func TestExportCredentialRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth")
	if err := os.WriteFile(path, []byte("Bearer one"), 0600); err != nil {
		t.Fatal(err)
	}
	headers := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		headers <- r.Header.Get("Authorization")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	e, err := New(config.Export{LogsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
		ScopeLogs: []otlp.ScopeLogs{{
			LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "one"}}},
		}},
	}}})
	var got string
	select {
	case got = <-headers:
	case <-time.After(time.Second):
		t.Fatal("first authorization header was not recorded")
	}
	if got != "Bearer one" {
		t.Fatal(got)
	}
	if err := os.WriteFile(path, []byte("Bearer two"), 0600); err != nil {
		t.Fatal(err)
	}
	e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
		ScopeLogs: []otlp.ScopeLogs{{
			LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "two"}}},
		}},
	}}})
	select {
	case got = <-headers:
	case <-time.After(time.Second):
		t.Fatal("second authorization header was not recorded")
	}
	if got != "Bearer two" {
		t.Fatal(got)
	}
	e.Close()
}

func TestExportWithoutAuthenticationOmitsHeaders(t *testing.T) {
	type requestHeaders struct {
		authorization []string
		tenant        []string
	}
	check := func(t *testing.T, settings config.Export, wantAuth, wantTenant bool) {
		t.Helper()
		headers := make(chan requestHeaders, 3)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth, authPresent := r.Header["Authorization"]
			tenant, tenantPresent := r.Header["X-Scope-Orgid"]
			if authPresent {
				headers <- requestHeaders{authorization: auth}
			} else if tenantPresent {
				headers <- requestHeaders{tenant: tenant}
			} else {
				headers <- requestHeaders{}
			}
			if wantAuth != authPresent || wantTenant != tenantPresent {
				t.Errorf("headers=%v auth=%v tenant=%v", r.Header, authPresent, tenantPresent)
			}
			w.WriteHeader(http.StatusAccepted)
		}))
		defer server.Close()
		settings.LogsURL, settings.TracesURL, settings.MetricsURL = server.URL+"/logs", server.URL+"/traces", server.URL+"/metrics"
		e, err := New(settings, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "log"}}}}}}}})
		e.OfferTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677"}}}}}}})
		e.OfferMetrics([]telemetry.MetricSample{{Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w", Pod: "p"}, Container: "a"}})
		defer e.Close()
		for range 3 {
			select {
			case <-headers:
			case <-time.After(time.Second):
				t.Fatal("not all signals arrived")
			}
		}
	}
	t.Run("no authentication", func(t *testing.T) { check(t, config.Export{}, false, false) })
	t.Run("tenant only", func(t *testing.T) { check(t, config.Export{Tenant: "shop"}, false, true) })
}

func TestExport401IsNotRetriedAndLogsStatus(t *testing.T) {
	var requests atomic.Int32
	seen := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		seen <- struct{}{}
	}))
	defer server.Close()
	var logs bytes.Buffer
	e, err := New(config.Export{LogsURL: server.URL}, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	e.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "x"}}}}}}}})
	select {
	case <-seen:
	case <-time.After(time.Second):
		t.Fatal("request was not sent")
	}
	e.Close()
	e.report(0)
	if requests.Load() != 1 || !strings.Contains(logs.String(), "status 401") {
		t.Fatalf("requests=%d logs=%q", requests.Load(), logs.String())
	}
}
