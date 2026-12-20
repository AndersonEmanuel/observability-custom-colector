package export

import (
	"bytes"
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/netguard"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

func newTestExporter(settings config.Export, logger *slog.Logger) (*Exporter, error) {
	legacyURLs := [3]string{settings.LogsURL, settings.TracesURL, settings.MetricsURL}
	legacyAuthorizationPaths := [3]string{settings.LogsAuthorizationPath, settings.TracesAuthorizationPath, settings.MetricsAuthorizationPath}
	legacyTenants := [3]string{settings.LogsTenant, settings.TracesTenant, settings.MetricsTenant}
	for signalIndex, legacyURL := range legacyURLs {
		if legacyURL != "" && len(settings.Destinations[signalIndex]) == 0 {
			authorizationPath, tenant := legacyAuthorizationPaths[signalIndex], legacyTenants[signalIndex]
			if authorizationPath == "" {
				authorizationPath = settings.AuthPath
			}
			if tenant == "" {
				tenant = settings.Tenant
			}
			settings.Destinations[signalIndex] = []config.Destination{{
				URL:                  legacyURL,
				AuthorizationPath:    authorizationPath,
				Tenant:               tenant,
				CAPath:               settings.CAPath,
				AllowExternal:        settings.AllowExternal,
				Timeout:              10 * time.Second,
				RetryEnabled:         true,
				RetryInitialInterval: 50 * time.Millisecond,
				RetryMaxInterval:     200 * time.Millisecond,
				RetryMaxElapsedTime:  5 * time.Second,
				Compression:          "none",
				QueueMaxSize:         4 << 20,
				RetryOnHTTP429:       true,
				QueueDrainTimeout:    2 * time.Second,
			}}
		}
	}
	return New(settings, logger)
}

func TestSecurityUnreadableAuthorizationNamesSetting(t *testing.T) {
	_, err := New(config.Export{Destinations: [3][]config.Destination{{{
		URL:                  "http://127.0.0.1:1",
		AuthorizationPath:    filepath.Join(t.TempDir(), "secret"),
		AuthorizationSetting: "COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE",
	}}}}, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("authorization error=%v", err)
	}
}

// readWire is deliberately independent from the encoder helpers above.
type wireField struct {
	number, wire uint64
	value        []byte
	fixed        uint64
}

func readWire(data []byte) ([]wireField, error) {
	var result []wireField
	for len(data) > 0 {
		tag, bytesRead := binary.Uvarint(data)
		if bytesRead <= 0 {
			return nil, os.ErrInvalid
		}
		data = data[bytesRead:]
		field := wireField{number: tag >> 3, wire: tag & 7}
		switch field.wire {
		case 0:
			value, bytesRead := binary.Uvarint(data)
			if bytesRead <= 0 {
				return nil, os.ErrInvalid
			}
			field.fixed = value
			data = data[bytesRead:]
		case 1:
			if len(data) < 8 {
				return nil, os.ErrInvalid
			}
			field.fixed = binary.LittleEndian.Uint64(data[:8])
			data = data[8:]
		case 2:
			length, bytesRead := binary.Uvarint(data)
			if bytesRead <= 0 || length > uint64(len(data)-bytesRead) {
				return nil, os.ErrInvalid
			}
			field.value = data[bytesRead : bytesRead+int(length)]
			data = data[bytesRead+int(length):]
		default:
			return nil, os.ErrInvalid
		}
		result = append(result, field)
	}
	return result, nil
}
func one(t *testing.T, fields []wireField, number, wire uint64) wireField {
	t.Helper()
	for _, field := range fields {
		if field.number == number {
			if field.wire != wire {
				t.Fatalf("field %d wire %d, want %d", number, field.wire, wire)
			}
			return field
		}
	}
	t.Fatalf("missing field %d", number)
	return wireField{}
}

func TestProtobufUsesOTLPFieldNumbersAndWireTypes(t *testing.T) {
	logs := encodeLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{Resource: otlp.Resource{Attributes: []otlp.Attribute{otlp.String("k8s.cluster.name", "c")}}, ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{TimeUnixNano: 7, SeverityNumber: 17, SeverityText: "ERROR", Body: otlp.Value{StringValue: "x"},
		Attributes: []otlp.Attribute{otlp.String("request.id", "42")}, TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677"}}}}}}})
	root, _ := readWire(logs)
	rl := one(t, root, 1, 2)
	rlf, _ := readWire(rl.value)
	one(t, rlf, 1, 2)
	sl := one(t, rlf, 2, 2)
	slf, _ := readWire(sl.value)
	lr := one(t, slf, 2, 2)
	lrf, _ := readWire(lr.value)
	one(t, lrf, 1, 1)
	attributeFields, _ := readWire(field(t, lrf, 6).value)
	valueFields, _ := readWire(field(t, attributeFields, 2).value)
	if text(t, attributeFields, 1) != "request.id" || text(t, valueFields, 1) != "42" ||
		text(t, lrf, 9) != "\x00\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff" ||
		text(t, lrf, 10) != "\x00\x11\x22\x33\x44\x55\x66\x77" {
		t.Fatal("invalid OTLP log attributes or correlation IDs")
	}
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
		resourceMetrics, _ := readWire(resourceMetric.value)
		resource := field(t, resourceMetrics, 1)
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
			keyValue, _ := readWire(attributes.value)
			key := text(t, keyValue, 1)
			any, _ := readWire(field(t, keyValue, 2).value)
			gotResource[key] = text(t, any, 1)
		}
		if !reflect.DeepEqual(gotResource, wantResource) {
			t.Fatalf("resource=%v want=%v", gotResource, wantResource)
		}
		scope := field(t, resourceMetrics, 2)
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
				keyValue, _ := readWire(candidate.value)
				pointAttributes[text(t, keyValue, 1)] = text(t, readWireMust(t, mustField(t, keyValue, 2).value), 1)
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
		resourceMetrics, _ := readWire(resourceMetric.value)
		metrics := readWireMust(t, field(t, resourceMetrics, 2).value)
		metricFields := readWireMust(t, metrics[0].value)
		gaugeFields := readWireMust(t, field(t, metricFields, 5).value)
		point := readWireMust(t, field(t, gaugeFields, 1).value)
		got := map[string]string{}
		for _, item := range point {
			if item.number != 7 {
				continue
			}
			keyValue := readWireMust(t, item.value)
			got[text(t, keyValue, 1)] = text(t, readWireMust(t, field(t, keyValue, 2).value), 1)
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
	resourceMetrics := readWireMust(t, root[0].value)
	metrics := readWireMust(t, field(t, resourceMetrics, 2).value)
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
	resourceMetrics := readWireMust(t, root[0].value)
	metrics := readWireMust(t, field(t, resourceMetrics, 2).value)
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
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		seen <- request.Header.Get("Authorization")
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	logRecord := otlp.LogRecord{Body: otlp.Value{StringValue: "central token must not be copied"}}
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{logRecord}}}}}})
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
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		select {
		case <-request.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release) // before Close, which waits for the handler
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	logRecord := otlp.LogRecord{Body: otlp.Value{StringValue: "x"}}
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{logRecord}}}}}})
	for i := 0; i < 1100; i++ {
		exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: strings.Repeat("x", 8<<10)}}}}}}}})
	}
	if time.Since(start) > 5*time.Second { // the destination never answers
		t.Fatal("Offer blocked")
	}
	target := exporter.destinations[0][0]
	state := target.queueState()
	target.metrics.mu.Lock()
	dropped := target.metrics.droppedEntries[slices.Index(dropReasons, reasonQueueFull)]
	target.metrics.mu.Unlock()
	if state.bytes > state.capacity || dropped == 0 {
		t.Fatalf("queued %d of %d bytes, dropped %d", state.bytes, state.capacity, dropped)
	}
	exporter.Close()
}

func TestSecurityAddressRules(t *testing.T) {
	dialer := netguard.Dialer(false)
	for _, address := range []string{"127.0.0.1:443", "[::1]:443", "10.1.2.3:443", "[fc00::1]:443", "100.64.1.2:443"} {
		if err := dialer.Control("tcp", address, nil); err != nil {
			t.Errorf("%s: %v", address, err)
		}
	}
	for _, address := range []string{"0.0.0.0:443", "[fe80::1]:443", "[::ffff:169.254.169.254]:443", "[::ffff:8.8.8.8]:443", "[::]:443", "[ff02::1]:443", "224.0.0.1:443", "169.254.169.254:80", "198.51.100.4:443"} {
		if err := dialer.Control("tcp", address, nil); err == nil {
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
	target, err := newDestination(config.Destination{URL: "http://198.51.100.4/v1/logs", AllowExternal: true}, true, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result := target.attempt(t.Context(), []byte("x"), "", 1); result.kind != outcomeTemporary || result.reason != reasonAddressRefused || result.retry {
		t.Fatalf("%+v", result)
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
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Location", "http://127.0.0.1/other")
		writer.WriteHeader(http.StatusFound)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL, AuthPath: ""}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	target := exporter.destinations[0][0]
	if result := target.attempt(t.Context(), []byte("x"), "", 1); result.kind != outcomePermanent || result.status != http.StatusFound {
		t.Fatalf("redirect: %+v", result)
	}
	if target.http.Transport.(*http.Transport).Proxy != nil {
		t.Fatal("proxy configured")
	}
}

func TestExportRetriesAndEncodesMetrics(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth")
	if err := os.WriteFile(path, []byte("Bearer export"), 0600); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	third := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		current := requests.Add(1)
		if current < 3 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		close(third)
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{MetricsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	registry := selfmetrics.New("test")
	registry.Set("cycle_duration_seconds", 0.3)
	exporter.SetSelfMetrics(registry)
	exporter.OfferMetrics([]telemetry.MetricSample{{Timestamp: time.Unix(1, 2), Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w", Pod: "p"}, Container: "x", MemoryBytes: 2, MemoryLimitBytes: new(int64), CPUMillicores: 3.5, CPULimitMillicores: new(float64), Restarts: 1}})
	defer exporter.Close()
	select {
	case <-third:
	case <-time.After(2 * time.Second):
		t.Fatalf("requests=%d", requests.Load())
	}
}

func TestExportRetriesWithHTTPRetryAfter(t *testing.T) {
	var requests atomic.Int32
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			writer.Header().Set("Retry-After", "0")
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		close(done)
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "x"}}}}}}}})
	defer exporter.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("requests=%d", requests.Load())
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("requests=%d, want 2", got)
	}
}

func TestExportRetriesSimulatedNinetySecondOutage(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) < 5 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{
		URL: server.URL, Timeout: time.Second, RetryEnabled: true, RetryInitialInterval: time.Millisecond,
		RetryMaxInterval: 2 * time.Millisecond, RetryMaxElapsedTime: 90 * time.Second, Compression: "none", QueueMaxSize: 256 << 10,
	}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	result := exporter.destinations[0][0].deliver(t.Context(), []byte("batch"), "", 1, nil)
	if result.kind != outcomeDelivered || requests.Load() != 5 {
		t.Fatalf("result=%+v requests=%d", result, requests.Load())
	}
}

func TestExport400IsNotRetried(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{
		URL: server.URL, Timeout: time.Second, RetryEnabled: true, RetryInitialInterval: time.Millisecond,
		RetryMaxInterval: time.Millisecond, RetryMaxElapsedTime: time.Second, Compression: "none", QueueMaxSize: 256 << 10,
	}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	result := exporter.destinations[0][0].deliver(t.Context(), []byte("batch"), "", 1, nil)
	if result.kind != outcomePermanent || result.status != 400 || requests.Load() != 1 {
		t.Fatalf("result=%+v requests=%d", result, requests.Load())
	}
}

func TestExportSendersRunInParallel(t *testing.T) {
	var current, maximum atomic.Int32
	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		value := current.Add(1)
		for {
			old := maximum.Load()
			if value <= old || maximum.CompareAndSwap(old, value) {
				break
			}
		}
		entered <- struct{}{}
		<-release
		current.Add(-1)
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{
		URL: server.URL, Timeout: time.Second, RetryEnabled: false, RetryInitialInterval: time.Second,
		RetryMaxInterval: time.Second, Compression: "none", QueueMaxSize: 1 << 20, Senders: 4,
	}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for index := range 16 {
		exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
			Resource:  otlp.Resource{Attributes: []otlp.Attribute{otlp.String("k8s.pod.name", strconv.Itoa(index))}},
			ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "x"}}}}},
		}}})
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			close(release)
			exporter.Close()
			t.Fatal("parallel sender did not start")
		}
	}
	close(release)
	exporter.Close()
	if maximum.Load() < 2 {
		t.Fatalf("maximum concurrent requests=%d", maximum.Load())
	}
}

func TestExportQueueFullRefusesNewestBatch(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		select {
		case <-release:
		case <-request.Context().Done():
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	defer close(release)
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{{URL: server.URL, Compression: "none", QueueMaxSize: 256 << 10, QueueDrainTimeout: 50 * time.Millisecond}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "first"}}}}}}}})
	for range 100 {
		exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: strings.Repeat("x", 8<<10)}}}}}}}})
	}
	current := exporter.destinations[0][0].shards[0]
	current.mu.Lock()
	head := append(append([]*fragment(nil), current.inflight...), current.pending...)
	current.mu.Unlock()
	if len(head) == 0 || !bytes.Contains(head[0].body, []byte("first")) {
		t.Fatal("queue full evicted the oldest batch")
	}
}

func TestExportClientBoundsAndRetryAfter(t *testing.T) {
	for raw, want := range map[string]time.Duration{"2": 2 * time.Second, "999": 999 * time.Second, "-1": -1, "bad": -1} {
		if got := retryAfter(raw); got != want {
			t.Errorf("%q: %v", raw, got)
		}
	}
	path := filepath.Join(t.TempDir(), "ca")
	if err := os.WriteFile(path, []byte("not a certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := newTestExporter(config.Export{LogsURL: "http://127.0.0.1:1", CAPath: path}, slog.Default()); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_CA_FILE") {
		t.Fatalf("CA: %v", err)
	}
	if got := signalName(0) + signalName(1) + signalName(2); got != "logstracesmetrics" {
		t.Fatal(got)
	}
}

func TestExportTraceOfferAndDropAccounting(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusAccepted) }))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{TracesURL: server.URL}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	exporter.OfferTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677"}}}}}}})
	exporter.Close()
	if state := exporter.destinations[1][0].queueState(); state.records != 0 || state.bytes != 0 {
		t.Fatalf("trace queue not drained: %+v", state)
	}
}

func TestExportCredentialRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth")
	if err := os.WriteFile(path, []byte("Bearer one"), 0600); err != nil {
		t.Fatal(err)
	}
	headers := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		headers <- request.Header.Get("Authorization")
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL, AuthPath: path}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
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
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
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
	exporter.Close()
}

func TestExportWithoutAuthenticationOmitsHeaders(t *testing.T) {
	type requestHeaders struct {
		authorization []string
		tenant        []string
	}
	check := func(t *testing.T, settings config.Export, wantAuth, wantTenant bool) {
		t.Helper()
		headers := make(chan requestHeaders, 3)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			auth, authPresent := request.Header["Authorization"]
			tenant, tenantPresent := request.Header["X-Scope-Orgid"]
			if authPresent {
				headers <- requestHeaders{authorization: auth}
			} else if tenantPresent {
				headers <- requestHeaders{tenant: tenant}
			} else {
				headers <- requestHeaders{}
			}
			if wantAuth != authPresent || wantTenant != tenantPresent {
				t.Errorf("headers=%v auth=%v tenant=%v", request.Header, authPresent, tenantPresent)
			}
			writer.WriteHeader(http.StatusAccepted)
		}))
		defer server.Close()
		settings.LogsURL, settings.TracesURL, settings.MetricsURL = server.URL+"/logs", server.URL+"/traces", server.URL+"/metrics"
		exporter, err := newTestExporter(settings, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "log"}}}}}}}})
		exporter.OfferTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677"}}}}}}})
		exporter.OfferMetrics([]telemetry.MetricSample{{Identity: telemetry.PodIdentity{Cluster: "c", Namespace: "n", Workload: "w", Pod: "p"}, Container: "a"}})
		defer exporter.Close()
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

func TestExportUsesPerSignalCredentials(t *testing.T) {
	logsPath := filepath.Join(t.TempDir(), "logs-auth")
	tracesPath := filepath.Join(t.TempDir(), "traces-auth")
	if err := os.WriteFile(logsPath, []byte("Bearer logs\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tracesPath, []byte("Bearer traces\n"), 0600); err != nil {
		t.Fatal(err)
	}
	headers := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		headers <- request.Header.Get("Authorization") + ":" + request.Header.Get("X-Scope-OrgID")
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{
		LogsURL: server.URL + "/logs", TracesURL: server.URL + "/traces",
		AuthPath: logsPath, Tenant: "shared", TracesAuthorizationPath: tracesPath, TracesTenant: "traces-tenant",
	}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "log"}}}}}}}})
	exporter.OfferTraces(otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677"}}}}}}})
	seen := map[string]bool{}
	for range 2 {
		select {
		case header := <-headers:
			seen[header] = true
		case <-time.After(time.Second):
			t.Fatal("not all signals arrived")
		}
	}
	if !seen["Bearer logs:shared"] || !seen["Bearer traces:traces-tenant"] {
		t.Fatalf("headers: %v", seen)
	}
}

func TestExportFansOutToIndependentDestinations(t *testing.T) {
	type received struct {
		body   []byte
		auth   string
		tenant string
	}
	results := make(chan received, 2)
	makeServer := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			body, err := io.ReadAll(request.Body)
			if err != nil {
				t.Error(err)
			}
			results <- received{body, request.Header.Get("Authorization"), request.Header.Get("X-Scope-OrgID")}
			writer.WriteHeader(http.StatusAccepted)
		}))
	}
	first, second := makeServer(), makeServer()
	defer first.Close()
	defer second.Close()
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{
		{URL: first.URL, Tenant: "team"},
		{URL: second.URL, Tenant: "central"},
	}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "same"}}}}}}}})
	var values [2]received
	for index := range values {
		select {
		case values[index] = <-results:
		case <-time.After(time.Second):
			t.Fatal("destination did not receive the batch")
		}
	}
	if !bytes.Equal(values[0].body, values[1].body) || values[0].tenant == values[1].tenant || values[0].auth != "" || values[1].auth != "" {
		t.Fatalf("fan-out results=%+v", values)
	}
}

func TestExportQueueFullUpdatesEndpointMetrics(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		<-release
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	registry := selfmetrics.New("test")
	exporter.SetSelfMetrics(registry)
	value := otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: strings.Repeat("x", 8<<10)}}}}}}}}
	for range 600 {
		exporter.OfferLogs(value)
	}
	found := false
	for _, sample := range registry.Samples() {
		if sample.Name == "items_dropped_total" && sample.Value > 0 && hasLabels(sample.Labels, map[string]string{"signal": "logs", "destination": "export", "endpoint": "0", "reason": "queue_full"}) {
			found = true
		}
	}
	close(release)
	exporter.Close()
	if !found {
		t.Fatal("queue-full drop metric was not recorded")
	}
}

func hasLabels(labels []selfmetrics.Label, expected map[string]string) bool {
	for _, label := range labels {
		if expected[label.Name] != label.Value {
			return false
		}
		delete(expected, label.Name)
	}
	return len(expected) == 0
}

func TestExport401IsNotRetriedAndLogsStatus(t *testing.T) {
	var requests atomic.Int32
	seen := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusUnauthorized)
		seen <- struct{}{}
	}))
	defer server.Close()
	var logs bytes.Buffer
	exporter, err := newTestExporter(config.Export{LogsURL: server.URL}, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "x"}}}}}}}})
	select {
	case <-seen:
	case <-time.After(time.Second):
		t.Fatal("request was not sent")
	}
	exporter.Close()
	if requests.Load() != 1 || !strings.Contains(logs.String(), "status=401") || strings.Contains(logs.String(), "127.0.0.1") {
		t.Fatalf("requests=%d logs=%q", requests.Load(), logs.String())
	}
}

func TestExportGzipAndPlainDestinationsReceiveExpectedBodies(t *testing.T) {
	type received struct {
		encoding string
		body     []byte
	}
	results := make(chan received, 2)
	makeServer := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			body, err := io.ReadAll(request.Body)
			if err != nil {
				t.Error(err)
			}
			results <- received{request.Header.Get("Content-Encoding"), body}
			writer.WriteHeader(http.StatusAccepted)
		}))
	}
	compressed, plain := makeServer(), makeServer()
	defer compressed.Close()
	defer plain.Close()
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{
		{URL: compressed.URL, Compression: "gzip", Timeout: time.Second, RetryEnabled: false, RetryInitialInterval: time.Second, RetryMaxInterval: time.Second, QueueMaxSize: 256 << 10},
		{URL: plain.URL, Compression: "none", Timeout: time.Second, RetryEnabled: false, RetryInitialInterval: time.Second, RetryMaxInterval: time.Second, QueueMaxSize: 256 << 10},
	}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{Body: otlp.Value{StringValue: "same body"}}}}}}}})
	var values [2]received
	for index := range values {
		select {
		case values[index] = <-results:
		case <-time.After(time.Second):
			t.Fatal("destination did not receive body")
		}
	}
	compressedValue, plainValue := values[0], values[1]
	if compressedValue.encoding == "" {
		compressedValue, plainValue = plainValue, compressedValue
	}
	var decoded bytes.Buffer
	reader, err := gzip.NewReader(bytes.NewReader(compressedValue.body))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(&decoded, reader)
	_ = reader.Close()
	if compressedValue.encoding != "gzip" || plainValue.encoding != "" || decoded.Len() == 0 || bytes.Equal(compressedValue.body, plainValue.body) {
		t.Fatalf("received=%+v decoded=%d", values, decoded.Len())
	}
}

func TestSecurityHeadersFileRejectsInjectionForbiddenAndOversized(t *testing.T) {
	for _, content := range []string{"X-Test: good\r\nInjected: bad", "Authorization: secret", strings.Repeat("x", 8<<10) + "x"} {
		path := filepath.Join(t.TempDir(), "headers")
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{URL: "http://127.0.0.1:1", HeadersPath: path, Timeout: time.Second, RetryEnabled: false, RetryInitialInterval: time.Second, RetryMaxInterval: time.Second, QueueMaxSize: 256 << 10}}}}, slog.Default())
		if err == nil || !strings.Contains(err.Error(), "HEADERS_FILE") {
			t.Fatalf("content %q rejected with error %v", content, err)
		}
	}
}

func TestSecurityHeadersFileRejectsForbiddenHeaderNames(t *testing.T) {
	path := filepath.Join(t.TempDir(), "headers")
	if err := os.WriteFile(path, []byte("Content-Length: 4\n"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{URL: "http://127.0.0.1:1", HeadersPath: path}}}}, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "HEADERS_FILE") {
		t.Fatalf("error=%v", err)
	}
}

func TestExportMutualTLSClientCertificate(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusAccepted) }))
	server.Config.TLSConfig = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	server.StartTLS()
	defer server.Close()
	certificate := server.TLS.Certificates[0]
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificate.Certificate[0]})
	// httptest uses an RSA key; x509.MarshalPKCS8PrivateKey keeps this test independent of key type.
	keyDER, err := x509.MarshalPKCS8PrivateKey(certificate.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	temporary := t.TempDir()
	certificatePath, keyPath, caPath := filepath.Join(temporary, "client.crt"), filepath.Join(temporary, "client.key"), filepath.Join(temporary, "ca.crt")
	if err := os.WriteFile(certificatePath, certificatePEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, certificatePEM, 0600); err != nil {
		t.Fatal(err)
	}
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{URL: server.URL, CAPath: caPath, ClientCertificatePath: certificatePath, ClientKeyPath: keyPath, Timeout: time.Second, RetryEnabled: false, RetryInitialInterval: time.Second, RetryMaxInterval: time.Second, QueueMaxSize: 256 << 10}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{}}})
}

func TestExportOffersAllMetricFamilies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusAccepted) }))
	defer server.Close()
	exporter, err := newTestExporter(config.Export{Destinations: [3][]config.Destination{{{URL: server.URL, Timeout: time.Second, RetryEnabled: false, RetryInitialInterval: time.Second, RetryMaxInterval: time.Second, QueueMaxSize: 256 << 10}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	registry := selfmetrics.New("test")
	exporter.SetSelfMetrics(registry)
	exporter.OfferMetricsAndWorkloads(nil, []telemetry.WorkloadMetric{{Namespace: "shop", Name: "api", Cluster: "prod", ServiceName: "api", Kind: "deployment", Desired: 1, Available: 1}})
	exporter.OfferWorkloads([]telemetry.WorkloadMetric{{Namespace: "shop", Name: "api", Cluster: "prod", ServiceName: "api", Kind: "deployment", Desired: 1, Available: 1}})
	exporter.OfferSelfMetrics([]selfmetrics.Sample{{Name: "sample", Value: 1}})
	exporter.Close()
}
