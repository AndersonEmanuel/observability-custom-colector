package main

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/pem"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testWireField struct {
	number, wire uint64
	value        []byte
}

func readTestWire(data []byte) ([]testWireField, error) {
	var fields []testWireField
	for len(data) > 0 {
		tag, bytesRead := binary.Uvarint(data)
		if bytesRead <= 0 {
			return nil, os.ErrInvalid
		}
		data = data[bytesRead:]
		field := testWireField{number: tag >> 3, wire: tag & 7}
		switch field.wire {
		case 0:
			_, bytesRead = binary.Uvarint(data)
			if bytesRead <= 0 {
				return nil, os.ErrInvalid
			}
			data = data[bytesRead:]
		case 1:
			if len(data) < 8 {
				return nil, os.ErrInvalid
			}
			data = data[8:]
		case 2:
			length, size := binary.Uvarint(data)
			if size <= 0 || length > uint64(len(data)-size) {
				return nil, os.ErrInvalid
			}
			field.value = data[size : size+int(length)]
			data = data[size+int(length):]
		default:
			return nil, os.ErrInvalid
		}
		fields = append(fields, field)
	}
	return fields, nil
}

func testField(fields []testWireField, number uint64) (testWireField, bool) {
	for _, field := range fields {
		if field.number == number {
			return field, true
		}
	}
	return testWireField{}, false
}

func testAttributes(message []byte) (map[string]string, error) {
	fields, err := readTestWire(message)
	if err != nil {
		return nil, err
	}
	return testAttributeFields(fields, 1)
}

func testAttributeFields(fields []testWireField, attributeNumber uint64) (map[string]string, error) {
	result := map[string]string{}
	for _, field := range fields {
		if field.number != attributeNumber {
			continue
		}
		attribute, err := readTestWire(field.value)
		if err != nil {
			return nil, err
		}
		key, ok := testField(attribute, 1)
		if !ok {
			continue
		}
		value, ok := testField(attribute, 2)
		if !ok {
			continue
		}
		any, err := readTestWire(value.value)
		if err != nil {
			return nil, err
		}
		text, ok := testField(any, 1)
		if ok {
			result[string(key.value)] = string(text.value)
		}
	}
	return result, nil
}

func testResourceAttributes(data []byte) ([]map[string]string, error) {
	root, err := readTestWire(data)
	if err != nil {
		return nil, err
	}
	var result []map[string]string
	for _, item := range root {
		if item.number != 1 {
			continue
		}
		resourceSignal, err := readTestWire(item.value)
		if err != nil {
			return nil, err
		}
		resource, ok := testField(resourceSignal, 1)
		if !ok {
			continue
		}
		attributes, err := testAttributes(resource.value)
		if err != nil {
			return nil, err
		}
		result = append(result, attributes)
	}
	return result, nil
}

func testMetricPointAttributes(data []byte) ([]map[string]string, error) {
	root, err := readTestWire(data)
	if err != nil {
		return nil, err
	}
	var result []map[string]string
	for _, item := range root {
		if item.number != 1 {
			continue
		}
		resourceMetrics, err := readTestWire(item.value)
		if err != nil {
			return nil, err
		}
		scope, ok := testField(resourceMetrics, 2)
		if !ok {
			continue
		}
		scopeFields, _ := readTestWire(scope.value)
		for _, metric := range scopeFields {
			if metric.number != 2 {
				continue
			}
			metricFields, _ := readTestWire(metric.value)
			gauge, ok := testField(metricFields, 5)
			if !ok {
				continue
			}
			gaugeFields, _ := readTestWire(gauge.value)
			for _, point := range gaugeFields {
				if point.number != 1 {
					continue
				}
				pointFields, err := readTestWire(point.value)
				if err != nil {
					return nil, err
				}
				var pointAttributes []testWireField
				for _, field := range pointFields {
					if field.number == 7 {
						pointAttributes = append(pointAttributes, field)
					}
				}
				attributes, err := testAttributeFields(pointAttributes, 7)
				if err != nil {
					return nil, err
				}
				result = append(result, attributes)
			}
		}
	}
	return result, nil
}

func TestRunRefusesAMissingSetting(t *testing.T) {
	t.Setenv("COLLECTOR_CLUSTER_NAME", "")
	err := run(t.Context(), slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "COLLECTOR_CLUSTER_NAME") {
		t.Fatalf("got %v", err)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

// TestRunEndToEnd runs the process wiring against a Kubernetes API and an intake over HTTP.
func TestRunEndToEnd(t *testing.T) {
	requestContext, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	logRequested := make(chan struct{}, 1)
	kubernetes := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || !strings.Contains(request.URL.Path, "/namespaces/shop/") && request.URL.Path != "/version" {
			t.Errorf("unexpected request %s %s", request.Method, request.URL.Path)
		}
		if strings.HasSuffix(request.URL.Path, "/pods/pay-1/log") {
			select {
			case logRequested <- struct{}{}:
			default:
			}
			_, _ = writer.Write([]byte(time.Now().UTC().Format(time.RFC3339Nano) + " ERROR payment refused\n"))
			return
		}
		if strings.Contains(request.URL.Path, "metrics.k8s.io") {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"pay-1","namespace":"shop","uid":"u"},"status":{"phase":"Running",
			"podIPs":[{"ip":"127.0.0.1"}],"containerStatuses":[{"name":"app"}]}}]}`))
	}))
	defer kubernetes.Close()
	bodies := make(chan string, 1)
	otlpPaths := make(chan string, 100)
	port := freePort(t)
	central := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusAccepted)
		if strings.HasPrefix(request.URL.Path, "/v1/") {
			otlpPaths <- request.URL.Path
			return
		}
		body, _ := io.ReadAll(request.Body)
		select {
		case bodies <- string(body):
		default:
		}
	}))
	defer central.Close()

	dir := t.TempDir()
	token, certificateAuthority := filepath.Join(dir, "token"), filepath.Join(dir, "ca.crt")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: kubernetes.Certificate().Raw})
	for path, content := range map[string][]byte{token: []byte("t"), certificateAuthority: certificate} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"COLLECTOR_CLUSTER_NAME": "prod-a", "COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_KUBERNETES_URL": kubernetes.URL, "COLLECTOR_KUBERNETES_TOKEN_FILE": token, "COLLECTOR_KUBERNETES_CA_FILE": certificateAuthority,
		"COLLECTOR_CENTRAL_URL": central.URL, "COLLECTOR_CENTRAL_TOKEN_FILE": token,
		"COLLECTOR_CENTRAL_OTLP_URL": central.URL, "COLLECTOR_LOGS_ENABLED": "true", "COLLECTOR_LOGS_NAMESPACES": "shop",
		"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_TRACES_NAMESPACES": "shop", "COLLECTOR_TRACES_PORT": port,
		"COLLECTOR_METRICS_INTERVAL": "15s",
	} {
		t.Setenv(name, value)
	}
	done := make(chan error, 1)
	go func() { done <- run(requestContext, slog.New(slog.DiscardHandler)) }()
	select {
	case body := <-bodies:
		if !strings.Contains(body, `"pod":"pay-1"`) || !strings.Contains(body, `"samples":[]`) {
			t.Errorf("got %s", body)
		}
	case <-requestContext.Done():
		t.Fatal("no batch was sent")
	}
	// The log request confirms that discovery published the pod to the shared inventory.
	select {
	case <-logRequested:
	case <-requestContext.Done():
		t.Fatal("no log request for the discovered pod")
	}
	const span = `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0af7651916cd43dd8448eb211c80319c",
		"spanId":"b7ad6b7169203331","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]}]}`
	answer, err := http.Post("http://127.0.0.1:"+port+"/v1/traces", "application/json", strings.NewReader(span))
	if err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	var path string
	select {
	case path = <-otlpPaths:
	case <-time.After(time.Second):
		t.Fatal("trace path was not recorded")
	}
	if answer.StatusCode != http.StatusOK || path != "/v1/traces" {
		t.Errorf("trace: got %d, %s", answer.StatusCode, path)
	}
	cancel() // as SIGTERM does
	var runErr error
	select {
	case runErr = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("collector did not stop")
	}
	if runErr != nil {
		t.Errorf("a stopped collector returned %v", runErr)
	}
}

func TestRunStandaloneEndToEnd(t *testing.T) {
	requestContext, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	kubernetes := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet || !strings.Contains(request.URL.Path, "/namespaces/shop/") && request.URL.Path != "/version" {
			t.Errorf("unexpected Kubernetes request %s %s", request.Method, request.URL.Path)
		}
		if strings.HasSuffix(request.URL.Path, "/pods/my-app-dpl-2-7c9f8d6b5-x2k4q/log") {
			_, _ = writer.Write([]byte(time.Now().UTC().Format(time.RFC3339Nano) + " ERROR password=hunter2\n"))
			return
		}
		if strings.Contains(request.URL.Path, "metrics.k8s.io") {
			_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"my-app-dpl-2-7c9f8d6b5-x2k4q","namespace":"shop"},
				"containers":[{"name":"app","usage":{"memory":"32Mi","cpu":"5m"}},
				{"name":"istio-proxy","usage":{"memory":"8Mi","cpu":"1m"}}]}]}`))
			return
		}
		if strings.Contains(request.URL.Path, "/replicasets") {
			_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"my-app-dpl-2-7c9f8d6b5","namespace":"shop","uid":"rs",
				"ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"my-app-dpl-2","uid":"deployment","controller":true}]}}]}`))
			return
		}
		if strings.Contains(request.URL.Path, "/jobs") || strings.Contains(request.URL.Path, "/events") {
			_, _ = writer.Write([]byte(`{"items":[]}`))
			return
		}
		_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"my-app-dpl-2-7c9f8d6b5-x2k4q","namespace":"shop","uid":"u",
			"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"my-app-dpl-2-7c9f8d6b5","uid":"rs","controller":true}]},
			"spec":{"containers":[{"name":"app"},{"name":"istio-proxy"}]},
			"status":{"phase":"Running","podIPs":[{"ip":"127.0.0.1"}],
			"containerStatuses":[{"name":"app"},{"name":"istio-proxy"}]}}]}`))
	}))
	defer kubernetes.Close()
	hang := make(chan struct{})
	type exported struct {
		path string
		body []byte
	}
	exports := make(chan exported, 20)
	destination := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if request.Header.Get("Content-Encoding") == "gzip" {
			reader, err := gzip.NewReader(strings.NewReader(string(body)))
			if err == nil {
				body, _ = io.ReadAll(reader)
				_ = reader.Close()
			}
		}
		exports <- exported{path: request.URL.Path, body: body}
		select {
		case <-hang:
		case <-request.Context().Done():
		case <-time.After(time.Second):
		}
	}))
	defer destination.Close()
	defer close(hang)
	port := freePort(t)
	dir := t.TempDir()
	token, certificateAuthority := filepath.Join(dir, "token"), filepath.Join(dir, "ca.crt")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: kubernetes.Certificate().Raw})
	for path, content := range map[string][]byte{token: []byte("t"), certificateAuthority: certificate} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"COLLECTOR_CLUSTER_NAME": "prod-a", "COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_KUBERNETES_URL": kubernetes.URL, "COLLECTOR_KUBERNETES_TOKEN_FILE": token,
		"COLLECTOR_KUBERNETES_CA_FILE": certificateAuthority, "COLLECTOR_LOGS_ENABLED": "true",
		"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_TRACES_PORT": port,
		"COLLECTOR_LOGS_EXPORT_URL":    destination.URL + "/v1/logs",
		"COLLECTOR_TRACES_EXPORT_URL":  destination.URL + "/v1/traces",
		"COLLECTOR_METRICS_EXPORT_URL": destination.URL + "/v1/metrics",
		"COLLECTOR_METRICS_INTERVAL":   "15s",
	} {
		t.Setenv(name, value)
	}
	done := make(chan error, 1)
	go func() { done <- run(requestContext, slog.New(slog.NewTextHandler(os.Stderr, nil))) }()
	seen := map[string][]byte{}
	for len(seen) < 2 {
		select {
		case item := <-exports:
			seen[item.path] = item.body
		case <-time.After(22 * time.Second):
			t.Fatal("standalone export did not receive logs and metrics")
		}
	}
	answer, err := http.Post("http://127.0.0.1:"+port+"/v1/traces", "application/json",
		strings.NewReader(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"b7ad6b7169203331","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	if answer.StatusCode != http.StatusOK {
		t.Fatalf("standalone trace status=%d", answer.StatusCode)
	}
	for _, ok := seen["/v1/traces"]; !ok; _, ok = seen["/v1/traces"] {
		select {
		case item := <-exports:
			seen[item.path] = item.body
		case <-requestContext.Done():
			t.Fatal("standalone trace was not exported")
		}
	}
	for _, signal := range []string{"/v1/logs", "/v1/traces", "/v1/metrics"} {
		attributes, err := testResourceAttributes(seen[signal])
		if err != nil || len(attributes) == 0 {
			t.Fatalf("%s: decode resource: %v", signal, err)
		}
		for _, resource := range attributes {
			for _, key := range []string{"service.name", "service.namespace", "log_sentinel.workload", "k8s.deployment.name"} {
				if resource["service.name"] == "log-sentinel-collector" {
					break
				}
				want := "my-app-dpl-2"
				if key == "service.namespace" {
					want = "shop"
				}
				if resource[key] != want {
					t.Fatalf("%s: %s=%q, want %q", signal, key, resource[key], want)
				}
			}
		}
	}
	points, err := testMetricPointAttributes(seen["/v1/metrics"])
	if err != nil || len(points) == 0 {
		t.Fatalf("metrics points: %v", err)
	}
	for _, point := range points {
		if point["workload_type"] == "" {
			continue
		}
		if point["workload_type"] != "deployment" {
			t.Fatalf("metric workload_type=%q", point["workload_type"])
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("standalone collector returned %v", err)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("standalone collector did not stop while export destination hung")
	}
}
