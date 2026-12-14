package main

import (
	"context"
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
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	kubernetes := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.Contains(r.URL.Path, "/namespaces/shop/") {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if strings.HasSuffix(r.URL.Path, "/pods/pay-1/log") {
			_, _ = w.Write([]byte(time.Now().UTC().Format(time.RFC3339Nano) + " ERROR payment refused\n"))
			return
		}
		if strings.Contains(r.URL.Path, "metrics.k8s.io") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"pay-1","namespace":"shop","uid":"u"},"status":{"phase":"Running",
			"podIPs":[{"ip":"127.0.0.1"}],"containerStatuses":[{"name":"app"}]}}]}`))
	}))
	defer kubernetes.Close()
	bodies := make(chan string, 1)
	otlpPaths := make(chan string, 100)
	port := freePort(t)
	central := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		if strings.HasPrefix(r.URL.Path, "/v1/") {
			otlpPaths <- r.URL.Path
			return
		}
		body, _ := io.ReadAll(r.Body)
		select {
		case bodies <- string(body):
		default:
		}
	}))
	defer central.Close()

	dir := t.TempDir()
	token, ca := filepath.Join(dir, "token"), filepath.Join(dir, "ca.crt")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: kubernetes.Certificate().Raw})
	for path, content := range map[string][]byte{token: []byte("t"), ca: certificate} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"COLLECTOR_CLUSTER_NAME": "prod-a", "COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_KUBERNETES_URL": kubernetes.URL, "COLLECTOR_KUBERNETES_TOKEN_FILE": token, "COLLECTOR_KUBERNETES_CA_FILE": ca,
		"COLLECTOR_CENTRAL_URL": central.URL, "COLLECTOR_CENTRAL_TOKEN_FILE": token,
		"COLLECTOR_CENTRAL_OTLP_URL": central.URL, "COLLECTOR_LOGS_ENABLED": "true", "COLLECTOR_LOGS_NAMESPACES": "shop",
		"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_TRACES_NAMESPACES": "shop", "COLLECTOR_TRACES_PORT": port,
		"COLLECTOR_METRICS_INTERVAL": "15s",
	} {
		t.Setenv(name, value)
	}
	done := make(chan error, 1)
	go func() { done <- run(ctx, slog.New(slog.DiscardHandler)) }()
	select {
	case body := <-bodies:
		if !strings.Contains(body, `"pod":"pay-1"`) || !strings.Contains(body, `"samples":[]`) {
			t.Errorf("got %s", body)
		}
	case <-ctx.Done():
		t.Fatal("no batch was sent")
	}
	const span = `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"0af7651916cd43dd8448eb211c80319c",
		"spanId":"b7ad6b7169203331","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]}]}`
	answer, err := http.Post("http://127.0.0.1:"+port+"/v1/traces", "application/json", strings.NewReader(span))
	if err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	if path := <-otlpPaths; answer.StatusCode != http.StatusOK || path != "/v1/traces" {
		t.Errorf("trace: got %d, %s", answer.StatusCode, path)
	}
	cancel() // as SIGTERM does
	if err := <-done; err != nil {
		t.Errorf("a stopped collector returned %v", err)
	}
}

func TestRunStandaloneEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	kubernetes := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || !strings.Contains(r.URL.Path, "/namespaces/shop/") {
			t.Errorf("unexpected Kubernetes request %s %s", r.Method, r.URL.Path)
		}
		if strings.HasSuffix(r.URL.Path, "/pods/pay-1/log") {
			_, _ = w.Write([]byte(time.Now().UTC().Format(time.RFC3339Nano) + " ERROR password=hunter2\n"))
			return
		}
		if strings.Contains(r.URL.Path, "metrics.k8s.io") {
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"pay-1","namespace":"shop"},
				"containers":[{"name":"app","usage":{"memory":"32Mi","cpu":"5m"}}]}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"pay-1","namespace":"shop","uid":"u"},
			"spec":{"containers":[{"name":"app"}]},
			"status":{"phase":"Running","podIPs":[{"ip":"127.0.0.1"}],
			"containerStatuses":[{"name":"app"}]}}]}`))
	}))
	defer kubernetes.Close()
	hang := make(chan struct{})
	exports := make(chan string, 20)
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		exports <- r.URL.Path
		<-hang
	}))
	defer destination.Close()
	defer close(hang)
	port := freePort(t)
	dir := t.TempDir()
	token, ca := filepath.Join(dir, "token"), filepath.Join(dir, "ca.crt")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: kubernetes.Certificate().Raw})
	for path, content := range map[string][]byte{token: []byte("t"), ca: certificate} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, value := range map[string]string{
		"COLLECTOR_CLUSTER_NAME": "prod-a", "COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_KUBERNETES_URL": kubernetes.URL, "COLLECTOR_KUBERNETES_TOKEN_FILE": token,
		"COLLECTOR_KUBERNETES_CA_FILE": ca, "COLLECTOR_LOGS_ENABLED": "true",
		"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_TRACES_PORT": port,
		"COLLECTOR_EXPORT_LOGS_URL":    destination.URL + "/v1/logs",
		"COLLECTOR_EXPORT_TRACES_URL":  destination.URL + "/v1/traces",
		"COLLECTOR_EXPORT_METRICS_URL": destination.URL + "/v1/metrics",
		"COLLECTOR_METRICS_INTERVAL":   "15s",
	} {
		t.Setenv(name, value)
	}
	done := make(chan error, 1)
	go func() { done <- run(ctx, slog.New(slog.NewTextHandler(os.Stderr, nil))) }()
	seen := map[string]bool{}
	for len(seen) < 2 {
		select {
		case path := <-exports:
			seen[path] = true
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
	for !seen["/v1/traces"] {
		select {
		case path := <-exports:
			seen[path] = true
		case <-ctx.Done():
			t.Fatal("standalone trace was not exported")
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
