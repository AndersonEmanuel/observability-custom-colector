package logship

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/collector"
	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/logprocess"
)

// Start with synced, empty lists so the initial publication cannot wake the manager
// for this pod. A second line closes the first record under default multiline rules.
func TestWatchToFirstExport(t *testing.T) {
	ready := make(chan struct{})
	started := make(chan time.Time, 1)
	opened := make(chan time.Time, 1)
	api := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.URL.Path == "/version":
			_, _ = io.WriteString(writer, `{"major":"1","minor":"30"}`)
			return
		case strings.HasSuffix(request.URL.Path, "/pods/generator/log"):
			select {
			case opened <- time.Now():
			default:
			}
			if request.URL.Query().Get("follow") != "true" || request.URL.Query().Has("sinceTime") {
				t.Error("expected a fresh follow request")
			}
			_, _ = io.WriteString(writer, line(0, "first-record")+line(time.Millisecond, "second-record"))
		case request.URL.Query().Get("watch") != "true":
			_, _ = io.WriteString(writer, `{"metadata":{"resourceVersion":"1"},"items":[]}`)
			return
		case strings.HasSuffix(request.URL.Path, "/pods"):
			select {
			case <-ready:
			case <-request.Context().Done():
				return
			}
			select {
			case started <- time.Now():
			default:
			}
			_, _ = io.WriteString(writer, `{"type":"ADDED","object":{`+
				`"metadata":{"namespace":"shop","name":"generator","uid":"pod-1","resourceVersion":"2"},`+
				`"status":{"phase":"Running","containerStatuses":[{"name":"app","state":{"running":{}}}]}}}`+"\n")
		}
		writer.(http.Flusher).Flush()
		<-request.Context().Done()
	}))
	defer api.Close()
	directory := t.TempDir()
	token, certificate := filepath.Join(directory, "token"), filepath.Join(directory, "ca.crt")
	if err := os.WriteFile(token, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: api.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}

	received := make(chan time.Time, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		arrival := time.Now()
		reader, err := gzip.NewReader(request.Body)
		if err != nil {
			t.Error(err)
			return
		}
		defer reader.Close()
		body, err := io.ReadAll(io.LimitReader(reader, 1<<20))
		if err != nil {
			t.Error(err)
			return
		}
		if bytes.Contains(body, []byte("first-record")) && bytes.Contains(body, []byte("pod-1")) {
			select {
			case received <- arrival:
			default:
			}
		}
	}))
	defer endpoint.Close()
	t.Setenv("COLLECTOR_CLUSTER_NAME", "bench")
	t.Setenv("COLLECTOR_KUBERNETES_NAMESPACES", "shop")
	t.Setenv("COLLECTOR_LOGS_ENABLED", "true")
	t.Setenv("COLLECTOR_LOGS_EXPORT_URL", endpoint.URL+"/otlp/v1/logs")
	// Leave room in the latency budget for both discovery coalescing and queue admission.
	t.Setenv("COLLECTOR_LOGS_EXPORT_BATCH_WAIT", "500ms")
	t.Setenv("COLLECTOR_METRICS_ENABLED", "false")
	settings, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	logger := slog.New(slog.DiscardHandler)
	client, err := kube.NewClient(api.URL, token, certificate, settings.Namespaces, settings.MaxCacheItems)
	if err != nil {
		t.Fatal(err)
	}
	client.AllowLogs(settings.Logs.Namespaces)
	exporter, err := export.New(*settings.Export, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	pods := &inventory.Inventory{}
	shipper, err := New(settings.Cluster, *settings.Logs, pods, client, delivery.Noop{}, logger)
	if err != nil {
		t.Fatal(err)
	}
	processor := logprocess.New(settings.Logs.Processing)
	defer processor.Close()
	shipper.SetProcessor(processor)
	shipper.SetExporter(exporter)
	stop := runShipper(t, shipper)
	defer stop()
	discovery := kube.NewDiscovery(client, settings.Discovery, nil, false, settings.SamplingInterval, nil)
	loop := collector.NewLoop(settings.Cluster, discovery, delivery.Noop{}, nil, nil, settings.MaxCacheItems, pods, logger, nil)
	runContext, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	synced := sync.OnceFunc(func() { close(ready) })
	go func() {
		defer close(done)
		discovery.Run(runContext, func(snapshot kube.Snapshot) {
			loop.Publish(snapshot)
			if _, ok := snapshot.FreshUntil["shop"]; ok {
				synced()
			}
		})
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("discovery did not stop")
		}
	}()
	select {
	case arrival := <-received:
		event, stream := <-started, <-opened
		t.Logf("watch to log GET %v, GET to export %v, total %v", stream.Sub(event), arrival.Sub(stream), arrival.Sub(event))
		if elapsed := arrival.Sub(event); elapsed > 1300*time.Millisecond {
			t.Errorf("the first export took %v after the watch event, want at most 1.3 s", elapsed)
		}
	case <-time.After(12 * time.Second):
		t.Fatal("no export containing the first record and pod UID")
	}
}
