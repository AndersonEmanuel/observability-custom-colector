package logship

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime/metrics"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/logprocess"
)

// TestProfilePipeline ships lines through the production path (stream reading, processing,
// masking, OTLP encoding, gzip, export) and reports the CPU time per line. It runs only with
// PROFILE_LOG_LINES set; profile it with go test -cpuprofile.
func TestProfilePipeline(t *testing.T) {
	count, _ := strconv.Atoi(os.Getenv("PROFILE_LOG_LINES"))
	if count == 0 {
		t.Skip("set PROFILE_LOG_LINES to profile the log pipeline")
	}
	var received atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		received.Add(1)
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	for name, value := range map[string]string{
		"COLLECTOR_CLUSTER_NAME": "bench", "COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_LOGS_NAMESPACES": "shop", "COLLECTOR_LOGS_ENABLED": "true", "COLLECTOR_LOGS_EXPORT_URL": server.URL + "/otlp/v1/logs",
		"COLLECTOR_METRICS_ENABLED": "false", "COLLECTOR_TRACES_ENABLED": "false",
	} {
		t.Setenv(name, value)
	}
	settings, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	exporter, err := export.New(*settings.Export, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	lines := make([]string, 0, count)
	for index := range count {
		lines = append(lines, line(time.Duration(index)*time.Microsecond,
			"benchmark-generator pod=benchmark-generator-7d9f8-abcde sequence="+strconv.Itoa(index)))
	}
	source := newKubelet()
	source.write("app", lines...)
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{testPod("pay", 0, "app")})
	shipper, err := New("bench", *settings.Logs, pods, source, delivery.Noop{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	shipper.SetExporter(exporter)
	processor := logprocess.New(settings.Logs.Processing)
	defer processor.Close()
	shipper.SetProcessor(processor)
	begin, startCPU := time.Now(), processCPU()
	stop := runShipper(t, shipper)
	deadline := time.Now().Add(2 * time.Minute)
	for processor.Counts().Kept < uint64(count) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	stop()
	elapsed, used := time.Since(begin), processCPU()-startCPU
	t.Logf("%d lines kept, %d requests, %v wall, %v CPU, %.1f µs CPU per line", processor.Counts().Kept,
		received.Load(), elapsed, used, float64(used.Microseconds())/float64(count))
}

// processCPU is the CPU time of the Go code of this process, from the runtime's own estimate.
func processCPU() time.Duration {
	sample := []metrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}, {Name: "/cpu/classes/idle:cpu-seconds"}}
	metrics.Read(sample)
	return time.Duration((sample[0].Value.Float64() - sample[1].Value.Float64()) * float64(time.Second))
}
