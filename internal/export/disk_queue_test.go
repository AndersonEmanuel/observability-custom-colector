package export

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

func diskDestination(url, directory string) config.Destination {
	return config.Destination{
		URL: url, QueueDirectory: directory, Timeout: time.Second, RetryEnabled: true,
		RetryInitialInterval: time.Millisecond, RetryMaxInterval: 2 * time.Millisecond, RetryMaxElapsedTime: time.Hour,
		Compression: "none", QueueMaxSize: 256 << 10, Senders: 1,
		DeliveryOptions: config.DeliveryOptions{QueueBlockOnOverflow: true, WALMaxSegmentAge: time.Hour, QueueDrainTimeout: 50 * time.Millisecond},
	}
}

func logsWith(text string) otlp.LogsRequest {
	return otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
		Resource:  otlp.Resource{Attributes: []otlp.Attribute{otlp.String("k8s.pod.name", "api")}},
		ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{TimeUnixNano: 1, Body: otlp.Value{StringValue: text}}}}},
	}}}
}

// A timed-out Close can return before cleanup releases the queue for a restart.
func closeAndWait(t *testing.T, exporter *Exporter) {
	t.Helper()
	exporter.Close()
	select {
	case <-exporter.done:
	case <-time.After(3 * time.Second):
		t.Fatal("export cleanup did not finish")
	}
}

// records lists the queued record files under a queue directory.
func records(t *testing.T, root string) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && recordName.MatchString(entry.Name()) {
			found = append(found, path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func TestExporterDiskQueueDeliversAfterRestart(t *testing.T) {
	var available atomic.Bool
	delivered := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if !available.Load() {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		body, _ := io.ReadAll(request.Body)
		delivered <- body
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	directory := t.TempDir()
	settings := config.Export{Destinations: [3][]config.Destination{{diskDestination(server.URL, directory)}}}
	first, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err = first.SubmitLogs(t.Context(), logsWith("kept through the restart")); err != nil {
		t.Fatal(err)
	}
	if len(records(t, directory)) != 1 {
		t.Fatal("Submit returned before the record was on disk")
	}
	closeAndWait(t, first)
	if len(records(t, directory)) != 1 {
		t.Fatal("the record was acknowledged during shutdown")
	}
	available.Store(true)
	second, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	select {
	case body := <-delivered:
		if !strings.Contains(string(body), "kept through the restart") {
			t.Fatal("replayed another body")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("replayed export was not delivered")
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(records(t, directory)) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(records(t, directory)) != 0 {
		t.Fatal("delivered record was not removed")
	}
}

func TestExporterDiskQueueCancellationDuringTransportBackoffKeepsRecord(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		hijacker, _ := writer.(http.Hijacker)
		connection, _, err := hijacker.Hijack()
		if err == nil {
			_ = connection.Close() // no answer: a transport error
		}
	}))
	defer server.Close()
	directory := t.TempDir()
	setting := diskDestination(server.URL, directory)
	setting.RetryInitialInterval, setting.RetryMaxInterval = time.Hour, time.Hour
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err = exporter.SubmitLogs(t.Context(), logsWith("x")); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for requests.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	closeAndWait(t, exporter) // the worker sleeps in its backoff: the hard stop interrupts it
	if len(records(t, directory)) != 1 {
		t.Fatal("a record interrupted during the backoff was acknowledged")
	}
	if dropped := exporter.destinations[0][0].metrics.droppedEntries; slices.ContainsFunc(dropped, func(value uint64) bool { return value != 0 }) {
		t.Fatalf("an interrupted disk record was counted as dropped: %v", dropped)
	}
}

func TestSecurityDiskQueueRefusesAnotherTenantURLProtocolOrSenders(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	directory := t.TempDir()
	original := diskDestination(server.URL, directory)
	original.Name, original.Tenant = "loki", "team-a"
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{original}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err = exporter.SubmitLogs(t.Context(), logsWith("backlog")); err != nil {
		t.Fatal(err)
	}
	closeAndWait(t, exporter)
	for name, change := range map[string]func(*config.Destination){
		"tenant":   func(value *config.Destination) { value.Tenant = "team-b" },
		"protocol": func(value *config.Destination) { value.Protocol = "loki_push" },
		"senders":  func(value *config.Destination) { value.Senders = 2 },
	} {
		changed := original
		change(&changed)
		if _, err := New(config.Export{Destinations: [3][]config.Destination{{changed}}}, slog.Default()); err == nil ||
			!strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_0_QUEUE_DIRECTORY") || strings.Contains(err.Error(), "team-") {
			t.Errorf("%s change replayed the backlog: %v", name, err)
		}
	}
	moved := original
	moved.URL = server.URL + "/moved"
	renamed, err := New(config.Export{Destinations: [3][]config.Destination{{moved}}}, slog.Default())
	if err != nil {
		t.Fatalf("with NAME the URL may change: %v", err)
	}
	closeAndWait(t, renamed)
	unnamed := diskDestination(server.URL, t.TempDir())
	first, err := New(config.Export{Destinations: [3][]config.Destination{{unnamed}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	_ = first.SubmitLogs(t.Context(), logsWith("backlog"))
	closeAndWait(t, first)
	unnamed.URL = server.URL + "/other"
	second, err := New(config.Export{Destinations: [3][]config.Destination{{unnamed}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	closeAndWait(t, second)
	if len(records(t, unnamed.QueueDirectory)) != 1 {
		t.Fatal("without NAME a new URL must use another queue and leave the old backlog alone")
	}
}

func TestSecurityDiskQueueRefusesPreviousFormat(t *testing.T) {
	directory := t.TempDir()
	if err := os.MkdirAll(filepath.Join(directory, "logs-0"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "logs-0", "segment-000001"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := New(config.Export{Destinations: [3][]config.Destination{{diskDestination("http://127.0.0.1:1", directory)}}}, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "earlier collector version") {
		t.Fatalf("error=%v", err)
	}
}

func TestSecurityDiskQueueDropsCorruptRecords(t *testing.T) {
	received := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		received <- body
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	directory := t.TempDir()
	setting := diskDestination(server.URL, directory)
	identity := queueIdentity(signalLogs, "", setting.URL, "")
	manifest := queueManifest(signalLogs, "otlp_http", "", setting.URL, "", 1)
	queues, _, _, err := openDestinationQueues(directory, identity, manifest, 1, "COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY")
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{"damaged header", "damaged payload", "good"} {
		body := logRequestBody(t, logsWith(text))
		if err = queues[0].append(&fragment{body: body, size: len(body), count: 1, streams: 1, admitted: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	files := records(t, directory)
	slices.Sort(files)
	header, _ := os.ReadFile(files[0])
	copy(header, "XXXX")
	payload, _ := os.ReadFile(files[1])
	payload[len(payload)-6] ^= 0xff
	if os.WriteFile(files[0], header, 0o600) != nil || os.WriteFile(files[1], payload, 0o600) != nil {
		t.Fatal("cannot damage the records")
	}
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	select {
	case body := <-received:
		if strings.Contains(string(body), "damaged") || !strings.Contains(string(body), "good") {
			t.Fatal("a damaged record was sent")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the good record was not sent")
	}
	target := exporter.destinations[0][0]
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		target.metrics.mu.Lock()
		corrupt := target.metrics.corruptRecords
		target.metrics.mu.Unlock()
		if corrupt == 2 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("damaged records were not counted")
}

func TestDiskQueueExpiresOldRecords(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	directory := t.TempDir()
	setting := diskDestination(server.URL, directory)
	setting.WALMaxSegmentAge = time.Minute
	queues, _, _, err := openDestinationQueues(directory, queueIdentity(signalLogs, "", setting.URL, ""),
		queueManifest(signalLogs, "otlp_http", "", setting.URL, "", 1), 1, "COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY")
	if err != nil {
		t.Fatal(err)
	}
	body := logRequestBody(t, logsWith("stale"))
	if err = queues[0].append(&fragment{body: body, size: len(body), count: 1, streams: 1, admitted: time.Now().Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(records(t, directory)) != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	closeAndWait(t, exporter)
	target := exporter.destinations[0][0]
	if requests.Load() != 0 || target.metrics.droppedEntries[slices.Index(dropReasons, reasonExpired)] != 1 {
		t.Fatalf("requests=%d dropped=%v", requests.Load(), target.metrics.droppedEntries)
	}
}

func TestDiskQueuePhysicalSizeStaysWithinTheLimit(t *testing.T) {
	block := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		select {
		case <-block:
		case <-request.Context().Done():
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	defer close(block)
	directory := t.TempDir()
	setting := diskDestination(server.URL, directory)
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for range 200 {
		exporter.OfferLogs(logsWith(strings.Repeat("y", 4<<10)))
	}
	total := int64(0)
	for _, path := range records(t, directory) {
		info, statError := os.Stat(path)
		if statError != nil {
			t.Fatal(statError)
		}
		total += info.Size()
	}
	closeAndWait(t, exporter)
	if total == 0 || total > int64(setting.QueueMaxSize) {
		t.Fatalf("queue files use %d bytes for a %d byte queue", total, setting.QueueMaxSize)
	}
}

func TestSecurityDiskQueueRefusesSymlinkedDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symbolic links need privileges on Windows")
	}
	root, target := t.TempDir(), t.TempDir()
	identity := queueIdentity(signalLogs, "", "http://127.0.0.1:1", "")
	if err := os.Symlink(target, filepath.Join(root, identity)); err != nil {
		t.Fatal(err)
	}
	_, err := New(config.Export{Destinations: [3][]config.Destination{{diskDestination("http://127.0.0.1:1", root)}}}, slog.Default())
	if err == nil || !strings.Contains(err.Error(), "QUEUE_DIRECTORY") {
		t.Fatalf("error=%v", err)
	}
}

func TestSecurityDiskQueueRefusesSecondProcess(t *testing.T) {
	directory := t.TempDir()
	settings := config.Export{Destinations: [3][]config.Destination{{diskDestination("http://127.0.0.1:1", directory)}}}
	first, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err = New(settings, slog.Default()); err == nil {
		t.Fatal("a second exporter opened the same queue")
	}
}

func TestSecurityDiskQueueRefusesUnexpectedFiles(t *testing.T) {
	directory := t.TempDir()
	setting := diskDestination("http://127.0.0.1:1", directory)
	shardDirectory := filepath.Join(directory, queueIdentity(signalLogs, "", setting.URL, ""), "shard-0")
	if err := os.MkdirAll(shardDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(shardDirectory, "record-bad"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default()); err == nil {
		t.Fatal("an unexpected file was accepted")
	}
}
