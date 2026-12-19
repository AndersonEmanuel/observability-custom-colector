package export

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"log/slog"
)

func TestExporterDiskQueueDeliversAfterRestart(t *testing.T) {
	var available atomic.Bool
	delivered := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if !available.Load() {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		delivered <- struct{}{}
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	settings := config.Export{Destinations: [3][]config.Destination{{{
		URL: server.URL, QueueDirectory: t.TempDir(), Timeout: 100 * time.Millisecond,
		RetryEnabled: true, RetryInitialInterval: time.Millisecond, RetryMaxInterval: time.Millisecond,
		RetryMaxElapsedTime: time.Hour, Compression: "none", QueueMaxSize: 256 << 10, Senders: 1,
	}}}}
	first, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	first.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{}}})
	first.cancel()
	first.Close()
	if len(first.endpoints[0][0].queue.disk.records) == 0 {
		t.Fatal("queued record was acknowledged during shutdown")
	}
	available.Store(true)
	second, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	select {
	case <-delivered:
	case <-time.After(3 * time.Second):
		t.Fatal("replayed export was not delivered")
	}
}

func TestExporterDiskQueueCancellationKeepsRecordAndDropMetric(t *testing.T) {
	requestStarted := make(chan struct{})
	releaseRequest := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		close(requestStarted)
		select {
		case <-request.Context().Done():
		case <-releaseRequest:
		}
	}))
	defer server.Close()
	settings := config.Export{Destinations: [3][]config.Destination{{{
		URL: server.URL, QueueDirectory: t.TempDir(), Timeout: time.Second,
		RetryEnabled: false, Compression: "none", QueueMaxSize: 256 << 10, Senders: 1,
	}}}}
	exporter, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	registry := selfmetrics.New("test")
	exporter.SetSelfMetrics(registry)
	exporter.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{}}})
	select {
	case <-requestStarted:
	case <-time.After(time.Second):
		exporter.Close()
		t.Fatal("disk request did not start")
	}
	exporter.cancel()
	close(releaseRequest)
	exporter.Close()

	if got := len(exporter.endpoints[0][0].queue.disk.records); got != 1 {
		t.Fatalf("disk records=%d, want 1 unacknowledged record", got)
	}
	for _, sample := range registry.Samples() {
		if sample.Name == "items_dropped_total" && hasLabels(sample.Labels, map[string]string{
			"signal": "logs", "destination": "export", "endpoint": "0", "reason": "request_failed",
		}) && sample.Value != 0 {
			t.Fatalf("canceled disk request was counted as failed: %+v", sample)
		}
	}
}

func TestDiskQueueReplaysRecordsAfterRestart(t *testing.T) {
	root := t.TempDir()
	lock, err := acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	queue, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		lock.release()
		t.Fatal(err)
	}
	if _, err = queue.append([]byte("queued before restart"), 1); err != nil {
		lock.release()
		t.Fatal(err)
	}
	if err = queue.syncSegments(); err != nil {
		lock.release()
		t.Fatal(err)
	}
	lock.release()
	lock, err = acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	restarted, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		t.Fatal(err)
	}
	body, readError := restarted.readRecord(restarted.records[0])
	if len(restarted.records) != 1 || readError != nil || string(body) != "queued before restart" {
		t.Fatalf("replayed records=%+v", restarted.records)
	}
}

func TestSecurityDiskQueueRejectsCorruptAndTruncatedRecords(t *testing.T) {
	root := t.TempDir()
	lock, err := acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	directory := filepath.Join(root, "logs-0")
	if err = os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(directory, "segment-000000")
	valid := encodeQueueRecord([]byte("valid"), 1)
	if err = os.WriteFile(segment, append(valid, 0, 0, 0, 4, 1), 0o600); err != nil {
		t.Fatal(err)
	}
	queue, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		t.Fatal(err)
	}
	body, readError := queue.readRecord(queue.records[0])
	if len(queue.records) != 1 || readError != nil || queue.corrupt != 1 || string(body) != "valid" {
		t.Fatalf("records=%+v corrupt=%d", queue.records, queue.corrupt)
	}
}

func TestSecurityDiskQueueRejectsOversizedRecord(t *testing.T) {
	root := t.TempDir()
	lock, err := acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	queue, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = queue.append([]byte(strings.Repeat("x", 256<<10)), 1); err == nil {
		t.Fatal("oversized record was accepted")
	}
}

func TestSecurityDiskQueueDropsCorruptRecordAtDeliveryRead(t *testing.T) {
	root := t.TempDir()
	lock, err := acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	queue, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := queue.append([]byte("body"), 1)
	if err != nil {
		t.Fatal(err)
	}
	segment := queue.records[0].segment
	if err = os.WriteFile(segment, []byte{0, 0, 0, 8, 0, 0, 0, 1, 'b', 'a', 'd', '!', 0, 0, 0, 0}, 0o600); err != nil {
		t.Fatal(err)
	}
	record, reserved := queue.reserve(queued.id)
	if !reserved {
		t.Fatal("record was not reserved")
	}
	if _, err = queue.readRecord(record); err == nil {
		t.Fatal("corrupt record was delivered")
	}
	queue.dropCorrupt(queued.id)
	if queue.corrupt != 1 || len(queue.records) != 0 {
		t.Fatalf("corrupt=%d records=%d", queue.corrupt, len(queue.records))
	}
}

func TestSecurityDiskQueueRefusesSymlinkedDirectory(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skip("symbolic links are unavailable")
	}
	if _, err := acquireQueueLock(link); err == nil || !strings.Contains(err.Error(), "real directory") {
		t.Fatalf("symlink result=%v", err)
	}
}

func TestSecurityDiskQueueRefusesSecondProcess(t *testing.T) {
	root := t.TempDir()
	first, err := acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	defer first.release()
	if _, err = acquireQueueLock(root); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("second lock result=%v", err)
	}
}

func TestSecurityDiskQueueTruncatesDamagedTailBeforeNewRecords(t *testing.T) {
	root := t.TempDir()
	lock, err := acquireQueueLock(root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	directory := filepath.Join(root, "logs-0")
	if err = os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(directory, "segment-000000")
	if err = os.WriteFile(segment, append(encodeQueueRecord([]byte("before"), 1), 0, 0, 0, 9, 1), 0o600); err != nil {
		t.Fatal(err)
	}
	queue, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = queue.append([]byte("after"), 1); err != nil {
		t.Fatal(err)
	}
	restarted, err := openDiskQueue(root, "logs", 0, 256<<10)
	if err != nil {
		t.Fatal(err)
	}
	var bodies []string
	for _, record := range restarted.records {
		body, readError := restarted.readRecord(record)
		if readError != nil {
			t.Fatal(readError)
		}
		bodies = append(bodies, string(body))
	}
	if strings.Join(bodies, ",") != "before,after" || restarted.corrupt != 0 {
		t.Fatalf("bodies=%v corrupt=%d", bodies, restarted.corrupt)
	}
}
