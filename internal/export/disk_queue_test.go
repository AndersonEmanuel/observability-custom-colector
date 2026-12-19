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
		RetryEnabled: true, RetryInitialInterval: time.Second, RetryMaxInterval: time.Second,
		RetryMaxElapsedTime: time.Hour, Compression: "none", QueueMaxSize: 256 << 10, Senders: 1,
	}}}}
	first, err := New(settings, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	first.OfferLogs(otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{}}})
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
	if len(restarted.records) != 1 || string(restarted.records[0].body) != "queued before restart" {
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
	if len(queue.records) != 1 || queue.corrupt != 1 || string(queue.records[0].body) != "valid" {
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
