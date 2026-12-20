package export

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

func TestCancellationReleasesTheReservationsOfEveryDestination(t *testing.T) {
	first := diskDestination("http://localhost", t.TempDir())
	second := logDestination("http://localhost")
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{first, second}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	// Without its directory, the first destination cannot write its record and retries.
	if err = os.RemoveAll(exporter.destinations[signalLogs][0].shards[0].disk.directory); err != nil {
		t.Fatal(err)
	}
	requestContext, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- exporter.SubmitLogs(requestContext, logsWith("blocked")) }()
	eventually(t, func() bool { return exporter.destinations[signalLogs][1].queueState().bytes > 0 })
	cancel()
	if err = <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("submission ended with %v", err)
	}
	for index, target := range exporter.destinations[signalLogs] {
		target.shards[0].mu.Lock()
		bytes, items := target.shards[0].bytes, target.shards[0].items
		target.shards[0].mu.Unlock()
		if bytes != 0 || items != 0 {
			t.Errorf("destination %d kept %d bytes and %d items reserved", index, bytes, items)
		}
	}
}

// unlinkableRecord makes the record file of a fragment a directory that is not empty, so that
// removing it fails until the returned obstacle is removed.
func unlinkableRecord(t *testing.T) (*shard, *fragment, string) {
	t.Helper()
	target := &destination{metrics: newEndpointMetrics()}
	current := &shard{owner: target, disk: &diskQueue{directory: t.TempDir()}, capacity: 100, maxItems: 1}
	item := &fragment{physical: 100, sequence: 1}
	if !current.reserve(item) {
		t.Fatal("reservation refused")
	}
	current.inflight = []*fragment{item}
	path := current.disk.path(item.sequence)
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	obstacle := filepath.Join(path, "busy")
	if err := os.WriteFile(obstacle, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return current, item, obstacle
}

func acknowledgeFailures(target *destination) uint64 {
	target.metrics.mu.Lock()
	defer target.metrics.mu.Unlock()
	return target.metrics.acknowledgeFailures
}

func TestFailedAcknowledgementKeepsItsSpaceUntilTheRetrySucceeds(t *testing.T) {
	current, item, obstacle := unlinkableRecord(t)
	exporter := &Exporter{hard: t.Context(), capacity: make(chan struct{})}
	done := make(chan struct{})
	go func() { exporter.dispose(current, []*fragment{item}); close(done) }()
	eventually(t, func() bool { return acknowledgeFailures(current.owner) > 0 })
	if current.reserve(item) {
		t.Fatal("a record still on disk stopped counting toward the queue size")
	}
	if err := os.Remove(obstacle); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the acknowledgement was not retried")
	}
	if _, err := os.Lstat(current.disk.path(item.sequence)); !os.IsNotExist(err) {
		t.Fatal("the record is still on disk")
	}
	if !current.reserve(item) {
		t.Fatal("the space of a removed record was not freed")
	}
}

func TestFailedAcknowledgementStaysChargedAtTheHardStop(t *testing.T) {
	current, item, _ := unlinkableRecord(t)
	hard, cancelHard := context.WithCancel(t.Context())
	exporter := &Exporter{hard: hard, capacity: make(chan struct{})}
	done := make(chan struct{})
	go func() { exporter.removeRecords(current, []*fragment{item}); close(done) }()
	eventually(t, func() bool { return acknowledgeFailures(current.owner) > 0 })
	cancelHard()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the hard stop did not end the acknowledgement retries")
	}
	if current.reserve(item) {
		t.Fatal("a record still on disk stopped counting toward the queue size")
	}
}

func TestLokiBlockedIngestionKeepsTheRecord(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.WriteHeader(statusLokiIngestionBlocked)
	}))
	defer server.Close()
	for _, protocol := range []string{"loki_push", "otlp_http"} {
		requests.Store(0)
		setting := diskDestination(server.URL, t.TempDir())
		setting.Protocol = protocol
		exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = exporter.SubmitLogs(t.Context(), logsWith("blocked")); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return requests.Load() > 1 })
		exporter.Close()
		if found := len(records(t, setting.QueueDirectory)); found != 1 {
			t.Errorf("%s: %d records left after HTTP 260, want 1", protocol, found)
		}
	}
}

func TestCommitTakesTheAdmissionTimeAfterTheWait(t *testing.T) {
	exporter := &Exporter{capacity: make(chan struct{})}
	for _, persistent := range []bool{false, true} {
		target := &destination{metrics: newEndpointMetrics()}
		current := &shard{owner: target, capacity: 1 << 10, maxItems: 1, notify: make(chan struct{}, 1)}
		if persistent {
			current.disk = &diskQueue{directory: t.TempDir(), nextSequence: 1}
		}
		// Encoded an hour ago, then blocked waiting for space.
		item := &fragment{body: []byte("record"), size: 6, count: 1, streams: 1, admitted: time.Now().Add(-time.Hour)}
		item.physical = item.size
		if !current.reserve(item) {
			t.Fatal("reservation refused")
		}
		started := time.Now()
		if err := exporter.commit(t.Context(), current, item, true); err != nil {
			t.Fatal(err)
		}
		if item.admitted.Before(started) {
			t.Errorf("persistent %v: the admission time includes the wait for space", persistent)
		}
		if persistent {
			stored, err := readRecordHeader(current.disk.path(item.sequence))
			if err != nil {
				t.Fatal(err)
			}
			if stored.admitted.Before(started) {
				t.Error("the record on disk carries the time before the wait")
			}
		}
	}
}

func TestZeroDrainTimeoutIsKept(t *testing.T) {
	setting := logDestination("http://localhost")
	setting.QueueDrainTimeout = 0
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	if exporter.drainTimeout != 0 {
		t.Fatal("an explicit zero QUEUE_DRAIN_TIMEOUT was replaced")
	}
}

func TestUnfinishedManifestIsRemovedAtStart(t *testing.T) {
	root := t.TempDir()
	directory := filepath.Join(root, "logs-test")
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, ".pending-manifest"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := openDestinationQueues(root, "logs-test", []byte("complete"), 1, "QUEUE"); err != nil {
		t.Fatal(err)
	}
	stored, err := os.ReadFile(filepath.Join(directory, "manifest"))
	if err != nil || string(stored) != "complete" {
		t.Fatal("the manifest was not written")
	}
}

func TestLokiEnvelopeFitsTheBatchSize(t *testing.T) {
	setting := logDestination("http://localhost")
	setting.Protocol = "loki_push"
	setting.BatchSize = 256
	target, err := newDestination(setting, false, signalLogs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if target.fragmentLimit > setting.BatchSize-lokiEnvelopeSize {
		t.Fatal("the fragment limit leaves no room for the envelope")
	}
	current := target.shards[0]
	for _, size := range []int{120, 122} {
		current.pending = append(current.pending, &fragment{size: size, body: make([]byte, size), streams: 1})
	}
	if count, _ := current.candidates(); count != 1 {
		t.Fatal("two streams over BATCH_SIZE were batched")
	}
	current.pending[1].size--
	current.pending[1].body = current.pending[1].body[:121]
	if count, _ := current.candidates(); count != 2 || len(target.requestBody(current.pending)) != setting.BatchSize {
		t.Fatal("two streams that fit BATCH_SIZE exactly were not batched")
	}
}
