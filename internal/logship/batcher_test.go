package logship

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

func testBatcher(transport delivery.Transport, maxBytes int) *batcher {
	return &batcher{
		pipeline: &pipeline{
			queue: make(chan batchItem, 16), budget: newBudget(1 << 20), log: slog.New(slog.DiscardHandler),
			metrics: selfmetrics.New("test"),
			timing: timing{batchWait: 5 * time.Millisecond, deliveryBackoffMinimum: time.Millisecond,
				deliveryBackoffMaximum: 2 * time.Millisecond},
		},
		transport: transport, store: newPositionStore(), maxBytes: maxBytes, pending: newBatch(),
	}
}

func testTarget(name string) *target {
	resource := otlp.Resource{Attributes: []otlp.Attribute{otlp.String("k8s.container.name", name)}}
	return &target{id: name, resource: resource, encodedSize: resourceSize(resource)}
}

func item(container string, second int, bodies ...string) batchItem {
	result := batchItem{target: testTarget(container), at: position{last: start.Add(time.Duration(second) * time.Second), count: 1}}
	for _, body := range bodies {
		result.records = append(result.records, otlp.LogRecord{Body: otlp.Value{StringValue: body}})
	}
	return result
}

func TestBatchesGroupRecordsByContainerAndStayBelowTheSizeLimit(t *testing.T) {
	transport := &recordingTransport{}
	sender := testBatcher(transport, 2048)
	for index := range 30 {
		container := "a"
		if index%2 == 1 {
			container = "b"
		}
		sender.add(t.Context(), item(container, index, strings.Repeat("x", 100)+strconv.Itoa(index)))
	}
	sender.flush(t.Context())
	if got := len(transport.sent()); got != 30 || transport.batches < 2 {
		t.Fatalf("sent %d in %d batches", got, transport.batches)
	}
	at, _ := sender.store.get("b")
	if !at.last.Equal(start.Add(29 * time.Second)) {
		t.Errorf("position %v", at.last)
	}
}

func TestSecurityJSONSizeIsAnUpperBound(t *testing.T) {
	for _, text := range []string{"plain", `"quoted" \ back`, "<script>&</script>", "   line", "tab\tand\nnew"} {
		record := otlp.LogRecord{TimeUnixNano: ^otlp.Nanos(0), SeverityNumber: 24, SeverityText: "ERROR", Body: otlp.Value{StringValue: text},
			Attributes: []otlp.Attribute{otlp.String("note", text)}, TraceID: strings.Repeat("a", 32), SpanID: strings.Repeat("b", 16)}
		request := otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{record}}}}}}
		empty := otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{ScopeLogs: []otlp.ScopeLogs{{}}}}}
		full, _ := json.Marshal(request)
		bare, _ := json.Marshal(empty)
		if actual := len(full) - len(bare); recordSize(record) < actual {
			t.Errorf("%q: estimated %d, actual %d", text, recordSize(record), actual)
		}
	}
}

func TestARefusedBatchIsSplitUntilOnlyTheBadRecordIsDropped(t *testing.T) {
	transport := &recordingTransport{refuse: "poison"}
	sender := testBatcher(transport, 1<<20)
	sender.add(t.Context(), item("a", 1, "one", "two", "poison", "three", "four"))
	sender.add(t.Context(), item("b", 2, "five"))
	sender.flush(t.Context())
	if got := transport.bodies(); !slices.Equal(got, []string{"one", "two", "three", "four", "five"}) {
		t.Errorf("got %q", got)
	}
	if _, known := sender.store.get("a"); !known {
		t.Error("a refused record must not block the container")
	}
}

func TestAPostponedBatchIsSentAgainAndOnlyThenCommitted(t *testing.T) {
	transport := &recordingTransport{results: []delivery.Result{delivery.Retry, delivery.Retry}}
	sender := testBatcher(transport, 1<<20)
	sender.add(t.Context(), item("a", 1, "one"))
	sender.flush(t.Context())
	if got := transport.bodies(); !slices.Equal(got, []string{"one"}) {
		t.Errorf("got %q", got)
	}
	// Central delivery never answers before the drain ends: nothing is committed.
	transport.results = []delivery.Result{delivery.Retry, delivery.Retry, delivery.Retry, delivery.Retry}
	drain, cancel := context.WithTimeout(t.Context(), 3*time.Millisecond)
	defer cancel()
	sender.add(drain, item("b", 2, "two"))
	sender.flush(drain)
	sender.add(drain, batchItem{target: testTarget("b"), at: position{finished: true}})
	sender.flush(drain)
	if _, known := sender.store.get("b"); known {
		t.Error("an undelivered batch was committed")
	}
}

// blockingSubmitter admits a batch only when released, like a full export queue.
type blockingSubmitter struct {
	mu       sync.Mutex
	release  chan struct{}
	failures int
	admitted []otlp.LogsRequest
}

func (submitter *blockingSubmitter) SubmitLogs(submitContext context.Context, value otlp.LogsRequest) error {
	submitter.mu.Lock()
	if submitter.failures > 0 {
		submitter.failures--
		submitter.mu.Unlock()
		return errors.New("refused")
	}
	submitter.mu.Unlock()
	select {
	case <-submitter.release:
	case <-submitContext.Done():
		return submitContext.Err()
	}
	submitter.mu.Lock()
	defer submitter.mu.Unlock()
	submitter.admitted = append(submitter.admitted, value)
	return nil
}

func (submitter *blockingSubmitter) count() int {
	submitter.mu.Lock()
	defer submitter.mu.Unlock()
	return len(submitter.admitted)
}

func TestAFullExportQueueHoldsTheReadersAndLosesNothing(t *testing.T) {
	source := newKubelet()
	var lines []string
	for index := range 200 {
		lines = append(lines, line(time.Duration(index)*time.Millisecond, "line-"+strconv.Itoa(index)))
	}
	source.write("app", lines...)
	submitter := &blockingSubmitter{release: make(chan struct{}), failures: 2}
	settings := offLines()
	settings.BufferMaxBytes = 4 * itemOverhead
	shipper := newTestShipper(t, settings, source, delivery.Noop{}, testPod("pay", 0, "app"))
	shipper.SetSubmitter(submitter)
	stop := runShipper(t, shipper)
	time.Sleep(50 * time.Millisecond)
	if used := shipper.store.size(); used != 0 {
		t.Errorf("positions committed while the destination was full: %d", used)
	}
	close(submitter.release)
	eventually(t, "every line", func() bool {
		total := 0
		submitter.mu.Lock()
		for _, request := range submitter.admitted {
			total += countRecords(request)
		}
		submitter.mu.Unlock()
		return total == 200
	})
	stop()
	if submitter.count() == 0 || shipper.store.size() != 1 {
		t.Errorf("admitted %d, positions %d", submitter.count(), shipper.store.size())
	}
}

func TestExportWithoutSubmitLogsIsOfferedAndAPermanentRefusalIsCounted(t *testing.T) {
	sink := &offerSink{}
	sender := testBatcher(&recordingTransport{}, 1<<20)
	sender.exporter = sink
	sender.add(t.Context(), item("a", 1, "one"))
	sender.flush(t.Context())
	if sink.offered != 1 {
		t.Errorf("offered %d", sink.offered)
	}
	sender = testBatcher(&recordingTransport{}, 1<<20)
	sender.submitter = &blockingSubmitter{failures: maxExportAttempts}
	sender.add(t.Context(), item("a", 1, "one"))
	sender.flush(t.Context())
	if _, known := sender.store.get("a"); !known {
		t.Error("a refused export must not block the container")
	}
}

type offerSink struct{ offered int }

func (sink *offerSink) OfferLogs(otlp.LogsRequest)                    { sink.offered++ }
func (*offerSink) OfferTraces(otlp.TracesRequest)                     {}
func (*offerSink) OfferMetrics([]telemetry.MetricSample)              {}
func (*offerSink) SubmitLogs(context.Context, otlp.LogsRequest) error { return nil }

func TestSetExporterUsesSubmitLogsWhenAvailable(t *testing.T) {
	shipper := newTestShipper(t, offLines(), newKubelet(), &recordingTransport{})
	shipper.SetExporter(&offerSink{})
	if shipper.submitter == nil || shipper.exporter == nil {
		t.Error("SubmitLogs was not used")
	}
}
