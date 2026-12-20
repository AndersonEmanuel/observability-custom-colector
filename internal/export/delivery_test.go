package export

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

// logDestination is a memory destination with small, fast settings.
func logDestination(url string) config.Destination {
	return config.Destination{URL: url, Timeout: time.Second, RetryEnabled: true, RetryInitialInterval: time.Millisecond,
		RetryMaxInterval: 2 * time.Millisecond, Compression: "none", QueueMaxSize: 256 << 10, Senders: 1,
		DeliveryOptions: config.DeliveryOptions{QueueBlockOnOverflow: true, RetryMaxRetries: 10, RetryOnHTTP429: true,
			QueueDrainTimeout: 200 * time.Millisecond, QueueMaxItems: 4096}}
}

func podLogs(pod string, texts ...string) otlp.LogsRequest {
	records := make([]otlp.LogRecord, len(texts))
	for index, text := range texts {
		records[index] = otlp.LogRecord{TimeUnixNano: otlp.Nanos(index + 1), Body: otlp.Value{StringValue: text}}
	}
	return otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
		Resource:  otlp.Resource{Attributes: []otlp.Attribute{otlp.String("k8s.namespace.name", "shop"), otlp.String("k8s.pod.name", pod), otlp.String("host.name", "node-1")}},
		ScopeLogs: []otlp.ScopeLogs{{LogRecords: records}},
	}}}
}

func countLogRecords(body []byte) int {
	count := 0
	walk(body, func(_ int, _ byte, resourceLogs []byte, _ uint64) bool {
		walk(resourceLogs, func(number int, _ byte, scope []byte, _ uint64) bool {
			if number == 2 {
				walk(scope, func(inner int, _ byte, _ []byte, _ uint64) bool {
					if inner == 2 {
						count++
					}
					return true
				})
			}
			return true
		})
		return true
	})
	return count
}

func dropped(target *destination, reason string) uint64 {
	target.metrics.mu.Lock()
	defer target.metrics.mu.Unlock()
	return target.metrics.droppedEntries[slices.Index(dropReasons, reason)]
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func hangingServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		select {
		case <-release:
		case <-request.Context().Done():
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })
	return server, &requests
}

func TestSubmitLogsBlocksWhileFullAndReturnsTheContextError(t *testing.T) {
	server, requests := hangingServer(t)
	setting := logDestination(server.URL)
	setting.QueueMaxSize = 64 << 10
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", strings.Repeat("a", 60<<10))); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return requests.Load() == 1 })
	shortContext, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err = exporter.SubmitLogs(shortContext, podLogs("api", strings.Repeat("b", 10<<10))); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full queue: %v", err)
	}
	if time.Since(started) < 90*time.Millisecond {
		t.Fatal("Submit did not wait for space")
	}
	blocked := make(chan error, 1)
	go func() { blocked <- exporter.SubmitLogs(t.Context(), podLogs("api", strings.Repeat("c", 10<<10))) }()
	time.Sleep(20 * time.Millisecond)
	exporter.Close()
	if err = <-blocked; !errors.Is(err, ErrClosed) {
		t.Fatalf("blocked Submit after Close: %v", err)
	}
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "late")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit after Close: %v", err)
	}
	if exporter.destinations[0][0].metrics.blocked == 0 {
		t.Fatal("the blocked time was not counted")
	}
}

func TestSubmitWaitsForCapacityAtEveryBlockingDestination(t *testing.T) {
	var healthyBodies atomic.Int32
	healthy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		healthyBodies.Add(1)
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer healthy.Close()
	stuck, stuckRequests := hangingServer(t)
	full := logDestination(stuck.URL)
	full.QueueMaxSize = 64 << 10
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{logDestination(healthy.URL), full}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", strings.Repeat("a", 60<<10))); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return healthyBodies.Load() == 1 && stuckRequests.Load() == 1 })
	shortContext, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err = exporter.SubmitLogs(shortContext, podLogs("api", strings.Repeat("b", 10<<10))); err == nil {
		t.Fatal("a full destination admitted the batch")
	}
	time.Sleep(50 * time.Millisecond)
	if healthyBodies.Load() != 1 || exporter.destinations[0][0].queueState().records != 0 {
		t.Fatal("the healthy destination received a batch that the full one refused: a retry would duplicate it")
	}
}

func TestSubmitWithoutBlockingDropsAndCounts(t *testing.T) {
	server, _ := hangingServer(t)
	setting := logDestination(server.URL)
	setting.QueueMaxSize, setting.QueueBlockOnOverflow = 64<<10, false
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	for range 4 {
		if err = exporter.SubmitLogs(t.Context(), podLogs("api", strings.Repeat("a", 30<<10))); err != nil {
			t.Fatal(err)
		}
	}
	if dropped(exporter.destinations[0][0], reasonQueueFull) == 0 {
		t.Fatal("a full queue without blocking did not count the drop")
	}
}

func TestOversizedRecordIsDroppedAndTheRestAdmitted(t *testing.T) {
	bodies := make(chan []byte, 4)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		bodies <- body
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	setting := logDestination(server.URL)
	setting.BatchSize = 4 << 10
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "small", strings.Repeat("z", 8<<10), "after")); err != nil {
		t.Fatal(err)
	}
	select {
	case body := <-bodies:
		if countLogRecords(body) != 2 || bytes.Contains(body, []byte("zzzz")) {
			t.Fatalf("records=%d", countLogRecords(body))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nothing delivered")
	}
	if dropped(exporter.destinations[0][0], reasonBatchTooLarge) != 1 {
		t.Fatal("the oversized record was not counted")
	}
}

func TestBatchingWaitsForTheBatchAndRespectsItsSize(t *testing.T) {
	var mu sync.Mutex
	var counts []int
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		mu.Lock()
		counts = append(counts, countLogRecords(body))
		mu.Unlock()
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	setting := logDestination(server.URL)
	setting.BatchWait = 300 * time.Millisecond
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for index := range 5 {
		if err = exporter.SubmitLogs(t.Context(), podLogs("api", "line "+strconv.Itoa(index))); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(counts) > 0 })
	exporter.Close()
	mu.Lock()
	if len(counts) != 1 || counts[0] != 5 {
		t.Fatalf("requests=%v, want one request of five records", counts)
	}
	mu.Unlock()

	counts = nil
	setting.BatchWait, setting.BatchSize = time.Hour, 2<<10
	exporter, err = New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if err = exporter.SubmitLogs(t.Context(), podLogs("api", strings.Repeat("q", 700))); err != nil {
			t.Fatal(err)
		}
	}
	exporter.Close() // the drain sends what waits, without batch_wait
	mu.Lock()
	defer mu.Unlock()
	total := 0
	for _, count := range counts {
		total += count
		if count > 2 {
			t.Fatalf("a request of %d records exceeds the batch size", count)
		}
	}
	if total != 6 {
		t.Fatalf("requests=%v", counts)
	}
}

func TestStreamStaysInOrderWithManySenders(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	var first atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if first.CompareAndSwap(false, true) {
			time.Sleep(50 * time.Millisecond)
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mu.Lock()
		for index := range 20 {
			if bytes.Contains(body, []byte(fmt.Sprintf("seq-%02d;", index))) {
				seen = append(seen, strconv.Itoa(index))
			}
		}
		mu.Unlock()
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	setting := logDestination(server.URL)
	setting.Senders, setting.QueueMaxSize = 4, 1<<20
	setting.BatchSize = 1 << 10
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for index := range 20 {
		if err = exporter.SubmitLogs(t.Context(), podLogs("one-stream", fmt.Sprintf("seq-%02d;", index))); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(seen) == 20 })
	exporter.Close()
	for index, value := range seen {
		if value != strconv.Itoa(index) {
			t.Fatalf("stream out of order: %v", seen)
		}
	}
}

func TestRetrySemanticsLikeAlloyAndOpenTelemetry(t *testing.T) {
	var requests atomic.Int32
	status := atomic.Int32{}
	retryAfterZero := atomic.Bool{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		if retryAfterZero.Load() {
			writer.Header().Set("Retry-After", "0")
		}
		writer.WriteHeader(int(status.Load()))
	}))
	defer server.Close()
	run := func(signal int, setting config.Destination, code int) outcome {
		t.Helper()
		requests.Store(0)
		status.Store(int32(code)) // #nosec G115 -- an HTTP status
		target, err := newDestination(setting, false, signal, 0)
		if err != nil {
			t.Fatal(err)
		}
		return target.deliver(t.Context(), []byte("x"), "", 1, target.metrics.attempt)
	}
	logs := logDestination(server.URL)
	if result := run(signalLogs, logs, 500); result.kind != outcomeTemporary || requests.Load() != 10 {
		t.Fatalf("loki.write makes ten attempts in total: %+v after %d", result, requests.Load())
	}
	retryAfterZero.Store(true)
	if run(signalLogs, logs, 429); requests.Load() != 10 {
		t.Fatalf("Retry-After: 0 is bounded by the attempt count: %d", requests.Load())
	}
	retryAfterZero.Store(false)
	noRateRetry := logs
	noRateRetry.RetryOnHTTP429 = false
	if result := run(signalLogs, noRateRetry, 429); result.kind != outcomePermanent || result.reason != reasonRateLimited || requests.Load() != 1 {
		t.Fatalf("429 without retry: %+v after %d", result, requests.Load())
	}
	if result := run(signalLogs, logs, 413); result.reason != reasonBatchTooLarge || requests.Load() != 1 {
		t.Fatalf("413: %+v", result)
	}
	traces := logs
	traces.RetryMaxRetries, traces.RetryMaxElapsedTime = 0, 200*time.Millisecond
	if result := run(signalTraces, traces, 500); result.kind != outcomePermanent || requests.Load() != 1 {
		t.Fatalf("OTLP does not retry 500: %+v after %d", result, requests.Load())
	}
	if result := run(signalTraces, traces, 503); result.kind != outcomeTemporary || requests.Load() < 2 {
		t.Fatalf("OTLP retries 503 within the elapsed time: %+v after %d", result, requests.Load())
	}
	disabled := logs
	disabled.RetryEnabled = false
	if run(signalLogs, disabled, 503); requests.Load() != 1 {
		t.Fatalf("retry disabled: %d attempts", requests.Load())
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	target, _ := newDestination(logs, false, signalLogs, 0)
	if result := target.deliver(cancelled, []byte("x"), "", 1, nil); result.kind != outcomeInterrupted {
		t.Fatalf("cancelled delivery: %+v", result)
	}
}

func TestBackoffRanges(t *testing.T) {
	alloy := retryPolicy{initial: 500 * time.Millisecond, maximum: 5 * time.Minute, alloyBackoff: true}
	for retry, bounds := range map[int][2]time.Duration{0: {500 * time.Millisecond, time.Second}, 1: {time.Second, 2 * time.Second}, 3: {4 * time.Second, 8 * time.Second}} {
		for range 50 {
			if delay := alloy.backoff(retry); delay < bounds[0] || delay >= bounds[1] {
				t.Fatalf("retry %d: %v", retry, delay)
			}
		}
	}
	if delay := alloy.backoff(40); delay != 5*time.Minute {
		t.Fatalf("capped: %v", delay)
	}
	otel := retryPolicy{initial: 5 * time.Second, maximum: 30 * time.Second}
	for range 50 {
		if delay := otel.backoff(0); delay < 2500*time.Millisecond || delay > 7500*time.Millisecond {
			t.Fatalf("first OTel delay %v", delay)
		}
		if delay := otel.backoff(30); delay < 15*time.Second || delay > 45*time.Second {
			t.Fatalf("late OTel delay %v", delay)
		}
	}
	if policy := newRetryPolicy(config.Destination{RetryEnabled: true}, signalLogs); policy.attempts != 10 || policy.initial != 500*time.Millisecond || policy.maximum != 5*time.Minute {
		t.Fatalf("log defaults %+v", policy)
	}
}

func partialSuccessBody(rejected uint64, message string) []byte {
	inner := append(varint(1, rejected), stringField(2, message)...)
	return fieldBytes(1, inner)
}

func TestPartialSuccessIsCountedAndNotRetried(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.Header().Set("Content-Type", "application/x-protobuf")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write(partialSuccessBody(2, "secret backend text"))
	}))
	defer server.Close()
	var logs bytes.Buffer
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{logDestination(server.URL)}}}, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "a", "b", "c")); err != nil {
		t.Fatal(err)
	}
	target := exporter.destinations[0][0]
	eventually(t, func() bool { return dropped(target, reasonPartialRejection) == 2 })
	exporter.Close()
	if requests.Load() != 1 || target.metrics.sentEntries != 1 || strings.Contains(logs.String(), "secret") {
		t.Fatalf("requests=%d sent=%d logs=%q", requests.Load(), target.metrics.sentEntries, logs.String())
	}
}

func TestSecurityPartialSuccessResponsesAreBounded(t *testing.T) {
	for name, test := range map[string]struct {
		body  []byte
		count int
		want  int
	}{
		"empty":       {nil, 5, 0},
		"garbage":     {[]byte{0xff, 0xff, 0xff}, 5, 0},
		"json":        {[]byte(`{"partialSuccess":{"rejectedLogRecords":"3"}}`), 5, 0},
		"capped":      {partialSuccessBody(1<<40, ""), 5, 5},
		"unknown":     {append(partialSuccessBody(1, ""), fixed64(9, 7)...), 5, 1},
		"oversized":   {bytes.Repeat([]byte{0}, maxResponseBytes+1), 5, 0},
		"truncated":   {partialSuccessBody(2, "message")[:5], 5, 0},
		"fixed32":     {append([]byte{0x0d, 1, 2, 3, 4}, partialSuccessBody(1, "")...), 5, 1},
		"bad wire":    {[]byte{0x0b}, 5, 0},
		"zero number": {[]byte{0x00, 0x01}, 5, 0},
	} {
		if got := partialSuccess(bytes.NewReader(test.body), test.count); got != test.want {
			t.Errorf("%s: %d, want %d", name, got, test.want)
		}
	}
}

func TestLokiPushSendsStreamsWithLabelsAndMetadata(t *testing.T) {
	type received struct {
		contentType string
		body        []byte
	}
	bodies := make(chan received, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		bodies <- received{request.Header.Get("Content-Type"), body}
		writer.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	labelsPath := filepath.Join(t.TempDir(), "labels")
	if err := os.WriteFile(labelsPath, []byte("# static labels\ncluster=prod-a\nk8s_namespace_name=overridden\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	setting := logDestination(server.URL)
	setting.Protocol, setting.ExternalLabelsPath = "loki_push", labelsPath
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	request := podLogs("api", `hostile "line" </script>`)
	record := &request.ResourceLogs[0].ScopeLogs[0].LogRecords[0]
	record.SeverityText = "ERROR"
	record.Attributes = []otlp.Attribute{otlp.String("request.id", "42"), otlp.String("host_name", "spoof"), otlp.String("cluster", "spoof")}
	record.TraceID = "00112233445566778899aabbccddeeff"
	record.SpanID = "0011223344556677"
	if err = exporter.SubmitLogs(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	var push struct {
		Streams []struct {
			Stream map[string]string `json:"stream"`
			Values [][]any           `json:"values"`
		} `json:"streams"`
	}
	select {
	case item := <-bodies:
		if item.contentType != "application/json" {
			t.Fatal(item.contentType)
		}
		if err = json.Unmarshal(item.body, &push); err != nil {
			t.Fatalf("not JSON: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nothing delivered")
	}
	stream := push.Streams[0]
	if stream.Stream["k8s_pod_name"] != "api" || stream.Stream["k8s_namespace_name"] != "shop" || stream.Stream["cluster"] != "prod-a" || stream.Stream["host_name"] != "" {
		t.Fatalf("labels %v", stream.Stream)
	}
	metadata, _ := stream.Values[0][2].(map[string]any)
	if stream.Values[0][0] != "1" || stream.Values[0][1] != `hostile "line" </script>` || metadata["host_name"] != "node-1" || metadata["severity_text"] != "ERROR" ||
		metadata["request_id"] != "42" || metadata["cluster"] != nil || metadata["trace_id"] != record.TraceID || metadata["span_id"] != record.SpanID {
		t.Fatalf("values %v", stream.Values)
	}
}

func TestSecurityExternalLabelsFileIsValidated(t *testing.T) {
	for _, content := range []string{"__reserved=x", "1digit=x", "name=", "name", "a=1\na=2", "name=bad\x01value", strings.Repeat("x", maxExternalLabelsBytes+1),
		strings.Repeat("l=v\n", 1) + func() string {
			var builder strings.Builder
			for index := range maxExternalLabels + 1 {
				fmt.Fprintf(&builder, "label%d=v\n", index)
			}
			return builder.String()
		}()} {
		path := filepath.Join(t.TempDir(), "labels")
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readExternalLabels(path, signalLogs, 0); err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_0_EXTERNAL_LABELS_FILE") || strings.Contains(err.Error(), "bad") {
			t.Errorf("%q: %v", content[:min(len(content), 20)], err)
		}
	}
	if _, err := readExternalLabels(filepath.Join(t.TempDir(), "missing"), signalLogs, 0); err == nil {
		t.Error("missing file accepted")
	}
	if name := lokiLabelName("k8s.pod-name/1"); name != "k8s_pod_name_1" {
		t.Error(name)
	}
}

func TestExternalLabelsBecomeResourceAttributesInOTLP(t *testing.T) {
	bodies := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		bodies <- body
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	labelsPath := filepath.Join(t.TempDir(), "labels")
	if err := os.WriteFile(labelsPath, []byte("cluster=prod-a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	setting := logDestination(server.URL)
	setting.ExternalLabelsPath = labelsPath
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "x")); err != nil {
		t.Fatal(err)
	}
	select {
	case body := <-bodies:
		if !bytes.Contains(body, []byte("cluster")) || !bytes.Contains(body, []byte("prod-a")) {
			t.Fatal("external label missing")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("nothing delivered")
	}
}

func TestWriteMetricsHasTheDeliveryFamilies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusAccepted) }))
	defer server.Close()
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{logDestination(server.URL)}, {logDestination(server.URL + "/traces")}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "a", "b")); err != nil {
		t.Fatal(err)
	}
	target := exporter.destinations[0][0]
	eventually(t, func() bool {
		target.metrics.mu.Lock()
		defer target.metrics.mu.Unlock()
		return target.metrics.sentEntries == 2
	})
	var output bytes.Buffer
	if err = exporter.WriteMetrics(&output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	for _, want := range []string{
		`log_sentinel_collector_export_sent_entries_total{signal="logs",endpoint="0"} 2`,
		`log_sentinel_collector_export_sent_entries_total{signal="traces",endpoint="0"} 0`,
		`log_sentinel_collector_export_dropped_entries_total{signal="logs",endpoint="0",reason="rate_limited"} 0`,
		`log_sentinel_collector_export_http_attempts_total{signal="logs",endpoint="0",status="2xx"} 1`,
		`log_sentinel_collector_export_request_duration_seconds_count{signal="logs",endpoint="0"} 1`,
		`log_sentinel_collector_export_entry_propagation_latency_seconds_bucket{signal="logs",endpoint="0",le="+Inf"} 1`,
		`# TYPE log_sentinel_collector_export_batch_size_bytes histogram`,
		`log_sentinel_collector_export_queue_capacity_bytes{signal="logs",endpoint="0"} 262144`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %s", want)
		}
	}
	if strings.Contains(text, "127.0.0.1") {
		t.Fatal("a URL reached the metrics")
	}
}

func TestCloseIsPromptAndLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	for _, senders := range []int{1, 4, 16} {
		setting := logDestination("http://127.0.0.1:1")
		setting.Senders, setting.QueueMaxSize, setting.QueueDrainTimeout = senders, 16<<20, time.Minute
		exporter, err := New(config.Export{Destinations: [3][]config.Destination{{}, {setting}}, MemoryMaxSize: 256 << 20}, slog.Default())
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		exporter.Close()
		exporter.Close()
		if time.Since(started) > time.Second {
			t.Fatalf("%d idle senders: Close took %v", senders, time.Since(started))
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("goroutines before=%d after=%d", before, after)
	}
}

func TestCloseCountsWhatMemoryQueuesCouldNotSend(t *testing.T) {
	server, _ := hangingServer(t)
	setting := logDestination(server.URL)
	setting.QueueDrainTimeout = 20 * time.Millisecond
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		_ = exporter.SubmitLogs(t.Context(), podLogs("api", "x"))
	}
	closeAndWait(t, exporter)
	if dropped(exporter.destinations[0][0], reasonShutdownTimeout) != 3 {
		t.Fatal("records left in memory at shutdown were not counted")
	}
	if state := exporter.destinations[0][0].queueState(); state.bytes != 0 || state.records != 0 {
		t.Fatalf("queue after close %+v", state)
	}
}

func TestDiskQueueKeepsRecordsThroughAnOutageLongerThanTheRetries(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) <= 5 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	directory := t.TempDir()
	setting := diskDestination(server.URL, directory)
	setting.RetryMaxRetries, setting.RetryMaxElapsedTime = 2, 0
	exporter, err := New(config.Export{Destinations: [3][]config.Destination{{setting}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "x")); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return len(records(t, directory)) == 0 })
	target := exporter.destinations[0][0]
	if requests.Load() != 6 || dropped(target, reasonRetryExhausted) != 0 {
		t.Fatalf("requests=%d", requests.Load())
	}
}

func TestSecuritySubmitTracesRepairsInvalidParentsAndOffersDropAfterClose(t *testing.T) {
	bodies := make(chan []byte, 2)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		bodies <- body
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	registry := selfmetrics.New("test")
	target := logDestination(server.URL)
	exporter, err := NewWithSelfMetrics(config.Export{Destinations: [3][]config.Destination{{}, {target, target}}}, slog.Default(), registry)
	if err != nil {
		t.Fatal(err)
	}
	spans := otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{
		{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", Name: "root"},
		{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", ParentSpanID: "0000000000000000", Name: "zero"},
		{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", ParentSpanID: "NOT-HEX-PARENTID", Name: "nonhex"},
		{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", ParentSpanID: "1234", Name: "short"},
		{TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", ParentSpanID: "8899aabbccddeeff", Name: "child"},
		{TraceID: "bad", SpanID: "0011223344556677"},
	}}}}}}
	if err = exporter.SubmitTraces(t.Context(), spans); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case body := <-bodies:
			resources := fieldsWithNumber(t, validateOTLPMessage(t, "ExportTraceServiceRequest", body), 1)
			scopes := fieldsWithNumber(t, validateOTLPMessage(t, "ResourceSpans", resources[0].value), 2)
			encoded := fieldsWithNumber(t, validateOTLPMessage(t, "ScopeSpans", scopes[0].value), 2)
			if len(encoded) != 5 {
				t.Fatalf("exported %d spans, want 5", len(encoded))
			}
			parents := 0
			for _, entry := range encoded {
				fields := validateOTLPMessage(t, "Span", entry.value)
				name := string(fieldsWithNumber(t, fields, 5)[0].value)
				for _, field := range fields {
					if field.number == 4 {
						parents++
						if name != "child" || !bytes.Equal(field.value, []byte{0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}) {
							t.Errorf("unexpected parent on %s: %x", name, field.value)
						}
					}
				}
			}
			if parents != 1 {
				t.Fatalf("exported %d parents, want 1", parents)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("nothing delivered")
		}
	}
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "log_sentinel_collector_trace_spans_repaired_total{reason=\"invalid_parent\"} 3\n") {
		t.Fatal("parent repairs were not counted once per span")
	}
	if err = exporter.SubmitLogs(t.Context(), podLogs("api", "no log destination")); err != nil {
		t.Fatal(err)
	}
	exporter.Close()
	exporter.OfferTraces(spans)
	if dropped(exporter.destinations[1][0], reasonClosed) != 5 {
		t.Fatal("an offer after Close was not counted")
	}
}

func TestConstructionErrors(t *testing.T) {
	small := logDestination("http://127.0.0.1:1")
	small.QueueMaxSize = 10 << 20
	if _, err := New(config.Export{Destinations: [3][]config.Destination{{small}}, MemoryMaxSize: 4 << 20}, slog.Default()); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_MEMORY_MAX_SIZE") {
		t.Fatalf("memory envelope: %v", err)
	}
	loki := logDestination("http://127.0.0.1:1")
	loki.Protocol = "loki_push"
	if _, err := New(config.Export{Destinations: [3][]config.Destination{{}, {loki}}}, slog.Default()); err == nil || !strings.Contains(err.Error(), "COLLECTOR_TRACES_EXPORT_0_PROTOCOL") {
		t.Fatalf("loki traces: %v", err)
	}
	external := logDestination("https://198.51.100.4")
	external.AllowExternal = true
	if _, err := New(config.Export{Destinations: [3][]config.Destination{{external}}}, slog.Default()); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_ALLOW_EXTERNAL") {
		t.Fatalf("master switch: %v", err)
	}
	directory := t.TempDir()
	first, second := diskDestination("http://127.0.0.1:1", directory), diskDestination("http://127.0.0.1:2", directory)
	first.Name, second.Name = "same", "same"
	if _, err := New(config.Export{Destinations: [3][]config.Destination{{first, second}}}, slog.Default()); err == nil || !strings.Contains(err.Error(), "NAME") {
		t.Fatalf("same name: %v", err)
	}
	tiny := logDestination("http://127.0.0.1:1")
	tiny.QueueMaxSize, tiny.Senders = 16<<10, 16
	if _, err := New(config.Export{Destinations: [3][]config.Destination{{tiny}}}, slog.Default()); err == nil {
		t.Fatal("a shard smaller than one record was accepted")
	}
}
