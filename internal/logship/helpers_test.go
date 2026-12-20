package logship

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

var start = time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)

func stamp(offset time.Duration) string { return start.Add(offset).Format(time.RFC3339Nano) }

func line(offset time.Duration, text string) string { return stamp(offset) + " " + text + "\n" }

// kubelet answers like the API server: lines from the second of sinceTime, oldest first. A follow
// answer stays open until the request ends unless closeFollow is set; then it ends after the
// lines, as a stream cut by the network.
type kubelet struct {
	mu          sync.Mutex
	current     map[string][]string // container name to lines
	previous    map[string][]string
	failures    map[string][]error // container name to errors returned before any answer
	requests    []kube.LogRequest
	closeFollow bool
	open        int
}

func newKubelet() *kubelet {
	return &kubelet{current: map[string][]string{}, previous: map[string][]string{}, failures: map[string][]error{}}
}

func (source *kubelet) write(container string, lines ...string) {
	source.mu.Lock()
	defer source.mu.Unlock()
	source.current[container] = append(source.current[container], lines...)
}

func (source *kubelet) requestList() []kube.LogRequest {
	source.mu.Lock()
	defer source.mu.Unlock()
	return slices.Clone(source.requests)
}

func (source *kubelet) openStreams() int {
	source.mu.Lock()
	defer source.mu.Unlock()
	return source.open
}

func (source *kubelet) Logs(requestContext context.Context, request kube.LogRequest) (io.ReadCloser, error) {
	source.mu.Lock()
	defer source.mu.Unlock()
	source.requests = append(source.requests, request)
	if failures := source.failures[request.Container]; len(failures) > 0 {
		source.failures[request.Container] = failures[1:]
		return nil, failures[0]
	}
	lines := source.current[request.Container]
	if request.Previous {
		lines = source.previous[request.Container]
	}
	var text strings.Builder
	for _, item := range lines {
		at, err := time.Parse(time.RFC3339Nano, strings.SplitN(item, " ", 2)[0])
		if err == nil && !request.Since.IsZero() && at.Before(request.Since.Truncate(time.Second)) {
			continue
		}
		text.WriteString(item)
	}
	data := text.String()
	if request.MaxBytes > 0 && len(data) > request.MaxBytes {
		data = data[:request.MaxBytes]
	}
	if !request.Follow || source.closeFollow {
		return io.NopCloser(strings.NewReader(data)), nil
	}
	source.open++
	return &followBody{data: strings.NewReader(data), done: requestContext.Done(), closed: make(chan struct{}),
		onClose: func() { source.mu.Lock(); source.open--; source.mu.Unlock() }}, nil
}

// followBody sends its data, then waits like an open stream.
type followBody struct {
	data    *strings.Reader
	done    <-chan struct{}
	closed  chan struct{}
	once    sync.Once
	onClose func()
}

func (body *followBody) Read(buffer []byte) (int, error) {
	if body.data.Len() > 0 {
		return body.data.Read(buffer)
	}
	select {
	case <-body.done:
		return 0, context.Canceled
	case <-body.closed:
		return 0, errors.New("closed")
	}
}

func (body *followBody) Close() error {
	body.once.Do(func() { close(body.closed); body.onClose() })
	return nil
}

type sentRecord struct {
	Container, Level, Body string
	Time                   uint64
}

// recordingTransport keeps what was sent; results are answered in order, then Delivered.
type recordingTransport struct {
	mu      sync.Mutex
	results []delivery.Result
	refuse  string // a body holding it is refused for good
	records []sentRecord
	batches int
}

func (transport *recordingTransport) Close() {}

func (transport *recordingTransport) Send(_ context.Context, body []byte) (delivery.Result, string) {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.results) > 0 {
		result := transport.results[0]
		transport.results = transport.results[1:]
		if result != delivery.Delivered {
			return result, "test"
		}
	}
	if transport.refuse != "" && strings.Contains(string(body), transport.refuse) {
		return delivery.Rejected, "http_413"
	}
	records, err := decodeRecords(body)
	if err != nil {
		return delivery.Rejected, "invalid"
	}
	transport.records = append(transport.records, records...)
	transport.batches++
	return delivery.Delivered, ""
}

func decodeRecords(body []byte) ([]sentRecord, error) {
	var request struct {
		ResourceLogs []struct {
			Resource  struct{ Attributes []otlp.Attribute }
			ScopeLogs []struct {
				LogRecords []struct {
					TimeUnixNano string
					SeverityText string
					Body         otlp.Value
				}
			}
		}
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, err
	}
	var result []sentRecord
	for _, resource := range request.ResourceLogs {
		container := ""
		for _, attribute := range resource.Resource.Attributes {
			if attribute.Key == "k8s.container.name" {
				container = attribute.Value.StringValue
			}
		}
		for _, scope := range resource.ScopeLogs {
			for _, item := range scope.LogRecords {
				var nanos uint64
				_ = json.Unmarshal([]byte(item.TimeUnixNano), &nanos)
				result = append(result, sentRecord{container, item.SeverityText, item.Body.StringValue, nanos})
			}
		}
	}
	return result, nil
}

func (transport *recordingTransport) sent() []sentRecord {
	transport.mu.Lock()
	defer transport.mu.Unlock()
	return slices.Clone(transport.records)
}

func (transport *recordingTransport) bodies() []string {
	var result []string
	for _, item := range transport.sent() {
		result = append(result, item.Body)
	}
	return result
}

func testPod(name string, restarts int64, containers ...string) inventory.Pod {
	pod := inventory.Pod{Namespace: "shop", Name: name, UID: name + "-uid", Workload: name, WorkloadKind: "Deployment"}
	for _, container := range containers {
		pod.Containers = append(pod.Containers, inventory.Container{Name: container, Restarts: restarts})
	}
	return pod
}

// fastTiming makes every wait of a test short.
func fastTiming(shipper *Shipper) {
	shipper.timing.removalGrace = 50 * time.Millisecond
	shipper.timing.refresh = 5 * time.Millisecond
	shipper.timing.rotationSlice = 20 * time.Millisecond
	shipper.timing.forbiddenWait = 20 * time.Millisecond
	shipper.timing.goneWait = 20 * time.Millisecond
	shipper.timing.backoffMinimum = time.Millisecond
	shipper.timing.backoffMaximum = 5 * time.Millisecond
	shipper.timing.deliveryBackoffMinimum = time.Millisecond
	shipper.timing.deliveryBackoffMaximum = 5 * time.Millisecond
	shipper.timing.batchWait = 5 * time.Millisecond
	shipper.timing.multilineWait = 20 * time.Millisecond
	shipper.timing.drainMax = 2 * time.Second
	shipper.timing.positionsSync = 10 * time.Millisecond
}

func newTestShipper(t *testing.T, settings config.Logs, source Source, transport delivery.Transport, pods ...inventory.Pod) *Shipper {
	t.Helper()
	if settings.Namespaces == nil {
		settings.Namespaces = []string{"shop"}
	}
	if settings.RequestsPerSecond == 0 {
		settings.RequestsPerSecond, settings.RequestBurst = 1000, 1000
	}
	if settings.RotationDetection == "" {
		settings.RotationDetection = "disabled"
	}
	inventoryOfPods := &inventory.Inventory{}
	inventoryOfPods.Set(pods)
	shipper, err := New("prod-a", settings, inventoryOfPods, source, transport, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	fastTiming(shipper)
	return shipper
}

// running starts the shipper and returns a function that stops it and waits for it.
func runShipper(t *testing.T, shipper *Shipper) func() {
	t.Helper()
	runContext, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		shipper.Run(runContext, time.Hour)
		close(done)
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the shipper did not stop")
		}
	}
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// noLeak fails when goroutines started by the test are still running.
func noLeak(t *testing.T, before int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			buffer := make([]byte, 1<<16)
			t.Fatalf("goroutines: %d, before %d\n%s", runtime.NumGoroutine(), before, buffer[:runtime.Stack(buffer, true)])
		}
		time.Sleep(5 * time.Millisecond)
	}
}
