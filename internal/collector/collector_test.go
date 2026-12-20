package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

var update = flag.Bool("update", false, "rewrite testdata/batch.json")

var now = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

const podJSON = `{
	"metadata": {"name": "pay-1", "namespace": "shop", "uid": "u1",
		"ownerReferences": [{"kind": "ReplicaSet", "name": "pay-7d9f8", "uid": "rs", "controller": true}]},
	"spec": {"containers": [
		{"name": "app", "resources": {"limits": {"memory": "512M", "cpu": "250m"}}},
		{"name": "sidecar"}]},
	"status": {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}],
		"containerStatuses": [{"name": "app", "restartCount": 2,
			"lastState": {"terminated": {"reason": "OOMKilled"}}}]}}`

const eventJSON = `{
	"metadata": {"name": "e1", "namespace": "shop", "uid": "e1"},
	"involvedObject": {"kind": "Pod", "namespace": "shop", "name": "pay-1"},
	"reason": "BackOff", "message": "Back-off restarting <app> DB_PASSWORD=abc123",
	"count": 3, "lastTimestamp": "2026-12-10T11:59:00Z"}`

func parse[T any](t *testing.T, raw string) T {
	t.Helper()
	var value T
	if err := json.Unmarshal([]byte(raw), &value); err != nil {
		t.Fatal(err)
	}
	return value
}

type fakeReader struct {
	pods          []kube.Pod
	capacityUsage map[kube.ContainerKey]kube.Usage
	events        []kube.Event
	noMetrics     bool
	forbidden     []string
	err           error
}

func (reader *fakeReader) Read(context.Context) (kube.Snapshot, error) {
	if reader.err != nil {
		return kube.Snapshot{}, reader.err
	}
	state := kube.Snapshot{
		Pods: reader.pods, Events: reader.events, Forbidden: reader.forbidden,
		Owners: kube.Controllers{"rs": {Name: "pay-7d9f8", Namespace: "shop", OwnerReferences: []kube.Owner{
			{Kind: "Deployment", Name: "pay", UID: "dep", Controller: true},
		}}},
	}
	if !reader.noMetrics {
		state.MetricsIn = map[string]bool{"shop": true}
		state.Usage = map[kube.ContainerKey]kube.Usage{
			{Namespace: "shop", Pod: "pay-1", Container: "app"}: {MemoryBytes: 32 << 20, CPUMillicores: 5.5},
		}
		if reader.capacityUsage != nil {
			state.Usage = reader.capacityUsage
		}
	}
	return state, nil
}

type batch struct {
	Sequence int
	Samples  []telemetry.MetricSample
	Pods     []telemetry.PodStatus
	Events   []telemetry.Event
}

type fakeTransport struct {
	t      *testing.T
	answer func(batch) delivery.Result
	sent   []batch
	raw    [][]byte
}

type standaloneSink struct{ metrics, logs, traces int }

func (sink *standaloneSink) OfferMetrics(value []telemetry.MetricSample) { sink.metrics += len(value) }
func (sink *standaloneSink) OfferLogs(value otlp.LogsRequest)            { sink.logs += len(value.ResourceLogs) }
func (sink *standaloneSink) OfferTraces(value otlp.TracesRequest) {
	sink.traces += len(value.ResourceSpans)
}

var _ export.Sink = (*standaloneSink)(nil)

func (transport *fakeTransport) Send(_ context.Context, body []byte) (delivery.Result, string) {
	decoded := parse[batch](transport.t, string(body))
	result := transport.answer(decoded)
	if result == delivery.Delivered {
		transport.sent = append(transport.sent, decoded)
		transport.raw = append(transport.raw, body)
		return result, ""
	}
	return result, "test"
}

func (transport *fakeTransport) Close() {}

func always(result delivery.Result) func(batch) delivery.Result {
	return func(batch) delivery.Result { return result }
}

func newTestLoop(t *testing.T, reader *fakeReader) (*Loop, *fakeTransport, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	transport := &fakeTransport{t: t, answer: always(delivery.Delivered)}
	loop := NewLoop("prod-a", reader, transport, telemetry.NewBuilder("prod-a", "test", 1_000),
		delivery.NewBuffer(15*time.Minute), 100, &inventory.Inventory{},
		slog.New(slog.NewTextHandler(logs, nil)), nil)
	loop.now = func() time.Time { return now }
	return loop, transport, logs
}

func TestStandaloneCycleOffersMetricsWithoutCentralBatchDelivery(t *testing.T) {
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}, events: []kube.Event{parse[kube.Event](t, eventJSON)}}
	logs := &bytes.Buffer{}
	loop := NewLoop("prod-a", reader, delivery.Noop{}, telemetry.NewBuilder("prod-a", "test", 1_000),
		delivery.NewBuffer(15*time.Minute), 100, &inventory.Inventory{},
		slog.New(slog.NewTextHandler(logs, nil)), nil)
	sink := &standaloneSink{}
	loop.SetExporter(sink)
	loop.now = func() time.Time { return now }
	report := cycle(t, loop)
	if report.Batches != 0 || report.Delivered != 0 || report.Buffered != 0 || sink.metrics == 0 {
		t.Fatalf("standalone delivery: %+v, metrics=%d", report, sink.metrics)
	}
	cycleContext, cancel := context.WithTimeout(t.Context(), 2*time.Millisecond)
	defer cancel()
	loop.Run(cycleContext, time.Millisecond)
	if strings.Contains(logs.String(), "delivered") || strings.Contains(logs.String(), "buffered") {
		t.Fatalf("standalone cycle claimed central delivery: %s", logs.String())
	}
}

func TestCycleDeliversPodsAndEventsWhenMetricsAreOff(t *testing.T) {
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}, events: []kube.Event{parse[kube.Event](t, eventJSON)}}
	loop, transport, _ := newTestLoop(t, reader)
	loop.AllowMetrics(false)
	if report := cycle(t, loop); report.MetricsEnabled || report.MetricsAvailable {
		t.Fatalf("metrics reported on: %+v", report)
	}
	if len(transport.sent) != 1 || len(transport.sent[0].Samples) != 0 ||
		len(transport.sent[0].Pods) != 1 || len(transport.sent[0].Events) != 1 {
		t.Fatalf("off cycle did not deliver non-metrics data: %+v", transport.sent)
	}
}

func cycle(t *testing.T, loop *Loop) Report {
	t.Helper()
	report, err := loop.Cycle(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return report
}

// TestBatchContract keeps testdata/batch.json equal to what a cycle sends. The tests of
// python/log-sentinel-core validate that file with the intake's own model.
func TestBatchContract(t *testing.T) {
	const path = "testdata/batch.json"
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}, events: []kube.Event{parse[kube.Event](t, eventJSON)}}
	loop, transport, _ := newTestLoop(t, reader)
	cycle(t, loop)
	got := parse[map[string]any](t, string(transport.raw[0]))
	got["batch_id"] = "00000000-0000-4000-8000-000000000000" // random in every batch
	text, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	text = append(text, '\n')
	if *update {
		if err := os.WriteFile(path, text, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(text, want) {
		t.Errorf("the envelope changed; run go test ./internal/collector -update and the Python test\n%s", text)
	}
}

func TestCycleReportsTheDeploymentAndEachEventOnce(t *testing.T) {
	event := parse[kube.Event](t, eventJSON)
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}, events: []kube.Event{event}}
	loop, transport, _ := newTestLoop(t, reader)
	report := cycle(t, loop)
	if report != (Report{Pods: 1, Batches: 1, Delivered: 1, MetricsAvailable: true, MetricsEnabled: true}) {
		t.Errorf("got %+v", report)
	}
	first := transport.sent[0]
	sample := first.Samples[0]
	if sample.Identity.Workload != "pay" || *sample.MemoryLimitBytes != 512e6 || *sample.CPULimitMillicores != 250 ||
		sample.MemoryBytes != 32<<20 || sample.Restarts != 2 || *sample.LastTerminationReason != "OOMKilled" {
		t.Errorf("unexpected sample %+v", sample)
	}
	if first.Samples[1].MemoryLimitBytes != nil || !first.Pods[0].Ready {
		t.Errorf("unexpected batch %+v", first)
	}
	if got := first.Events[0]; got.Count != 3 || got.Reason != "crash_backoff" || strings.Contains(got.Message, "abc123") {
		t.Errorf("unexpected event %+v", got)
	}
	cycle(t, loop)
	reader.events[0].Count = 4
	cycle(t, loop)
	if len(transport.sent[1].Events) != 0 || len(transport.sent[2].Events) != 1 {
		t.Error("an event must be sent once per change")
	}
}

func TestCycleReportsCentralQueueGauge(t *testing.T) {
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}}
	loop, _, _ := newTestLoop(t, reader)
	registry := selfmetrics.New("test")
	loop.SetSelfMetrics(registry)
	cycle(t, loop)
	for _, sample := range registry.Samples() {
		if sample.Name == "queue_items" && len(sample.Labels) == 1 && sample.Labels[0].Value == "central" {
			if sample.Value != 0 {
				t.Fatalf("central queue=%v", sample.Value)
			}
			return
		}
	}
	t.Fatal("central queue gauge was not recorded")
}

func TestWithoutMetricsServerNoSampleIsSent(t *testing.T) {
	loop, transport, _ := newTestLoop(t, &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}, noMetrics: true})
	if cycle(t, loop).MetricsAvailable || len(transport.sent[0].Samples) != 0 || len(transport.sent[0].Pods) != 1 {
		t.Errorf("got %+v", transport.sent[0])
	}
}

func TestUndeliveredBatchesGoFirstAndARejectedOneDoesNotBlock(t *testing.T) {
	loop, transport, _ := newTestLoop(t, &fakeReader{})
	transport.answer = always(delivery.Retry)
	cycle(t, loop)
	if got := cycle(t, loop).Buffered; got != 2 {
		t.Fatalf("%d buffered", got)
	}
	transport.answer = func(b batch) delivery.Result {
		if b.Sequence == 0 {
			return delivery.Rejected
		}
		return delivery.Delivered
	}
	report := cycle(t, loop)
	if report.Delivered != 2 || report.Buffered != 0 || transport.sent[0].Sequence != 1 || transport.sent[1].Sequence != 2 {
		t.Errorf("got %+v, %+v", report, transport.sent)
	}
}

func TestSecurityOneHostilePodDoesNotCostTheCycle(t *testing.T) {
	long := strings.Repeat("x", 5_000)
	hostile := parse[kube.Pod](t, fmt.Sprintf(`{"metadata": {"name": "odd", "namespace": "shop"},
		"spec": {"containers": [{"name": "../etc"},
			{"name": "c", "resources": {"limits": {"memory": "%s", "cpu": "-1"}}},
			{"name": "d", "resources": {"limits": {"memory": "0", "cpu": "99E"}}},
			{"name": "e", "resources": {"limits": {"memory": "99E"}}}]},
		"status": {"phase": "%s", "containerStatuses": [{"name": "c", "restartCount": -5,
			"lastState": {"terminated": {"reason": "%s"}}}]}}`, long, long, long))
	badOwner := parse[kube.Pod](t, `{"metadata": {"name": "p", "namespace": "shop",
		"ownerReferences": [{"kind": "Deployment", "name": "../../x"}]}}`)
	loop, transport, _ := newTestLoop(t, &fakeReader{pods: []kube.Pod{hostile, badOwner, parse[kube.Pod](t, podJSON)}})
	if got := cycle(t, loop).Skipped; got != 2 { // the ../etc container and the bad owner
		t.Errorf("skipped %d", got)
	}
	sent := transport.sent[0]
	if len(sent.Pods) != 2 || len(sent.Samples) != 5 {
		t.Fatalf("%d pods, %d samples", len(sent.Pods), len(sent.Samples))
	}
	firstSample, secondSample, thirdSample := sent.Samples[0], sent.Samples[1], sent.Samples[2]
	if len(sent.Pods[0].Phase) != telemetry.MaxPhase || len(*firstSample.LastTerminationReason) != telemetry.MaxReason ||
		firstSample.Restarts != 0 || firstSample.MemoryLimitBytes != nil || firstSample.CPULimitMillicores != nil {
		t.Errorf("unbounded values: %+v", firstSample)
	}
	if secondSample.MemoryLimitBytes != nil || *secondSample.CPULimitMillicores != telemetry.MaxMillicores || *thirdSample.MemoryLimitBytes != 1<<63-1 {
		t.Errorf("limits out of range: %+v %+v", secondSample, thirdSample)
	}
}

func TestSecurityEventTimesAreBounded(t *testing.T) {
	for raw, want := range map[string]time.Time{
		"2099-01-01T00:00:00Z":        now,
		"0001-01-01T00:00:00Z":        now,
		"not-a-date":                  now,
		"2026-12-10T11:00:00":         now,
		"":                            now,
		"2026-12-10T11:00:00Z":        now.Add(-time.Hour),
		"2026-12-10T08:00:00.5-03:00": now.Add(-time.Hour + 500*time.Millisecond),
	} {
		if got := eventTime(raw, now); !got.Equal(want) || got.Location() != time.UTC {
			t.Errorf("%q: got %v", raw, got)
		}
	}
}

func TestSeenEventsIsBounded(t *testing.T) {
	seen := newSeenEvents(2)
	for index, want := range []struct {
		uniqueIdentifier string
		new              bool
	}{{"a", true}, {"b", true}, {"a", false}, {"c", true}, {"a", false}, {"b", true}} {
		if got := seen.add(want.uniqueIdentifier, "1"); got != want.new {
			t.Errorf("step %d (%s): got %v", index, want.uniqueIdentifier, got)
		}
	}
	if len(seen.items) != 2 || seen.order.Len() != 2 {
		t.Errorf("%d remembered", len(seen.items))
	}
}

func TestRunSurvivesAFailedCycleAndLogsNoNames(t *testing.T) {
	reader := &fakeReader{pods: []kube.Pod{parse[kube.Pod](t, podJSON)}, err: &kube.Error{Resource: "pods", Reason: "http_500"}}
	loop, transport, logs := newTestLoop(t, reader)
	cycleContext, cancel := context.WithCancel(t.Context())
	transport.answer = func(batch) delivery.Result { cancel(); return delivery.Retry }
	cycles := 0
	loop.now = func() time.Time {
		if cycles++; cycles == 2 {
			reader.err = nil
		}
		return now
	}
	loop.Run(cycleContext, time.Millisecond)
	text := logs.String()
	if cycles != 2 || !strings.Contains(text, "http_500") {
		t.Errorf("%d cycles, logs: %s", cycles, text)
	}
	if strings.Contains(text, "pay") || strings.Contains(text, "shop") {
		t.Errorf("a name was logged: %s", text)
	}
}

func TestCycleReturnsTheReadError(t *testing.T) {
	failure := &kube.Error{Resource: "pods", Reason: "timeout"}
	loop, transport, _ := newTestLoop(t, &fakeReader{err: failure})
	if _, err := loop.Cycle(t.Context()); !errors.Is(err, failure) || len(transport.sent) != 0 {
		t.Errorf("got %v", err)
	}
}

func TestForbiddenNamespacesAreNamedOncePerChange(t *testing.T) {
	reader := &fakeReader{forbidden: []string{"billing"}}
	loop, _, logs := newTestLoop(t, reader)
	if report := cycle(t, loop); report.Forbidden != 1 {
		t.Errorf("got %+v", report)
	}
	cycle(t, loop)
	if got := strings.Count(logs.String(), "namespaces=billing"); got != 1 {
		t.Errorf("reported %d times: %s", got, logs)
	}
	reader.forbidden = nil
	cycle(t, loop)
	if !strings.Contains(logs.String(), "every configured namespace can be read") {
		t.Errorf("the recovery was not reported: %s", logs)
	}
}

func TestInventoryKeepsOnlyAddressesThatIdentifyAPod(t *testing.T) {
	pod := func(name, phase, address string, host bool) kube.Pod {
		return parse[kube.Pod](t, fmt.Sprintf(`{"metadata": {"name": %q, "namespace": "shop", "uid": %q,
			"annotations": {"openshift.io/deployment-config.name": "web"}},
			"spec": {"hostNetwork": %v},
			"status": {"phase": %q, "podIPs": [{"ip": %q}, {"ip": "not an address"}],
				"containerStatuses": [{"name": "app", "restartCount": 1}, {"name": "../etc"}]}}`,
			name, name, host, phase, address))
	}
	pods := &inventory.Inventory{}
	pods.Set(inventoryOf("prod-a", kube.Snapshot{Pods: []kube.Pod{
		pod("a", "Running", "10.0.0.1", false), pod("done", "Succeeded", "10.0.0.2", false),
		pod("host", "Running", "10.0.0.3", true), pod("b", "Running", "10.0.0.4", false),
		pod("c", "Running", "10.0.0.4", false), pod("../x", "Running", "10.0.0.5", false),
	}}))
	for address, want := range map[string]string{
		"10.0.0.1": "a", "::ffff:10.0.0.1": "a", "10.0.0.2": "", "10.0.0.3": "", "10.0.0.4": "", "10.0.0.5": "",
	} {
		if got, _ := pods.ByAddress(netip.MustParseAddr(address)); got.Name != want {
			t.Errorf("%s is %q, want %q", address, got.Name, want)
		}
	}
	first := pods.Pods()[0]
	if len(pods.Pods()) != 5 || !pods.Pods()[1].Containers[0].Terminated || first.Workload != "web" || first.WorkloadKind != "DeploymentConfig" || len(first.Containers) != 1 {
		t.Errorf("got %+v", pods.Pods())
	}
}

func TestInventoryCopiesPodsAndNestedSlices(t *testing.T) {
	address := netip.MustParseAddr("10.0.0.1")
	input := []inventory.Pod{{Name: "before", Addresses: []netip.Addr{address}, Containers: []inventory.Container{{Name: "app"}}}}
	pods := &inventory.Inventory{}
	pods.Set(input)
	input[0].Name = "changed"
	input[0].Addresses[0] = netip.MustParseAddr("10.0.0.2")
	input[0].Containers[0].Name = "changed"
	if got, ok := pods.ByAddress(address); !ok || got.Name != "before" || got.Containers[0].Name != "app" {
		t.Fatalf("input mutation changed inventory: %+v, %v", got, ok)
	}
	result := pods.Pods()
	result[0].Name = "changed"
	result[0].Addresses[0] = netip.MustParseAddr("10.0.0.3")
	result[0].Containers[0].Name = "changed"
	if got, ok := pods.ByAddress(address); !ok || got.Name != "before" || got.Containers[0].Name != "app" {
		t.Fatalf("result mutation changed inventory: %+v, %v", got, ok)
	}
}

func TestInventoryPublishesJobAndAllStartedContainerKinds(t *testing.T) {
	pod := parse[kube.Pod](t, `{"metadata":{"name":"job-1","namespace":"shop","uid":"job-uid","ownerReferences":[{"kind":"Job","name":"job","controller":true}]},
	"status":{"phase":"Succeeded","podIPs":[{"ip":"10.0.0.7"}],
	"containerStatuses":[{"name":"job","state":{"terminated":{"exitCode":0}}}],
	"initContainerStatuses":[{"name":"setup","state":{"terminated":{}}}],
	"ephemeralContainerStatuses":[{"name":"debug","state":{"running":{}}},{"name":"pending","state":{"waiting":{}}}]}}`)
	for _, phase := range []string{"Succeeded", "Failed", "Running"} {
		pod.Status.Phase = phase
		result := inventoryOf("prod-a", kube.Snapshot{Pods: []kube.Pod{pod}})
		if len(result) != 1 || len(result[0].Containers) != 3 {
			t.Fatal("missing container statuses")
		}
		item := result[0]
		if item.WorkloadKind != "Job" || !item.Containers[0].Terminated || item.Containers[1].Name != "setup" || !item.Containers[1].Terminated ||
			item.Containers[2].Name != "debug" || item.Containers[2].Terminated != (phase != "Running") || (len(item.Addresses) > 0) != (phase == "Running") {
			t.Fatal("wrong state or trace address for", phase)
		}
	}
}
