package logship

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

var start = time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)

func line(second int, text string) string {
	return start.Add(time.Duration(second)*time.Second).Format(time.RFC3339Nano) + " " + text + "\n"
}

// fakeSource holds complete logs and answers like the kubelet: whole seconds, oldest first, cut.
type fakeSource struct {
	current, previous map[string]string
	err               error
	requests          []kube.LogRequest
}

func (source *fakeSource) Logs(_ context.Context, request kube.LogRequest) (io.ReadCloser, error) {
	source.requests = append(source.requests, request)
	if source.err != nil {
		return nil, source.err
	}
	logLines := source.current
	if request.Previous {
		logLines = source.previous
	}
	text, ok := logLines[request.Pod]
	if !ok {
		return nil, &kube.Error{Resource: "pods/log", Reason: "http_400"}
	}
	var out strings.Builder
	for item := range strings.Lines(text) {
		stamp, _, _ := strings.Cut(item, " ")
		at, err := time.Parse(time.RFC3339Nano, stamp)
		if err == nil && at.Before(request.Since.Truncate(time.Second)) {
			continue
		}
		out.WriteString(item)
	}
	result := out.String()
	return io.NopCloser(strings.NewReader(result[:min(len(result), request.MaxBytes)])), nil
}

type sentRecord struct{ Workload, Level, Body string }

type fakeTransport struct {
	result delivery.Result
	sent   []sentRecord
	raw    string
}

func (transport *fakeTransport) Close() {}

func (transport *fakeTransport) Send(_ context.Context, body []byte) (delivery.Result, string) {
	if transport.result != delivery.Delivered {
		return transport.result, "test"
	}
	transport.raw = string(body)
	var request struct {
		ResourceLogs []struct {
			Resource struct {
				Attributes []struct {
					Key   string
					Value struct{ StringValue string }
				}
			}
			ScopeLogs []struct {
				LogRecords []struct {
					SeverityText string
					Body         struct{ StringValue string }
				}
			}
		}
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return delivery.Rejected, "json"
	}
	for _, resource := range request.ResourceLogs {
		workload := ""
		for _, attribute := range resource.Resource.Attributes {
			if attribute.Key == "k8s.deployment.name" {
				workload = attribute.Value.StringValue
			}
		}
		for _, record := range resource.ScopeLogs[0].LogRecords {
			transport.sent = append(transport.sent, sentRecord{workload, record.SeverityText, record.Body.StringValue})
		}
	}
	return delivery.Delivered, ""
}

func (transport *fakeTransport) bodies() []string {
	var result []string
	for _, item := range transport.sent {
		result = append(result, item.Body)
	}
	return result
}

func pod(namespace, name string, restarts int64) inventory.Pod {
	return inventory.Pod{
		Namespace: namespace, Name: name, UID: name, Workload: name + "-app", WorkloadKind: "Deployment",
		Containers: []inventory.Container{{Name: "app", Restarts: restarts}},
	}
}

func newTestShipper(maxBytes int, source *fakeSource, pods ...inventory.Pod) (*Shipper, *fakeTransport, *inventory.Inventory) {
	items := &inventory.Inventory{}
	items.Set(pods)
	transport := &fakeTransport{result: delivery.Delivered}
	shipper := New("prod-a", []string{"shop"}, maxBytes, items, source, transport, slog.New(slog.DiscardHandler))
	shipper.now = func() time.Time { return start }
	return shipper, transport, items
}

func TestEachLineIsSentOnceAndOnlyFromTheChosenNamespaces(t *testing.T) {
	source := &fakeSource{current: map[string]string{
		"pay": line(-3600, "before the collector") + line(1, "ERROR one") + line(1, "two"),
		"hr":  line(1, "another namespace"),
	}}
	shipper, transport, _ := newTestShipper(1<<20, source, pod("shop", "pay", 0), pod("hr", "hr", 0))
	shipper.Cycle(t.Context())
	source.current["pay"] += line(2, "three")
	report := shipper.Cycle(t.Context())
	// Two lines of one second share their timestamp here, so the second cycle keeps only "three".
	if got := transport.bodies(); !slices.Equal(got, []string{"ERROR one", "two", "three"}) {
		t.Errorf("got %q", got)
	}
	if transport.sent[0] != (sentRecord{"pay-app", "ERROR", "ERROR one"}) || report.Containers != 1 {
		t.Errorf("got %+v, %+v", transport.sent[0], report)
	}
	for _, request := range source.requests {
		if request.Namespace != "shop" {
			t.Errorf("asked for %s", request.Namespace)
		}
	}
}

func TestSecurityLogFiltersSkipExcludedTargetsAndKeepUnknownLevels(t *testing.T) {
	source := &fakeSource{current: map[string]string{
		"pay":     line(1, `level=debug hidden`) + line(2, `level=error kept`) + line(3, "unclassified kept"),
		"sidecar": line(1, "level=error excluded"),
	}}
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{
		pod("shop", "pay", 0),
		{Namespace: "shop", Name: "sidecar", UID: "sidecar", Workload: "sidecar", Containers: []inventory.Container{{Name: "app"}}},
	})
	transport := &fakeTransport{result: delivery.Delivered}
	shipper := NewWithFilters("prod-a", []string{"shop"}, 1<<20, nil, []string{"side*"}, "info", pods, source, transport, slog.New(slog.DiscardHandler))
	shipper.now = func() time.Time { return start }
	report := shipper.Cycle(t.Context())
	if report.Filtered != 1 || len(source.requests) != 1 || source.requests[0].Pod != "pay" {
		t.Fatalf("filter report=%+v requests=%+v", report, source.requests)
	}
	if got := transport.bodies(); len(got) != 2 || strings.Contains(strings.Join(got, " "), "hidden") || !strings.Contains(strings.Join(got, " "), "unclassified kept") {
		t.Fatalf("filtered logs: %q", got)
	}
}

type standaloneLogSink struct{ values []string }

func (sink *standaloneLogSink) OfferLogs(value otlp.LogsRequest) {
	for _, resource := range value.ResourceLogs {
		for _, scope := range resource.ScopeLogs {
			for _, record := range scope.LogRecords {
				sink.values = append(sink.values, record.Body.StringValue)
			}
		}
	}
}
func (*standaloneLogSink) OfferTraces(otlp.TracesRequest)        {}
func (*standaloneLogSink) OfferMetrics([]telemetry.MetricSample) {}

func TestStandaloneNoopAdvancesLogPosition(t *testing.T) {
	source := &fakeSource{current: map[string]string{
		"pay": line(1, "one") + line(2, "two"),
	}}
	shipper, _, _ := newTestShipper(10<<20, source, pod("shop", "pay", 0))
	shipper.transport = delivery.Noop{}
	sink := &standaloneLogSink{}
	shipper.SetExporter(sink)
	shipper.Cycle(t.Context())
	shipper.Cycle(t.Context())
	if !slices.Equal(sink.values, []string{"one", "two"}) {
		t.Fatalf("standalone log export duplicated lines: %q", sink.values)
	}
}

func TestUndeliveredLinesAreReadAgainAndRejectedOnesAreNot(t *testing.T) {
	source := &fakeSource{current: map[string]string{"pay": line(1, "one")}}
	shipper, transport, _ := newTestShipper(1<<20, source, pod("shop", "pay", 0))
	transport.result = delivery.Retry
	if !shipper.Cycle(t.Context()).Postponed {
		t.Error("the cycle was not reported as postponed")
	}
	transport.result = delivery.Delivered
	shipper.Cycle(t.Context())
	if got := transport.bodies(); !slices.Equal(got, []string{"one"}) {
		t.Errorf("got %q", got)
	}
	source.current["pay"] += line(2, "poison")
	transport.result = delivery.Rejected
	shipper.Cycle(t.Context())
	source.current["pay"] += line(3, "next")
	transport.result = delivery.Delivered
	shipper.Cycle(t.Context())
	if got := transport.bodies(); !slices.Equal(got, []string{"one", "next"}) {
		t.Errorf("got %q", got)
	}
}

func TestTheEndOfACrashedRunGoesFirst(t *testing.T) {
	source := &fakeSource{current: map[string]string{"pay": line(1, "serving")}}
	shipper, transport, pods := newTestShipper(1<<20, source, pod("shop", "pay", 0))
	shipper.Cycle(t.Context())
	source.previous = map[string]string{"pay": line(1, "serving") + line(2, "panic: out of memory")}
	source.current["pay"] = line(3, "started")
	pods.Set([]inventory.Pod{pod("shop", "pay", 1)})
	shipper.Cycle(t.Context())
	shipper.Cycle(t.Context())
	if got := transport.bodies(); !slices.Equal(got, []string{"serving", "panic: out of memory", "started"}) {
		t.Errorf("got %q", got)
	}
}

func TestASmallBudgetReachesEveryContainerInTurn(t *testing.T) {
	source := &fakeSource{current: map[string]string{"a": line(1, "a"), "b": line(1, "b"), "c": line(1, "c")}}
	shipper, transport, _ := newTestShipper(1, source, pod("shop", "a", 0), pod("shop", "b", 0), pod("shop", "c", 0))
	for range 3 {
		if !shipper.Cycle(t.Context()).Postponed {
			t.Error("not reported as postponed")
		}
	}
	if got := transport.bodies(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Errorf("got %q", got)
	}
}

func TestALongLogIsReadInPartsWithoutLosingLines(t *testing.T) {
	var text strings.Builder
	const lines = 900
	for index := range lines {
		at := start.Add(time.Duration(index) * 100 * time.Millisecond).Format(time.RFC3339Nano)
		fmt.Fprintf(&text, "%s %04d %s\n", at, index, strings.Repeat("x", 1_000))
	}
	source := &fakeSource{current: map[string]string{"pay": text.String()}}
	shipper, transport, _ := newTestShipper(1<<20, source, pod("shop", "pay", 0))
	for range 6 {
		shipper.Cycle(t.Context())
	}
	seen := map[string]bool{}
	for _, item := range transport.sent {
		seen[item.Body[:4]] = true
	}
	if len(seen) != lines || len(transport.sent) != lines {
		t.Errorf("%d records, %d distinct, want %d", len(transport.sent), len(seen), lines)
	}
}

func TestAContainerTooFarBehindJumpsForward(t *testing.T) {
	long := strings.Repeat("x", 1_000)
	var text strings.Builder
	for index := range 400 {
		text.WriteString(start.Add(time.Duration(index)*time.Millisecond).Format(time.RFC3339Nano) + " " + long + "\n")
	}
	source := &fakeSource{current: map[string]string{"pay": text.String()}}
	shipper, _, _ := newTestShipper(1<<20, source, pod("shop", "pay", 0))
	shipper.Cycle(t.Context())
	shipper.now = func() time.Time { return start.Add(time.Hour) }
	if got := shipper.Cycle(t.Context()).Gaps; got != 1 {
		t.Errorf("%d gaps", got)
	}
	if got := shipper.Cycle(t.Context()).Gaps; got != 0 { // quiet, not behind
		t.Errorf("%d gaps after catching up", got)
	}
}

func TestAnUnreadableLogIsCounted(t *testing.T) {
	source := &fakeSource{err: &kube.Error{Resource: "pods/log", Reason: "http_403"}}
	shipper, transport, _ := newTestShipper(1<<20, source, pod("shop", "pay", 0))
	if got := shipper.Cycle(t.Context()); got.Failed != 1 || got.Forbidden != 1 || len(transport.sent) != 0 {
		t.Errorf("got %+v", got)
	}
}

func TestRunStops(t *testing.T) {
	cycleContext, cancel := context.WithCancel(t.Context())
	source := &fakeSource{current: map[string]string{"pay": line(1, "one")}}
	shipper, _, _ := newTestShipper(1<<20, source, pod("shop", "pay", 0))
	cycles := 0
	shipper.now = func() time.Time {
		if cycles++; cycles == 2 {
			cancel()
		}
		return start
	}
	shipper.Run(cycleContext, 10*time.Millisecond)
	if cycles != 2 {
		t.Errorf("%d cycles", cycles)
	}
}

func TestParseJoinsStackTracesAndFindsLevels(t *testing.T) {
	data := line(1, "java.lang.IllegalStateException: boom") + line(2, "\tat shop.Pay.run(Pay.java:10)") +
		line(3, "Caused by: java.io.IOException") + line(4, `{"level":"warn","msg":"slow"}`) +
		line(5, `ts=1 level=error msg=x`) + line(6, `{"severity":30}`) + line(7, "plain") + "garbage\n"
	got := parse([]byte(data), start, false)
	if len(got.records) != 5 || got.malformed != 1 || !got.last.Equal(start.Add(7*time.Second)) {
		t.Fatalf("got %+v", got)
	}
	if want := "java.lang.IllegalStateException: boom\n\tat shop.Pay.run(Pay.java:10)\nCaused by: java.io.IOException"; got.records[0].Body.StringValue != want {
		t.Errorf("got %q", got.records[0].Body.StringValue)
	}
	var levels []string
	for _, record := range got.records {
		levels = append(levels, record.SeverityText)
	}
	if !slices.Equal(levels, []string{"", "warn", "error", "", ""}) {
		t.Errorf("got %q", levels)
	}
}

func TestSecurityLogTextIsMaskedAndBounded(t *testing.T) {
	data := line(1, "\x1b[31mlogin\x1b[0m password=hunter2 for alice@example.com") +
		line(2, "-----BEGIN RSA PRIVATE KEY-----") + line(3, "hunter2hunter2") + line(4, "-----END RSA PRIVATE KEY-----") +
		line(5, "<script>alert(1)</script>\x00\u202e") + line(6, strings.Repeat("é", 100_000)) +
		line(7, "key AKIAABCDEFGHIJKLMNOP")
	got := parse([]byte(data), start, false)
	var all strings.Builder
	for _, record := range got.records {
		if len(record.Body.StringValue) > maxRecordBytes {
			t.Errorf("a record of %d bytes", len(record.Body.StringValue))
		}
		all.WriteString(record.Body.StringValue + "\n")
	}
	for _, secret := range []string{"hunter2", "alice", "AKIA", "\x1b", "[31m", "\x00", "\u202e"} {
		if strings.Contains(all.String(), secret) {
			t.Errorf("%q was kept", secret)
		}
	}
	if !strings.Contains(all.String(), "login") || len(got.records) != 5 {
		t.Errorf("%d records: %.200q", len(got.records), all.String())
	}
}

func TestSecurityALineLongerThanTheLimitDoesNotBlockTheContainer(t *testing.T) {
	source := &fakeSource{current: map[string]string{
		"pay": line(1, strings.Repeat("x", 2*maxContainerBytes)) + line(3, "after"),
	}}
	shipper, transport, _ := newTestShipper(10<<20, source, pod("shop", "pay", 0))
	for range 4 {
		shipper.Cycle(t.Context())
	}
	if got := transport.bodies(); len(got) == 0 || got[len(got)-1] != "after" {
		t.Errorf("the container is blocked: %d records", len(got))
	}
}

func FuzzParse(f *testing.F) {
	f.Add([]byte(line(1, "a")), true)
	f.Fuzz(func(t *testing.T, data []byte, cut bool) {
		for _, record := range parse(data, start, cut).records {
			if len(record.Body.StringValue) > maxRecordBytes {
				t.Fatal("unbounded record")
			}
		}
	})
}

func TestSecurityDestinationGetsCleanedLogsAfterCentralAcceptance(t *testing.T) {
	source := &fakeSource{current: map[string]string{"pay": line(1, `{"level":"ERROR","password":"hunter2"}`)}}
	shipper, central, _ := newTestShipper(10<<20, source, pod("shop", "pay", 0))
	body := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		value, _ := io.ReadAll(request.Body)
		body <- value
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	destination, err := export.New(config.Export{Destinations: [3][]config.Destination{{{URL: server.URL}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	shipper.SetExporter(destination)
	shipper.Cycle(t.Context())
	defer destination.Close()
	if len(central.sent) != 1 {
		t.Fatalf("central records=%d", len(central.sent))
	}
	select {
	case value := <-body:
		if bytes.Contains(value, []byte("hunter2")) {
			t.Fatal("destination received an unmasked password")
		}
	case <-time.After(time.Second):
		t.Fatal("destination was not offered")
	}
}

func TestSecurityStandaloneExportGetsCleanedLogs(t *testing.T) {
	source := &fakeSource{current: map[string]string{"pay": line(1, `{"password":"hunter2"}`)}}
	shipper, _, _ := newTestShipper(10<<20, source, pod("shop", "pay", 0))
	shipper.transport = delivery.Noop{}
	body := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		value, _ := io.ReadAll(request.Body)
		body <- value
	}))
	defer server.Close()
	destination, err := export.New(config.Export{Destinations: [3][]config.Destination{{{URL: server.URL}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer destination.Close()
	shipper.SetExporter(destination)
	shipper.Cycle(t.Context())
	select {
	case value := <-body:
		if bytes.Contains(value, []byte("hunter2")) {
			t.Fatal("standalone destination received an unmasked password")
		}
	case <-time.After(time.Second):
		t.Fatal("standalone destination was not offered")
	}
}
