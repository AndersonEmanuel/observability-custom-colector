package traces

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

// The real exporter confirms admission, so SetExporter uses it for standalone requests.
var _ TraceSubmitter = (*export.Exporter)(nil)

func TestSecurityReceiverCountsMalformedParentAsARepair(t *testing.T) {
	server, submitter := standaloneServer(t, config.DefaultTracesReceiver())
	registry := selfmetrics.New("test")
	server.SetSelfMetrics(registry)
	body := strings.Replace(jsonRequest, "00f067aa0ba902b7", "0000000000000000", 1)
	if answer := send(server, call{body: []byte(body)}); answer.Code != http.StatusOK {
		t.Fatalf("receiver answered %d", answer.Code)
	}
	requests := submitter.received()
	if len(requests) != 1 {
		t.Fatalf("forwarded %d requests", len(requests))
	}
	spans := requests[0].ResourceSpans[0].ScopeSpans[0].Spans
	if len(spans) != 1 || spans[0].ParentSpanID != "" {
		t.Fatal("receiver did not forward a root span")
	}
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), "log_sentinel_collector_trace_spans_repaired_total{reason=\"invalid_parent\"} 1\n") {
		t.Fatal("parent repair was not counted")
	}
}

func traceExporter(t *testing.T) *export.Exporter {
	t.Helper()
	destination := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		writer.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(destination.Close)
	exporter, err := export.New(config.Export{Destinations: [3][]config.Destination{{}, {{URL: destination.URL,
		Timeout: time.Second, DeliveryOptions: config.DeliveryOptions{QueueBlockOnOverflow: true}}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(exporter.Close)
	return exporter
}

func TestStandaloneUsesSubmitTracesOfTheRealExporter(t *testing.T) {
	server, _ := newTestServer(t)
	server.transport = delivery.Noop{}
	exporter := traceExporter(t)
	server.SetExporter(exporter)
	if server.submitter == nil {
		t.Fatal("the exporter was not used to confirm admission")
	}
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusOK {
		t.Fatalf("admitted request answered %d", answer.Code)
	}
	exporter.Close()
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("a closed exporter answered %d: a failed admission was acknowledged", answer.Code)
	}
}

func TestStandaloneNeverAcknowledgesWithAnUnconfirmedOffer(t *testing.T) {
	server, _ := newTestServer(t)
	server.transport = delivery.Noop{}
	sink := &fakeSink{}
	server.SetExporter(sink)
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code == http.StatusOK {
		t.Fatal("an exporter that cannot confirm admission acknowledged the request")
	}
	if len(sink.traces) != 0 {
		t.Fatal("standalone used the unconfirmed offer")
	}
}

func TestRefusalsAndBatchesBecomeSelfMetrics(t *testing.T) {
	settings := config.DefaultTracesReceiver()
	settings.MaxPendingSpans = 1
	server, submitter := standaloneServer(t, settings)
	registry := selfmetrics.New("test")
	server.SetSelfMetrics(registry)
	send(server, call{from: "10.9.9.9:5000", body: []byte(jsonRequest)})          // unknown sender
	send(server, call{from: "10.0.0.2:5000", body: []byte(jsonRequest)})          // namespace not allowed
	send(server, call{body: []byte("{")})                                         // malformed
	send(server, call{media: "application/x-protobuf", body: spansOf(t, 3, "a")}) // over the pending budget
	server.settings.MaxPendingSpans = 1000
	submitter.err = io.ErrUnexpectedEOF
	send(server, call{body: []byte(jsonRequest)}) // not admitted
	server.countBatch("timeout", 4)
	server.countBatch("size", 0)
	values := map[string]float64{}
	for _, sample := range registry.Samples() {
		if sample.Name == "self_metrics_rejected_total" {
			t.Fatalf("%v self metric updates were refused", sample.Value)
		}
		key := sample.Name
		for _, label := range sample.Labels {
			key += " " + label.Value
		}
		values[key] = sample.Value
	}
	for _, reason := range []string{"unknown_sender", "namespace_not_allowed", "malformed", "pending_limit", "not_admitted"} {
		if values["trace_requests_refused_total "+reason] != 1 {
			t.Errorf("refused %s: %v", reason, values)
		}
	}
	if values["trace_batches_sent_total timeout"] != 1 || values["trace_batch_spans_total"] != 4 {
		t.Errorf("batches: %v", values)
	}
	for _, word := range []string{"busy", "memory_limit", "rejected", "request_failed"} {
		server.countRefusal(word)
	}
	for _, trigger := range []string{"size", "shutdown"} {
		server.countBatch(trigger, 1)
	}
	for _, sample := range registry.Samples() {
		if sample.Name == "self_metrics_rejected_total" {
			t.Fatal("a refusal reason or batch trigger is not registered")
		}
	}
}
