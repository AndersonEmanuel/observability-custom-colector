package traces

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

type fakeSubmitter struct {
	mutex    sync.Mutex
	err      error
	block    chan struct{}
	requests []otlp.TracesRequest
}

func (submitter *fakeSubmitter) SubmitTraces(requestContext context.Context, value otlp.TracesRequest) error {
	if submitter.block != nil {
		select {
		case <-submitter.block:
		case <-requestContext.Done():
			return requestContext.Err()
		}
	}
	submitter.mutex.Lock()
	defer submitter.mutex.Unlock()
	submitter.requests = append(submitter.requests, value)
	return submitter.err
}

func (submitter *fakeSubmitter) received() []otlp.TracesRequest {
	submitter.mutex.Lock()
	defer submitter.mutex.Unlock()
	return append([]otlp.TracesRequest(nil), submitter.requests...)
}

type fakeSink struct {
	mutex  sync.Mutex
	traces []otlp.TracesRequest
}

func (sink *fakeSink) OfferLogs(otlp.LogsRequest)            {}
func (sink *fakeSink) OfferMetrics([]telemetry.MetricSample) {}
func (sink *fakeSink) OfferTraces(value otlp.TracesRequest) {
	sink.mutex.Lock()
	defer sink.mutex.Unlock()
	sink.traces = append(sink.traces, value)
}

// fakeSubmittingSink is an exporter that confirms admission, as export.Exporter will.
type fakeSubmittingSink struct {
	fakeSink
	fakeSubmitter
}

func standaloneServer(t *testing.T, settings config.TracesReceiver) (*Server, *fakeSubmitter) {
	t.Helper()
	server, _ := newTestServer(t)
	server.transport = delivery.Noop{}
	if err := server.Configure(settings); err != nil {
		t.Fatal(err)
	}
	submitter := &fakeSubmitter{}
	server.SetSubmitter(submitter)
	return server, submitter
}

func grpcFrame(message []byte, compressed bool) []byte {
	flag := byte(0)
	if compressed {
		flag = 1
	}
	frame := binary.BigEndian.AppendUint32([]byte{flag}, uint32(len(message)))
	return append(frame, message...)
}

func grpcRequest(t *testing.T, message []byte, encoding string) *http.Request {
	t.Helper()
	body := grpcFrame(message, false)
	if encoding == "gzip" {
		body = grpcFrame(zip(t, message), true)
	}
	request := httptest.NewRequest(http.MethodPost, grpcExportPath, bytes.NewReader(body))
	request.RemoteAddr = "10.0.0.1:5000"
	request.Header.Set("Content-Type", "application/grpc")
	if encoding != "" {
		request.Header.Set("grpc-encoding", encoding)
	}
	return request
}

// spansOf builds a protobuf request with one resource per service, count spans each.
func spansOf(t *testing.T, count int, services ...string) []byte {
	t.Helper()
	var resources [][]byte
	for _, service := range services {
		var spans [][]byte
		for index := range count {
			id := fmt.Sprintf("%016x", index+1)
			spans = append(spans, bytesField(2, bytesField(1, rawHex(t, traceID)), bytesField(2, rawHex(t, id)),
				text(5, service), fixed64(7, 1), fixed64(8, 2)))
		}
		resources = append(resources, bytesField(1,
			bytesField(1, attribute(1, "service.name", text(1, service))),
			bytesField(2, spans...)))
	}
	return bytes.Join(resources, nil)
}

func serviceOf(resource otlp.ResourceSpans) string {
	for _, attribute := range resource.Resource.Attributes {
		if attribute.Key == "service.name" {
			return attribute.Value.StringValue
		}
	}
	return ""
}

func TestStandaloneAnswersOnlyAfterAdmission(t *testing.T) {
	server, submitter := standaloneServer(t, config.DefaultTracesReceiver())
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusOK || answer.Body.String() != "{}" {
		t.Fatalf("admitted: %d %s", answer.Code, answer.Body)
	}
	if requests := submitter.received(); len(requests) != 1 || serviceOf(requests[0].ResourceSpans[0]) != "payments" {
		t.Fatalf("submitted %+v", requests)
	}
	submitter.err = errors.New("queue full")
	answer := send(server, call{body: []byte(jsonRequest)})
	if answer.Code != http.StatusServiceUnavailable || answer.Header().Get("Retry-After") != retryAfter {
		t.Fatalf("refused admission answered %d", answer.Code)
	}
	if code, _ := server.exportGRPC(httptest.NewRecorder(), grpcRequest(t, protobufRequest(t), "")); code != grpcUnavailable {
		t.Fatalf("gRPC refused admission answered %s", code)
	}
	server.submitter = nil
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusInternalServerError {
		t.Fatalf("no destination answered %d", answer.Code)
	}
	if code, _ := server.exportGRPC(httptest.NewRecorder(), grpcRequest(t, protobufRequest(t), "")); code != grpcInternal {
		t.Fatalf("gRPC without destination answered %s", code)
	}
}

func TestExporterThatConfirmsAdmissionIsUsedForStandalone(t *testing.T) {
	server, _ := newTestServer(t)
	server.transport = delivery.Noop{}
	exporter := &fakeSubmittingSink{}
	exporter.fakeSubmitter.err = errors.New("disk full")
	server.SetExporter(exporter)
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d", answer.Code)
	}
	if len(exporter.fakeSink.traces) != 0 || len(exporter.fakeSubmitter.received()) != 1 {
		t.Fatal("standalone used the unconfirmed offer")
	}
}

func TestCentralModeOffersExportOnlyAfterCentralAccepted(t *testing.T) {
	server, transport := newTestServer(t)
	sink := &fakeSink{}
	server.SetExporter(sink)
	transport.result = delivery.Retry
	send(server, call{body: []byte(jsonRequest)})
	transport.result = delivery.Rejected
	send(server, call{body: []byte(jsonRequest)})
	if len(sink.traces) != 0 {
		t.Fatal("refused spans were offered")
	}
	transport.result = delivery.Delivered
	send(server, call{body: []byte(jsonRequest)})
	if len(sink.traces) != 1 {
		t.Fatalf("offered %d", len(sink.traces))
	}
}

func TestSecurityResourceGroupsNeverMixServices(t *testing.T) {
	settings := config.DefaultTracesReceiver()
	settings.MaxResourceGroups = 2
	server, submitter := standaloneServer(t, settings)
	body := spansOf(t, 2, "alpha", "beta", "gamma", "alpha")
	answer := send(server, call{media: "application/x-protobuf", body: body})
	if answer.Code != http.StatusOK || !bytes.Equal(answer.Body.Bytes(), protobufResponse(2)) {
		t.Fatalf("got %d %x", answer.Code, answer.Body.Bytes())
	}
	request := submitter.received()[0]
	if len(request.ResourceSpans) != 2 {
		t.Fatalf("resources %d", len(request.ResourceSpans))
	}
	for _, resource := range request.ResourceSpans {
		for _, span := range resource.ScopeSpans[0].Spans {
			if span.Name != serviceOf(resource) {
				t.Fatalf("span of %s under %s", span.Name, serviceOf(resource))
			}
		}
	}
	if serviceOf(request.ResourceSpans[0]) != "alpha" || len(request.ResourceSpans[0].ScopeSpans[0].Spans) != 4 {
		t.Fatal("the revisited first group did not keep its spans")
	}
	jsonBody := `{"resourceSpans":[` + strings.Repeat(`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"x"}}]},`+
		`"scopeSpans":[{"spans":[{"traceId":"`+traceID+`","spanId":"`+spanID+`","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]},`, 1) +
		`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"y"}}]},"scopeSpans":[{"spans":[{"traceId":"` + traceID +
		`","spanId":"` + spanID + `","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}]},` +
		`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"z"}}]},"scopeSpans":[{"spans":[{"traceId":"` + traceID +
		`","spanId":"` + spanID + `","startTimeUnixNano":"1","endTimeUnixNano":"2"},{"traceId":"0"}]}]}]}`
	answer = send(server, call{body: []byte(jsonBody)})
	if answer.Code != http.StatusOK || answer.Body.String() != string(jsonResponse(2)) ||
		!strings.Contains(answer.Body.String(), `"rejectedSpans":"2"`) {
		t.Fatalf("json partial success: %d %s", answer.Code, answer.Body)
	}
	if code, response := server.exportGRPC(httptest.NewRecorder(), grpcRequest(t, body, "")); code != grpcOK || !bytes.Equal(response, protobufResponse(2)) {
		t.Fatalf("gRPC partial success: %s %x", code, response)
	}
}

func TestLargeRequestsAreAcceptedWithinTheConfiguredLimits(t *testing.T) {
	server, submitter := standaloneServer(t, config.DefaultTracesReceiver())
	body := spansOf(t, 2_001, "big")
	if answer := send(server, call{media: "application/x-protobuf", body: body}); answer.Code != http.StatusOK {
		t.Fatalf("2001 spans: %d", answer.Code)
	}
	if spans := len(submitter.received()[0].ResourceSpans[0].ScopeSpans[0].Spans); spans != 2_001 {
		t.Fatalf("kept %d", spans)
	}
	settings := config.DefaultTracesReceiver()
	settings.MaxSpansPerRequest = 10
	settings.MaxPendingSpans = 10
	server, _ = standaloneServer(t, settings)
	if answer := send(server, call{media: "application/x-protobuf", body: spansOf(t, 11, "big")}); answer.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("over the span limit: %d", answer.Code)
	}
	if code, _ := server.exportGRPC(httptest.NewRecorder(), grpcRequest(t, spansOf(t, 11, "big"), "")); code != grpcResourceExhausted {
		t.Fatalf("gRPC over the span limit: %s", code)
	}
	jsonBody := `{"resourceSpans":[{"scopeSpans":[{"spans":[` + strings.TrimSuffix(strings.Repeat(`{},`, 11), ",") + `]}]}]}`
	if answer := send(server, call{body: []byte(jsonBody)}); answer.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("JSON over the span limit: %d", answer.Code)
	}
	server.pending.Store(5)
	if answer := send(server, call{media: "application/x-protobuf", body: spansOf(t, 6, "big")}); answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("over the pending budget: %d", answer.Code)
	}
	if server.pending.Load() != 5 {
		t.Fatal("pending budget leaked")
	}
}

func TestSecurityHTTPEncodingsAndDecompressionBombs(t *testing.T) {
	deflate := func(data []byte) []byte {
		var out bytes.Buffer
		writer := zlib.NewWriter(&out)
		_, _ = writer.Write(data)
		_ = writer.Close()
		return out.Bytes()
	}
	settings := config.DefaultTracesReceiver()
	settings.HTTPMaxRequestBodySize = 1 << 20
	server, _ := standaloneServer(t, settings)
	for name, testCase := range map[string]struct {
		call call
		want int
	}{
		"zlib":       {call{encoding: "zlib", body: deflate([]byte(jsonRequest))}, http.StatusOK},
		"deflate":    {call{encoding: "deflate", body: deflate([]byte(jsonRequest))}, http.StatusOK},
		"identity":   {call{encoding: "identity", body: []byte(jsonRequest)}, http.StatusOK},
		"bad zlib":   {call{encoding: "zlib", body: []byte("nope")}, http.StatusBadRequest},
		"zlib bomb":  {call{encoding: "deflate", body: deflate(make([]byte, 64<<20))}, http.StatusRequestEntityTooLarge},
		"gzip bomb":  {call{encoding: "gzip", body: zip(t, make([]byte, 64<<20))}, http.StatusRequestEntityTooLarge},
		"zstd":       {call{encoding: "zstd", body: []byte(jsonRequest)}, http.StatusUnsupportedMediaType},
		"too large":  {call{body: make([]byte, 1<<20+1)}, http.StatusRequestEntityTooLarge},
		"deep spans": {call{body: []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":"x"}]}]}]}`)}, http.StatusBadRequest},
	} {
		if got := send(server, testCase.call); got.Code != testCase.want {
			t.Errorf("%s: got %d, want %d", name, got.Code, testCase.want)
		}
	}
	settings.HTTPCompressionAlgorithms = []string{"identity"}
	server, _ = standaloneServer(t, settings)
	if got := send(server, call{encoding: "gzip", body: zip(t, []byte(jsonRequest))}); got.Code != http.StatusUnsupportedMediaType {
		t.Errorf("an encoding left out of the settings: %d", got.Code)
	}
}

func TestSecurityGRPCGzipAndDecompressionBombs(t *testing.T) {
	settings := config.DefaultTracesReceiver()
	settings.GRPCMaxReceiveMessageSize = 64 << 10
	server, submitter := standaloneServer(t, settings)
	if code, _ := server.exportGRPC(httptest.NewRecorder(), grpcRequest(t, protobufRequest(t), "gzip")); code != grpcOK || len(submitter.received()) != 1 {
		t.Fatalf("gzip: %s", code)
	}
	bomb := grpcRequest(t, make([]byte, 32<<20), "gzip")
	if code, _ := server.exportGRPC(httptest.NewRecorder(), bomb); code != grpcResourceExhausted {
		t.Fatalf("bomb: %s", code)
	}
	for name, testCase := range map[string]struct {
		body     []byte
		encoding string
		want     string
	}{
		"no encoding":    {grpcFrame(zip(t, protobufRequest(t)), true), "", grpcInternal},
		"unknown":        {grpcFrame(protobufRequest(t), false), "snappy", grpcUnimplemented},
		"bad gzip":       {grpcFrame([]byte("nope"), true), "gzip", grpcInvalidArgument},
		"cut gzip":       {grpcFrame(zip(t, protobufRequest(t))[:20], true), "gzip", grpcInvalidArgument},
		"wire too large": {grpcFrame(make([]byte, 64<<10+1), false), "", grpcResourceExhausted},
		"identity":       {grpcFrame(protobufRequest(t), false), "identity", grpcOK},
	} {
		request := grpcRequest(t, nil, "")
		request.Body = io.NopCloser(bytes.NewReader(testCase.body))
		if testCase.encoding != "" {
			request.Header.Set("grpc-encoding", testCase.encoding)
		}
		if code, _ := server.exportGRPC(httptest.NewRecorder(), request); code != testCase.want {
			t.Errorf("%s: got %s, want %s", name, code, testCase.want)
		}
	}
	answer := httptest.NewRecorder()
	server.ServeGRPC(answer, grpcRequest(t, protobufRequest(t), "gzip"))
	if answer.Header().Get("grpc-accept-encoding") != "gzip" || answer.Result().Trailer.Get("grpc-status") != grpcOK {
		t.Fatalf("headers=%v trailers=%v", answer.Header(), answer.Result().Trailer)
	}
}

func TestGRPCTimeoutHeader(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"5S": 5 * time.Second, "200m": 200 * time.Millisecond, "1H": time.Hour, "3M": 3 * time.Minute,
		"7u": 7 * time.Microsecond, "9n": 9, "": 0, "S": 0, "0S": 0, "123456789S": 0, "5x": 0, "-5S": 0,
	} {
		got, ok := grpcTimeout(value)
		if got != want || ok != (want != 0) {
			t.Errorf("%q: got %s %v", value, got, ok)
		}
	}
	server, submitter := standaloneServer(t, config.DefaultTracesReceiver())
	submitter.block = make(chan struct{})
	request := grpcRequest(t, protobufRequest(t), "")
	request.Header.Set("grpc-timeout", "20m")
	if code, _ := server.exportGRPC(httptest.NewRecorder(), request); code != grpcUnavailable {
		t.Fatalf("deadline: %s", code)
	}
}

func TestMemoryLimiterRefusesAboveTheSoftLimit(t *testing.T) {
	settings := config.DefaultTracesReceiver()
	settings.MemoryLimiter.Limit, settings.MemoryLimiter.SpikeLimit = 100<<20, 20<<20
	server, _ := standaloneServer(t, settings)
	heap := uint64(90 << 20)
	collections := 0
	now := time.Unix(1000, 0)
	limiter := server.limiter
	limiter.readHeap = func() uint64 { return heap }
	limiter.collect = func() { collections++ }
	limiter.now = func() time.Time { return now }
	limiter.check()
	if !limiter.refusing.Load() || collections != 1 || limiter.softInterval != 20*time.Second {
		t.Fatalf("soft: refusing=%v collections=%d interval=%s", limiter.refusing.Load(), collections, limiter.softInterval)
	}
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("HTTP while over the limit: %d", answer.Code)
	}
	if code, _ := server.exportGRPC(httptest.NewRecorder(), grpcRequest(t, protobufRequest(t), "")); code != grpcUnavailable {
		t.Fatalf("gRPC while over the limit: %s", code)
	}
	now = now.Add(5 * time.Second)
	limiter.check()
	if collections != 1 {
		t.Fatal("collected before the soft interval")
	}
	now = now.Add(time.Minute)
	limiter.check()
	if collections != 2 || limiter.softInterval != 30*time.Second {
		t.Fatalf("soft backoff: collections=%d interval=%s", collections, limiter.softInterval)
	}
	heap = 200 << 20
	limiter.check()
	limiter.check()
	if collections != 3 || limiter.hardInterval != time.Second {
		t.Fatalf("hard: collections=%d interval=%s", collections, limiter.hardInterval)
	}
	limiter.collect = func() { collections++; heap = 10 << 20 }
	now = now.Add(time.Second)
	limiter.check()
	if limiter.refusing.Load() || limiter.hardInterval != 0 {
		t.Fatal("did not recover after an effective collection")
	}
	heap = 10 << 20
	limiter.check()
	if limiter.refusing.Load() {
		t.Fatal("refusing under the soft limit")
	}
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusOK {
		t.Fatalf("after recovery: %d", answer.Code)
	}
	if heapInUse() == 0 {
		t.Fatal("the heap sample is empty")
	}
	stopping, cancel := context.WithCancel(t.Context())
	cancel()
	limiter.run(stopping)
}

func TestMemoryLimiterPercentageNeedsAContainerLimit(t *testing.T) {
	directory := t.TempDir()
	unlimited, limited := filepath.Join(directory, "max"), filepath.Join(directory, "limit")
	if err := os.WriteFile(unlimited, []byte("max\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(limited, []byte("1048576000\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	saved := containerMemoryFiles
	t.Cleanup(func() { containerMemoryFiles = saved })
	settings := config.DefaultTracesReceiver().MemoryLimiter
	settings.LimitPercentage, settings.SpikeLimitPercentage = 80, 20
	containerMemoryFiles = []string{filepath.Join(directory, "missing"), unlimited}
	if _, err := newMemoryLimiter(settings); err == nil || !strings.Contains(err.Error(), "COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE") {
		t.Fatalf("no container limit: %v", err)
	}
	containerMemoryFiles = []string{unlimited, limited}
	limiter, err := newMemoryLimiter(settings)
	if err != nil || limiter.hardLimit != 838860800 || limiter.softLimit != 629145600 {
		t.Fatalf("limits: %+v %v", limiter, err)
	}
	if limiter, err := newMemoryLimiter(config.DefaultTracesReceiver().MemoryLimiter); limiter != nil || err != nil {
		t.Fatal("a limiter without limits")
	}
	server, _ := newTestServer(t)
	receiver := config.DefaultTracesReceiver()
	receiver.MemoryLimiter = settings
	containerMemoryFiles = nil
	if err := server.Configure(receiver); err == nil {
		t.Fatal("configured a percentage without a container limit")
	}
}

func recordingDeliver() (func(context.Context, otlp.TracesRequest) error, func() []otlp.TracesRequest, *error) {
	var mutex sync.Mutex
	var delivered []otlp.TracesRequest
	var failure error
	return func(_ context.Context, request otlp.TracesRequest) error {
			mutex.Lock()
			defer mutex.Unlock()
			delivered = append(delivered, request)
			return failure
		}, func() []otlp.TracesRequest {
			mutex.Lock()
			defer mutex.Unlock()
			return append([]otlp.TracesRequest(nil), delivered...)
		}, &failure
}

func resourceRequest(service string, spans int) otlp.TracesRequest {
	list := make([]otlp.Span, spans)
	for index := range list {
		list[index].Name = service
	}
	return otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{
		Resource:   otlp.Resource{Attributes: []otlp.Attribute{otlp.String("service.name", service)}},
		ScopeSpans: []otlp.ScopeSpans{{Spans: list}},
	}}}
}

func countSpans(request otlp.TracesRequest) int {
	total := 0
	for _, resource := range request.ResourceSpans {
		for _, scope := range resource.ScopeSpans {
			total += len(scope.Spans)
		}
	}
	return total
}

func TestBatcherCombinesRequestsAndSplitsAtTheMaximum(t *testing.T) {
	deliver, delivered, _ := recordingDeliver()
	pendingBatch := newBatcher(config.TracesBatch{Enabled: true, SendBatchSize: 10, SendBatchMaxSize: 15, Timeout: time.Hour}, deliver)
	go pendingBatch.run()
	defer pendingBatch.stop()
	released := make(chan string, 4)
	var waiting sync.WaitGroup
	for _, item := range []struct {
		service string
		spans   int
	}{{"alpha", 4}, {"beta", 4}, {"alpha", 12}} {
		waiting.Go(func() {
			err := pendingBatch.submit(t.Context(), resourceRequest(item.service, item.spans), item.spans, func() { released <- item.service })
			if err != nil {
				t.Errorf("%s: %v", item.service, err)
			}
		})
		time.Sleep(20 * time.Millisecond) // keep the order of arrival
	}
	pendingBatch.stop()
	waiting.Wait()
	batches := delivered()
	if len(batches) != 2 || countSpans(batches[0]) != 15 || countSpans(batches[1]) != 5 || len(released) != 3 {
		t.Fatalf("batches=%d released=%d", len(batches), len(released))
	}
	for _, batch := range batches {
		seen := map[string]bool{}
		for _, resource := range batch.ResourceSpans {
			if seen[serviceOf(resource)] {
				t.Fatal("one resource appears twice in a batch")
			}
			seen[serviceOf(resource)] = true
			for _, span := range resource.ScopeSpans[0].Spans {
				if span.Name != serviceOf(resource) {
					t.Fatal("a span moved to another resource")
				}
			}
		}
	}
	if err := pendingBatch.submit(t.Context(), resourceRequest("late", 1), 1, func() { released <- "late" }); !errors.Is(err, errRetry) || len(released) != 4 {
		t.Fatalf("after stop: %v", err)
	}
}

func TestBatcherTimeoutFailureAndCancellation(t *testing.T) {
	deliver, delivered, failure := recordingDeliver()
	pendingBatch := newBatcher(config.TracesBatch{Enabled: true, SendBatchSize: 1000, Timeout: 30 * time.Millisecond}, deliver)
	go pendingBatch.run()
	defer pendingBatch.stop()
	*failure = errRejected
	var waiting sync.WaitGroup
	for range 3 {
		waiting.Go(func() {
			if err := pendingBatch.submit(t.Context(), resourceRequest("alpha", 2), 2, func() {}); !errors.Is(err, errRejected) {
				t.Errorf("got %v", err)
			}
		})
	}
	waiting.Wait()
	if batches := delivered(); len(batches) != 1 || countSpans(batches[0]) != 6 {
		t.Fatalf("timeout batches=%d", len(batches))
	}
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if err := pendingBatch.submit(ended, resourceRequest("alpha", 1), 1, func() {}); !errors.Is(err, errRetry) {
		t.Fatalf("ended context: %v", err)
	}
	immediate := newBatcher(config.TracesBatch{Enabled: true, SendBatchSize: 1000}, deliver)
	go immediate.run()
	if err := immediate.submit(t.Context(), resourceRequest("beta", 1), 1, func() {}); !errors.Is(err, errRejected) {
		t.Fatalf("zero timeout: %v", err)
	}
	immediate.stop()
	immediate.stop()
}

func TestSplitResourcesKeepsEachSpanWithItsResource(t *testing.T) {
	request := resourceRequest("alpha", 3)
	request.ResourceSpans = append(request.ResourceSpans, resourceRequest("beta", 3).ResourceSpans...)
	request.ResourceSpans[1].ScopeSpans = append(request.ResourceSpans[1].ScopeSpans, otlp.ScopeSpans{Spans: []otlp.Span{{Name: "beta"}}})
	head, tail := splitResources(request.ResourceSpans, 5)
	if countSpans(otlp.TracesRequest{ResourceSpans: head}) != 5 || countSpans(otlp.TracesRequest{ResourceSpans: tail}) != 2 ||
		serviceOf(head[1]) != "beta" || serviceOf(tail[0]) != "beta" {
		t.Fatalf("head=%+v tail=%+v", head, tail)
	}
	head, tail = splitResources(request.ResourceSpans, 3)
	if len(head) != 1 || len(tail) != 1 || countSpans(otlp.TracesRequest{ResourceSpans: tail}) != 4 {
		t.Fatalf("at a resource boundary: head=%d tail=%d", len(head), len(tail))
	}
}

func TestRunWithBatchingCombinesConcurrentRequests(t *testing.T) {
	server, transport := newTestServer(t)
	server.pods.Set([]inventory.Pod{{Namespace: "shop", Name: "p", Workload: "p", Addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}})
	settings := config.DefaultTracesReceiver()
	settings.Batch = config.TracesBatch{Enabled: true, SendBatchSize: 2000, SendBatchMaxSize: 3000, Timeout: 300 * time.Millisecond}
	if err := server.Configure(settings); err != nil {
		t.Fatal(err)
	}
	shutdownContext, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.Run(shutdownContext) }()
	_, port, _ := strings.Cut(strings.TrimPrefix(server.Address(), "[::]"), ":")
	var waiting sync.WaitGroup
	for range 3 {
		waiting.Go(func() {
			answer, err := http.Post("http://127.0.0.1:"+port+otlp.TracesPath, "application/json", strings.NewReader(jsonRequest))
			if err != nil {
				t.Error(err)
				return
			}
			_ = answer.Body.Close()
			if answer.StatusCode != http.StatusOK {
				t.Errorf("status %d", answer.StatusCode)
			}
		})
	}
	waiting.Wait()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(transport.bodies) != 1 || strings.Count(transport.bodies[0], `"spanId"`) != 3 {
		t.Fatalf("central requests=%d", len(transport.bodies))
	}
	if server.batch.Load() != nil || server.pending.Load() != 0 {
		t.Fatal("the batcher was not stopped or leaked its budget")
	}
}

// testCertificate writes a self-signed certificate, valid for 127.0.0.1, and its key.
func testCertificate(t *testing.T, directory, name string) (certificatePath, keyPath string, pool *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certificatePath, keyPath = filepath.Join(directory, name+".crt"), filepath.Join(directory, name+".key")
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDER})
	if err := os.WriteFile(certificatePath, certificatePEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	pool = x509.NewCertPool()
	pool.AppendCertsFromPEM(certificatePEM)
	return certificatePath, keyPath, pool
}

func TestSecurityReceiverTLSAndClientCertificates(t *testing.T) {
	directory := t.TempDir()
	serverCertificate, serverKey, serverPool := testCertificate(t, directory, "server")
	clientCertificate, clientKey, _ := testCertificate(t, directory, "client")
	portListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcPort := portListener.Addr().(*net.TCPAddr).Port
	_ = portListener.Close()
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{{Namespace: "shop", Name: "p", Workload: "p", Addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}})
	transport := &fakeTransport{result: delivery.Delivered}
	server, err := ListenWithOptions(0, grpcPort, "", 10000, "prod-a", []string{"shop"}, pods, transport, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	settings := config.DefaultTracesReceiver()
	settings.HTTPTLS = config.ReceiverTLS{CertificatePath: serverCertificate, KeyPath: serverKey}
	settings.GRPCTLS = config.ReceiverTLS{CertificatePath: serverCertificate, KeyPath: serverKey, ClientCAPath: clientCertificate}
	settings.TLSMinimumVersion = "1.3"
	if err := server.Configure(settings); err != nil {
		t.Fatal(err)
	}
	shutdownContext, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.Run(shutdownContext) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	_, port, _ := strings.Cut(strings.TrimPrefix(server.Address(), "[::]"), ":")
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: serverPool, MinVersion: tls.VersionTLS13}}}
	answer, err := client.Post("https://127.0.0.1:"+port+otlp.TracesPath, "application/json", strings.NewReader(jsonRequest))
	if err != nil {
		t.Fatal(err)
	}
	_ = answer.Body.Close()
	if answer.StatusCode != http.StatusOK || answer.TLS == nil {
		t.Fatalf("HTTPS status %d", answer.StatusCode)
	}
	if _, err := http.Post("http://127.0.0.1:"+port+otlp.TracesPath, "application/json", strings.NewReader(jsonRequest)); err == nil {
		// net/http answers a clear-text request on a TLS port with a 400, never with spans accepted
		if len(transport.bodies) != 1 {
			t.Fatal("clear text was served on the TLS port")
		}
	}
	grpcURL := "https://127.0.0.1:" + strconv.Itoa(grpcPort) + grpcExportPath
	post := func(certificates []tls.Certificate) (*http.Response, error) {
		grpcClient := &http.Client{Transport: &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{
			RootCAs: serverPool, Certificates: certificates, MinVersion: tls.VersionTLS13,
		}}}
		request, err := http.NewRequest(http.MethodPost, grpcURL, bytes.NewReader(grpcFrame(protobufRequest(t), false)))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/grpc")
		return grpcClient.Do(request)
	}
	if response, err := post(nil); err == nil {
		_ = response.Body.Close()
		t.Fatal("gRPC accepted a client without certificate")
	}
	pair, err := tls.LoadX509KeyPair(clientCertificate, clientKey)
	if err != nil {
		t.Fatal(err)
	}
	response, err := post([]tls.Certificate{pair})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(response.Body)
	_ = response.Body.Close()
	if response.ProtoMajor != 2 || response.Trailer.Get("grpc-status") != grpcOK || len(transport.bodies) != 2 {
		t.Fatalf("mTLS gRPC: proto=%d trailers=%v bodies=%d", response.ProtoMajor, response.Trailer, len(transport.bodies))
	}
}

func TestSecurityCredentialsReloadAndBadFiles(t *testing.T) {
	directory := t.TempDir()
	certificatePath, keyPath, _ := testCertificate(t, directory, "first")
	server, _ := newTestServer(t)
	settings := config.DefaultTracesReceiver()
	settings.HTTPTLS = config.ReceiverTLS{CertificatePath: filepath.Join(directory, "missing"), KeyPath: keyPath}
	if err := server.Configure(settings); err == nil || !strings.Contains(err.Error(), "COLLECTOR_TRACES_HTTP_TLS_CERTIFICATE_FILE") ||
		strings.Contains(err.Error(), directory) {
		t.Fatalf("missing file: %v", err)
	}
	settings.HTTPTLS = config.ReceiverTLS{CertificatePath: certificatePath, KeyPath: keyPath, ClientCAPath: keyPath}
	if err := server.Configure(settings); err == nil {
		t.Fatal("a client CA file without certificates was accepted")
	}
	large := filepath.Join(directory, "large")
	if err := os.WriteFile(large, make([]byte, maxCredentialFile+1), 0o600); err != nil {
		t.Fatal(err)
	}
	settings.HTTPTLS = config.ReceiverTLS{CertificatePath: large, KeyPath: keyPath}
	if err := server.Configure(settings); err == nil {
		t.Fatal("an oversized certificate file was accepted")
	}
	failures := 0
	now := time.Unix(1000, 0)
	source := &credentials{files: config.ReceiverTLS{CertificatePath: certificatePath, KeyPath: keyPath}, interval: time.Minute,
		now: func() time.Time { return now }, failed: func() { failures++ }}
	if err := source.load(); err != nil {
		t.Fatal(err)
	}
	first, _ := source.current()
	testCertificate(t, directory, "first") // rotated in place
	if same, _ := source.current(); same != first {
		t.Fatal("reloaded before the interval")
	}
	now = now.Add(time.Minute)
	if rotated, _ := source.current(); rotated == first || failures != 0 {
		t.Fatal("did not reload after the interval")
	}
	kept, _ := source.current()
	if err := os.WriteFile(certificatePath, []byte("broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	if still, _ := source.current(); still != kept || failures != 1 {
		t.Fatal("a broken file replaced the loaded certificate")
	}
	settings.HTTPTLS = config.ReceiverTLS{CertificatePath: certificatePath, KeyPath: keyPath}
	server.reloadError.Store(true)
	server.log = slog.New(slog.DiscardHandler)
	stopping, cancel := context.WithCancel(t.Context())
	cancel()
	server.report(stopping)
}

func TestRunStopsEveryGoroutineAfterAnUnexpectedError(t *testing.T) {
	server, _ := newTestServer(t)
	settings := config.DefaultTracesReceiver()
	settings.Batch.Enabled = true
	settings.MemoryLimiter.Limit, settings.MemoryLimiter.SpikeLimit = 1<<40, 1<<20
	if err := server.Configure(settings); err != nil {
		t.Fatal(err)
	}
	if err := server.listener.Close(); err != nil {
		t.Fatal(err)
	}
	finished := make(chan error, 1)
	go func() { finished <- server.Run(t.Context()) }()
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("no error")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (answer *deadlineRecorder) SetReadDeadline(deadline time.Time) error {
	answer.deadline = deadline
	return nil
}

type slowFrame struct{ io.ReadCloser }

func (frame slowFrame) Read(buffer []byte) (int, error) {
	time.Sleep(15 * time.Millisecond)
	return frame.ReadCloser.Read(buffer)
}

func TestGRPCDeadlineIncludesFrameRead(t *testing.T) {
	server, submitter := standaloneServer(t, config.DefaultTracesReceiver())
	request := grpcRequest(t, protobufRequest(t), "")
	request.Header.Set("grpc-timeout", "5m")
	request.Body = slowFrame{request.Body}
	answer := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	server.ServeGRPC(answer, request)
	if answer.deadline.IsZero() || time.Now().Before(answer.deadline) {
		t.Fatal("missing or late read deadline")
	}
	if answer.Header().Get("grpc-status") != grpcUnavailable || len(submitter.received()) != 0 {
		t.Fatal("forwarded after the deadline")
	}
}

func TestSecurityCompressedTrailingData(t *testing.T) {
	settings := config.DefaultTracesReceiver()
	settings.HTTPMaxRequestBodySize = 1024
	server, _ := standaloneServer(t, settings)
	var compressed bytes.Buffer
	writer := zlib.NewWriter(&compressed)
	_, _ = writer.Write([]byte("{}"))
	_ = writer.Close()
	for _, length := range []int{1, 2048} {
		for _, unknown := range []bool{false, true} {
			request := httptest.NewRequest(http.MethodPost, otlp.TracesPath, bytes.NewReader(append(compressed.Bytes(), make([]byte, length)...)))
			request.Header.Set("Content-Encoding", "deflate")
			if unknown {
				request.ContentLength = -1
			}
			_, status := server.decodeHTTP(httptest.NewRecorder(), request, "application/json")
			want := http.StatusBadRequest
			if !unknown && request.ContentLength > int64(settings.HTTPMaxRequestBodySize) {
				want = http.StatusRequestEntityTooLarge
			}
			if status != want {
				t.Errorf("trailing %d, unknown %v: %d", length, unknown, status)
			}
		}
	}
}

func TestTraceShutdownCancelsActiveDelivery(t *testing.T) {
	server, submitter := standaloneServer(t, config.DefaultTracesReceiver())
	submitter.block = make(chan struct{})
	defer close(submitter.block)
	server.pods.Set([]inventory.Pod{{Namespace: "shop", Addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}})
	shutdown, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- server.Run(shutdown) }()
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(server.listener.Addr().(*net.TCPAddr).Port))
	client := http.Client{Timeout: 10 * time.Second}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		response, err := client.Post("http://"+address+otlp.TracesPath, "application/json", strings.NewReader(jsonRequest))
		if err == nil {
			_ = response.Body.Close()
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for server.pending.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("delivery did not start")
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	select {
	case err := <-done:
		if err != nil || server.pending.Load() != 0 {
			t.Fatalf("returned with pending delivery: %v", err)
		}
	case <-time.After(shutdownTimeout + 2*time.Second):
		t.Fatal("shutdown timed out")
	}
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("connection still active")
	}
}
