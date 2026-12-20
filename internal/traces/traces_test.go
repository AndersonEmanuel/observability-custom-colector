package traces

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

const (
	traceID = "0af7651916cd43dd8448eb211c80319c"
	spanID  = "b7ad6b7169203331"
)

// --- a protobuf writer for the tests

func tag(number, wire uint64) []byte { return binary.AppendUvarint(nil, number<<3|wire) }

func bytesField(number uint64, parts ...[]byte) []byte {
	body := bytes.Join(parts, nil)
	return append(binary.AppendUvarint(tag(number, wireBytes), uint64(len(body))), body...)
}

func text(number uint64, value string) []byte { return bytesField(number, []byte(value)) }

func varint(number, value uint64) []byte { return binary.AppendUvarint(tag(number, wireVarint), value) }

func fixed64(number, value uint64) []byte {
	return binary.LittleEndian.AppendUint64(tag(number, wireFixed64), value)
}

func attribute(number uint64, key string, value []byte) []byte {
	return bytesField(number, text(1, key), bytesField(2, value))
}

func rawHex(t *testing.T, value string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func protobufRequest(t *testing.T) []byte {
	t.Helper()
	span := bytesField(2,
		bytesField(1, rawHex(t, traceID)), bytesField(2, rawHex(t, spanID)), bytesField(4, rawHex(t, "00f067aa0ba902b7")),
		text(5, "GET /pay/7?token=hunter2"), varint(6, 2), fixed64(7, 1_000), fixed64(8, 5_000),
		attribute(9, "http.request.method", text(1, "GET")),
		attribute(9, "http.response.status_code", varint(3, 500)),
		attribute(9, "retry", varint(2, 1)),
		attribute(9, "ratio", fixed64(4, math.Float64bits(0.5))),
		attribute(9, "list", bytesField(5, text(1, "x"))),
		bytesField(11, fixed64(1, 2_000), text(2, "exception"),
			attribute(3, "exception.type", text(1, "IOError")),
			attribute(3, "exception.stacktrace", text(1, "at x"))),
		bytesField(13, []byte("link")), bytesField(15, text(2, "boom"), varint(3, 2)),
		append(tag(16, wireFixed32), 1, 0, 0, 0),
	)
	return bytesField(1, // the spans come before their resource, which is valid
		bytesField(2, span),
		bytesField(1, attribute(1, "service.name", text(1, "payments")),
			attribute(1, "k8s.namespace.name", text(1, "somebody-else"))),
	)
}

const jsonRequest = `{"resourceSpans":[{"resource":{"attributes":[
	{"key":"service.name","value":{"stringValue":"payments"}},
	{"key":"k8s.namespace.name","value":{"stringValue":"somebody-else"}}]},
	"scopeSpans":[{"spans":[{"traceId":"0AF7651916CD43DD8448EB211C80319C","spanId":"b7ad6b7169203331",
	"parentSpanId":"00f067aa0ba902b7","name":"GET /pay/7?token=hunter2","kind":2,
	"startTimeUnixNano":"1000","endTimeUnixNano":5000,
	"attributes":[{"key":"http.request.method","value":{"stringValue":"GET"}},
		{"key":"http.response.status_code","value":{"intValue":"500"}},
		{"key":"retry","value":{"boolValue":true}},{"key":"ratio","value":{"doubleValue":0.5}},
		{"key":"list","value":{"arrayValue":{}}}],
	"events":[{"name":"exception","attributes":[{"key":"exception.type","value":{"stringValue":"IOError"}}]}],
	"status":{"code":2,"message":"boom"}}]}]}]}`

type fakeTransport struct {
	result delivery.Result
	reason string
	bodies []string
}

func (transport *fakeTransport) Close() {}

func (transport *fakeTransport) Send(_ context.Context, body []byte) (delivery.Result, string) {
	transport.bodies = append(transport.bodies, string(body))
	return transport.result, transport.reason
}

func newTestServer(t *testing.T) (*Server, *fakeTransport) {
	t.Helper()
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{
		{Namespace: "shop", Name: "pay-1", Workload: "pay", WorkloadKind: "StatefulSet", Addresses: []netip.Addr{netip.MustParseAddr("10.0.0.1")}},
		{Namespace: "hr", Name: "hr-1", Workload: "hr", WorkloadKind: "Pod", Addresses: []netip.Addr{netip.MustParseAddr("10.0.0.2")}},
	})
	transport := &fakeTransport{result: delivery.Delivered}
	server, err := Listen(0, "prod-a", []string{"shop"}, pods, transport, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.listener.Close() })
	return server, transport
}

type call struct {
	method, path, from, media, encoding string
	body                                []byte
}

func send(server *Server, c call) *httptest.ResponseRecorder {
	request := httptest.NewRequest(orElse(c.method, http.MethodPost), orElse(c.path, otlp.TracesPath), bytes.NewReader(c.body))
	request.RemoteAddr = orElse(c.from, "10.0.0.1:5000")
	request.Header.Set("Content-Type", orElse(c.media, "application/json"))
	request.Header.Set("Content-Encoding", c.encoding)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	return recorder
}

func orElse(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func zip(t *testing.T, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	writer := gzip.NewWriter(&out)
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestBothEncodingsGiveTheSameSpansWithTheSendersIdentity(t *testing.T) {
	want := `{"resourceSpans":[{"resource":{"attributes":[` +
		`{"key":"k8s.cluster.name","value":{"stringValue":"prod-a"}},{"key":"k8s.namespace.name","value":{"stringValue":"shop"}},` +
		`{"key":"k8s.pod.name","value":{"stringValue":"pay-1"}},{"key":"log_sentinel.workload","value":{"stringValue":"pay"}},` +
		`{"key":"service.name","value":{"stringValue":"payments"}},{"key":"service.namespace","value":{"stringValue":"shop"}},` +
		`{"key":"service.instance.id","value":{"stringValue":"shop/pay-1"}},{"key":"k8s.statefulset.name","value":{"stringValue":"pay"}}]},` +
		`"scopeSpans":[{"spans":[{"traceId":"` + traceID + `","spanId":"` + spanID + `","parentSpanId":"00f067aa0ba902b7",` +
		`"name":"GET /pay/7","kind":2,"startTimeUnixNano":"1000","endTimeUnixNano":"5000","attributes":[` +
		`{"key":"exception.type","value":{"stringValue":"IOError"}},{"key":"http.request.method","value":{"stringValue":"GET"}},` +
		`{"key":"http.response.status_code","value":{"stringValue":"500"}},{"key":"ratio","value":{"stringValue":"0.5"}},` +
		`{"key":"retry","value":{"stringValue":"true"}}],"status":{"code":2,"message":"boom"}}]}]}]}`
	for _, testCall := range []call{
		{media: "application/x-protobuf", body: protobufRequest(t)},
		{media: "application/x-protobuf", encoding: "gzip", body: zip(t, protobufRequest(t))},
		{media: "application/json; charset=utf-8", body: []byte(jsonRequest)},
		{body: []byte(jsonRequest), from: "[::ffff:10.0.0.1]:5000"},
	} {
		server, transport := newTestServer(t)
		answer := send(server, testCall)
		if answer.Code != http.StatusOK || !strings.HasPrefix(testCall.media+"application/json", answer.Header().Get("Content-Type")) {
			t.Fatalf("%s: %d %q", testCall.media, answer.Code, answer.Header())
		}
		if len(transport.bodies) != 1 || transport.bodies[0] != want {
			t.Errorf("%s: got %q\nwant %s", testCall.media, transport.bodies, want)
		}
	}
}

func TestSecurityGRPCRequiresTokenAndAcceptsRealHTTP2Frames(t *testing.T) {
	portListener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	grpcPort := portListener.Addr().(*net.TCPAddr).Port
	_ = portListener.Close()
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{{Namespace: "shop", Name: "pay-1", Workload: "pay", Addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}})
	transport := &fakeTransport{result: delivery.Delivered}
	server, err := ListenWithOptions(0, grpcPort, "secret", 10000, "prod-a", []string{"shop"}, pods, transport, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	contextValue, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = server.Run(contextValue) }()
	defer server.listener.Close()
	defer server.grpcListener.Close()
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: &http.Transport{Protocols: protocols}}
	frame := make([]byte, 5)
	binary.BigEndian.PutUint32(frame[1:], uint32(len(protobufRequest(t))))
	frame = append(frame, protobufRequest(t)...)
	var response *http.Response
	for range 20 {
		request, requestError := http.NewRequestWithContext(contextValue, http.MethodPost,
			"http://127.0.0.1:"+strconv.Itoa(grpcPort)+"/opentelemetry.proto.collector.trace.v1.TraceService/Export", bytes.NewReader(frame))
		if requestError != nil {
			t.Fatal(requestError)
		}
		request.Header.Set("Content-Type", "application/grpc")
		request.Header.Set("Authorization", "Bearer secret")
		response, err = client.Do(request)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	body, readError := io.ReadAll(response.Body)
	if readError != nil {
		t.Fatal(readError)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/grpc" ||
		response.Trailer.Get("grpc-status") != "0" || !bytes.Equal(body, []byte{0, 0, 0, 0, 0}) || len(transport.bodies) != 1 {
		t.Fatalf("status=%d trailers=%v body=%x bodies=%d", response.StatusCode, response.Trailer, body, len(transport.bodies))
	}

	request, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:"+strconv.Itoa(grpcPort)+"/opentelemetry.proto.collector.trace.v1.TraceService/Export", bytes.NewReader(frame))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/grpc")
	response, err = client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(response.Body)
	defer response.Body.Close()
	if response.Trailer.Get("grpc-status") != "16" || len(transport.bodies) != 1 {
		t.Fatalf("missing token status=%d trailers=%v bodies=%d", response.StatusCode, response.Trailer, len(transport.bodies))
	}
}

func TestSecurityGRPCDoesNotUseHTTPStatusOrHTTPPath(t *testing.T) {
	server, _ := newTestServer(t)
	request := httptest.NewRequest(http.MethodPost, "/opentelemetry.proto.collector.trace.v1.TraceService/Export", bytes.NewReader(nil))
	request.RemoteAddr = "10.0.0.1:5000"
	request.Header.Set("Content-Type", "application/json")
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, request)
	if answer.Code != http.StatusNotFound {
		t.Fatalf("HTTP listener served gRPC path with status %d", answer.Code)
	}
	answer = httptest.NewRecorder()
	server.ServeGRPC(answer, request)
	if answer.Code != http.StatusOK || answer.Header().Get("Content-Type") != "application/grpc" ||
		answer.Result().Trailer.Get("grpc-status") != "3" {
		t.Fatalf("gRPC content type refusal: status=%d headers=%v trailers=%v", answer.Code, answer.Header(), answer.Result().Trailer)
	}
}

func TestSecurityGRPCFailuresUseHTTP200AndFixedStatus(t *testing.T) {
	frame := append([]byte{0, 0, 0, 0, 0}, protobufRequest(t)...)
	binary.BigEndian.PutUint32(frame[1:], uint32(len(frame)-5))
	tests := []struct {
		name, method, media, from, want string
		result                          delivery.Result
		body                            []byte
	}{
		{name: "method", method: http.MethodGet, media: "application/grpc", from: "10.0.0.1:1", want: "12", body: frame},
		{name: "media", method: http.MethodPost, media: "application/json", from: "10.0.0.1:1", want: "3", body: frame},
		{name: "unknown", method: http.MethodPost, media: "application/grpc+proto", from: "10.9.9.9:1", want: "14", body: frame},
		{name: "namespace", method: http.MethodPost, media: "application/grpc", from: "10.0.0.2:1", want: "7", body: frame},
		{name: "short", method: http.MethodPost, media: "application/grpc", from: "10.0.0.1:1", want: "3", body: nil},
		{name: "retry", method: http.MethodPost, media: "application/grpc", from: "10.0.0.1:1", want: "14", result: delivery.Retry, body: frame},
		{name: "rejected", method: http.MethodPost, media: "application/grpc", from: "10.0.0.1:1", want: "3", result: delivery.Rejected, body: frame},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			server, transport := newTestServer(t)
			if testCase.result != delivery.Retry || testCase.name == "retry" {
				transport.result = testCase.result
			}
			request := httptest.NewRequest(testCase.method, "/opentelemetry.proto.collector.trace.v1.TraceService/Export", bytes.NewReader(testCase.body))
			request.RemoteAddr = testCase.from
			request.Header.Set("Content-Type", testCase.media)
			answer := httptest.NewRecorder()
			server.ServeGRPC(answer, request)
			if answer.Code != http.StatusOK || answer.Header().Get("Content-Type") != "application/grpc" ||
				answer.Result().Trailer.Get("grpc-status") != testCase.want {
				t.Fatalf("status=%d headers=%v trailers=%v", answer.Code, answer.Header(), answer.Result().Trailer)
			}
		})
	}
}

func FuzzDecodeGRPCFrame(f *testing.F) {
	f.Add([]byte{0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, message, status := decodeGRPCFrame(data, 1<<20)
		if status == grpcOK && len(message) > 1<<20 {
			t.Fatal("unbounded gRPC frame")
		}
	})
}

func TestGRPCFrameValidationAndSamplingBounds(t *testing.T) {
	for _, testCase := range []struct {
		name, status string
		data         []byte
	}{
		{"short", "3", nil},
		{"flag", "3", []byte{2, 0, 0, 0, 0}},
		{"large", "8", []byte{0, 0x00, 0x20, 0x00, 0x01}},
		{"extra", "3", []byte{0, 0, 0, 0, 0, 1}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if _, _, status := decodeGRPCFrame(testCase.data, 2<<20); status != testCase.status {
				t.Fatalf("status=%q", status)
			}
		})
	}
	compressed, valid, status := decodeGRPCFrame([]byte{1, 0, 0, 0, 1, 7}, 2<<20)
	if status != grpcOK || len(valid) != 1 || !compressed {
		t.Fatalf("valid frame=%x status=%q", valid, status)
	}
	collectedSpans := &collected{spans: 2, groups: []*group{{spans: []otlp.Span{
		{TraceID: traceID}, {TraceID: "ffffffffffffffffffffffffffffffff"},
	}}}}
	collectedSpans, sampledOut := collectedSpans.sampled(5000)
	if sampledOut != 1 || collectedSpans.spans != 1 || len(collectedSpans.groups[0].spans) != 1 {
		t.Fatalf("sampling=%d %+v", sampledOut, collectedSpans)
	}
	if same, sampledOut := collectedSpans.sampled(10000); sampledOut != 0 || same != collectedSpans {
		t.Fatal("full sampling changed the batch")
	}
}

func TestServiceNameUsesWorkloadForMissingSDKDefaults(t *testing.T) {
	for _, test := range []struct {
		name, declared, want string
	}{
		{"declared", "payments", "payments"},
		{"missing", "", "pay"},
		{"blank", "   ", "pay"},
		{"control", `\u0001\u0002`, "pay"},
		{"unknown", "unknown_service", "pay"},
		{"java", "unknown_service:java", "pay"},
		{"node", "unknown_service:node", "pay"},
		{"python", "unknown_service:python", "pay"},
		{"dotnet", "unknown_service:/usr/bin/app", "pay"},
		{"real-prefix", "unknown_services_api", "unknown_services_api"},
	} {
		server, transport := newTestServer(t)
		declared := ""
		if test.declared != "" {
			declared = `"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"` +
				test.declared + `"}}]},`
		}
		body := `{"resourceSpans":[{` + declared +
			`"scopeSpans":[{"spans":[{"traceId":"` + traceID +
			`","spanId":"` + spanID + `","startTimeUnixNano":1,"endTimeUnixNano":2}]}]}]}`
		if answer := send(server, call{body: []byte(body)}); answer.Code != 200 {
			t.Fatalf("%s: status %d", test.name, answer.Code)
		}
		needle := `"key":"service.name","value":{"stringValue":"` + test.want + `"}`
		if !strings.Contains(transport.bodies[0], needle) {
			t.Fatalf("%s: service.name not %q in %s", test.name, test.want, transport.bodies[0])
		}
	}
}

func TestSecuritySenderCannotSetCollectorIdentity(t *testing.T) {
	server, transport := newTestServer(t)
	body := `{"resourceSpans":[{"resource":{"attributes":[` +
		`{"key":"service.namespace","value":{"stringValue":"evil"}},` +
		`{"key":"service.instance.id","value":{"stringValue":"evil"}},` +
		`{"key":"log_sentinel.workload","value":{"stringValue":"evil"}}]},` +
		`"scopeSpans":[{"spans":[{"traceId":"` + traceID + `","spanId":"` + spanID +
		`","startTimeUnixNano":"1","endTimeUnixNano":"2","attributes":[` +
		`{"key":"k8s.namespace.name","value":{"stringValue":"evil"}},` +
		`{"key":"service.namespace","value":{"stringValue":"evil"}}]}]}]}]}`
	if answer := send(server, call{body: []byte(body)}); answer.Code != 200 {
		t.Fatal(answer.Code)
	}
	if strings.Contains(transport.bodies[0], `"stringValue":"evil"`) {
		t.Fatal("sender identity reached the forwarded resource or span")
	}
}

func TestSecurityOnlyPodsOfTheChosenNamespacesCanSend(t *testing.T) {
	server, transport := newTestServer(t)
	for _, testCase := range []struct {
		call call
		want int
	}{
		{call{from: "10.0.0.2:1"}, 403},
		{call{from: "10.9.9.9:1"}, 503},
		{call{from: "not-an-address"}, 503},
		{call{path: "/v1/logs"}, 404},
		{call{method: "GET"}, 405},
		{call{media: "text/plain"}, 415},
		{call{encoding: "br"}, 415},
		{call{encoding: "gzip"}, 400},
	} {
		testCase.call.body = []byte(jsonRequest)
		if got := send(server, testCase.call); got.Code != testCase.want {
			t.Errorf("%+v: got %d, want %d", testCase.call.from+testCase.call.path+testCase.call.media, got.Code, testCase.want)
		}
	}
	if len(transport.bodies) != 0 {
		t.Error("a refused request was forwarded")
	}
}

func TestSecurityHostileBodies(t *testing.T) {
	server, transport := newTestServer(t)
	valid := protobufRequest(t)
	many := bytes.Repeat(bytesField(2, bytesField(1, rawHex(t, traceID)), bytesField(2, rawHex(t, spanID)),
		fixed64(7, 1), fixed64(8, 2)), defaultMaxSpansPerRequest+1)
	for name, testCase := range map[string]struct {
		call call
		want int
	}{
		"cut":        {call{media: "application/x-protobuf", body: valid[:len(valid)-3]}, 400},
		"noise":      {call{media: "application/x-protobuf", body: bytes.Repeat([]byte{0xff}, 100)}, 400},
		"long field": {call{media: "application/x-protobuf", body: []byte{0x0a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f}}, 400},
		"group":      {call{media: "application/x-protobuf", body: []byte{0x0b}}, 400},
		"many spans": {call{media: "application/x-protobuf", body: bytesField(1, bytesField(2, many))}, 413},
		"large":      {call{body: make([]byte, server.settings.HTTPMaxRequestBodySize+1)}, 413},
		"bomb":       {call{encoding: "gzip", body: zip(t, make([]byte, 50<<20))}, 413},
		"not json":   {call{body: []byte("{")}, 400},
		"deep json":  {call{body: []byte(strings.Repeat(`{"resourceSpans":[`, 100_000))}, 400},
		"bad time":   {call{body: []byte(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"startTimeUnixNano":"-1"}]}]}]}`)}, 400},
	} {
		if got := send(server, testCase.call); got.Code != testCase.want {
			t.Errorf("%s: got %d, want %d", name, got.Code, testCase.want)
		}
	}
	// Invalid spans are counted and left out; the request itself is fine.
	body := `{"resourceSpans":[{"scopeSpans":[{"spans":[
		{"traceId":"00000000000000000000000000000000","spanId":"b7ad6b7169203331","startTimeUnixNano":"1","endTimeUnixNano":"2"},
		{"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"zz","startTimeUnixNano":"1","endTimeUnixNano":"2"},
		{"traceId":"0af7651916cd43dd8448eb211c80319c","spanId":"b7ad6b7169203331","startTimeUnixNano":"9","endTimeUnixNano":"2"}]}]}]}`
	if got := send(server, call{body: []byte(body)}); got.Code != 200 || server.invalid.Load() != 3 {
		t.Errorf("got %d, %d invalid", got.Code, server.invalid.Load())
	}
	if len(transport.bodies) != 0 {
		t.Errorf("forwarded %d requests", len(transport.bodies))
	}
}

func TestSecurityAttributesAreCleaned(t *testing.T) {
	clean := cleanAttributes(map[string]string{
		"http.request.header.authorization": "hunter2", "Set-Cookie": "hunter2", "http.request.body": "hunter2",
		"db.query.parameter.0": "hunter2", "url.query": "t=hunter2", "user.password": "hunter2", "bad key": "x",
		"url.full":         "https://user:hunter2@shop.example/pay?token=hunter2#hunter2",
		"http.target":      "/pay?token=hunter2",
		"db.statement":     `SELECT a1 FROM t WHERE n = 'it''s hunter2' AND "x" = 42 AND p = 'hunter2\' hunter2'`,
		"message":          "contact alice@example.com token=hunter2",
		"question":         "what? hunter 2",
		"long":             strings.Repeat("é", 10_000),
		"control":          "a\x00\u202eb",
		"exception.escape": "<b>",
	})
	got := map[string]string{}
	for _, item := range clean {
		got[item.Key] = item.Value.StringValue
		if len(item.Value.StringValue) > maxValue || strings.Contains(item.Value.StringValue, "hunter2") {
			t.Errorf("%s = %q", item.Key, item.Value.StringValue)
		}
	}
	for key, want := range map[string]string{
		"url.full": "https://[REDACTED]@shop.example/pay", "http.target": "/pay",
		"db.statement": "SELECT a1 FROM t WHERE n = ? AND ? = ? AND p = ?",
		"message":      "contact [EMAIL] [REDACTED]", "question": "what? hunter 2", "control": "ab",
	} {
		if got[key] != want {
			t.Errorf("%s: got %q, want %q", key, got[key], want)
		}
	}
	if len(got) != 8 {
		t.Errorf("%d attributes: %v", len(got), got)
	}
	for _, testCase := range [][3]string{
		{"SET user:1 hunter2", "redis", "SET"}, {"SELECT $$hunter2$$, 1", "postgresql", "SELECT ?"},
		{"WHERE id = $1 AND x = 'open hunter2", "", "WHERE id = $? AND x = ?"}, {"x = 1.5e3", "", "x = ?"},
	} {
		if got := withoutLiterals(testCase[0], testCase[1]); got != testCase[2] {
			t.Errorf("%q: got %q, want %q", testCase[0], got, testCase[2])
		}
	}
}

func TestTheSenderRetriesWhenTheCentralInstanceIsAway(t *testing.T) {
	server, transport := newTestServer(t)
	transport.result = delivery.Retry
	answer := send(server, call{body: []byte(jsonRequest)})
	if answer.Code != 503 || answer.Header().Get("Retry-After") != retryAfter {
		t.Errorf("got %d %v", answer.Code, answer.Header())
	}
	transport.result = delivery.Rejected
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != 400 {
		t.Errorf("got %d", answer.Code)
	}
	for range cap(server.slots) {
		server.slots <- struct{}{}
	}
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != 503 {
		t.Errorf("busy: got %d", answer.Code)
	}
}

func TestSecurityDestinationGetsCleanedTraceOnlyAfterCentralAccepts(t *testing.T) {
	server, transport := newTestServer(t)
	transport.result = delivery.Retry
	transport.reason = "timeout"
	body := make(chan []byte, 1)
	destination := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		value, _ := io.ReadAll(request.Body)
		body <- value
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer destination.Close()
	exporter, err := export.New(config.Export{Destinations: [3][]config.Destination{{}, {{URL: destination.URL}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	server.SetExporter(exporter)
	answer := send(server, call{body: []byte(jsonRequest)})
	if answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("central status=%d", answer.Code)
	}
	select {
	case <-body:
		t.Fatal("the destination got spans that the central instance refused: a retry would duplicate them")
	case <-time.After(200 * time.Millisecond):
	}
	transport.result = delivery.Delivered
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusOK {
		t.Fatalf("central status=%d", answer.Code)
	}
	select {
	case value := <-body:
		if bytes.Contains(value, []byte("hunter2")) {
			t.Fatal("destination received unmasked trace text")
		}
		decoded := &collected{}
		if err := decodeProtobuf(value, decoded); err != nil || decoded.spans == 0 || decoded.invalid != 0 {
			t.Fatalf("destination got %d spans, %d invalid: %v", decoded.spans, decoded.invalid, err)
		}
	case <-time.After(time.Second):
		t.Fatal("trace was not offered")
	}
}

func TestSecurityStandaloneExportGetsCleanedTrace(t *testing.T) {
	server, _ := newTestServer(t)
	server.transport = delivery.Noop{}
	body := make(chan []byte, 1)
	destination := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		value, _ := io.ReadAll(request.Body)
		body <- value
		writer.WriteHeader(http.StatusAccepted)
	}))
	defer destination.Close()
	exporter, err := export.New(config.Export{Destinations: [3][]config.Destination{{}, {{URL: destination.URL}}}}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer exporter.Close()
	server.SetExporter(exporter)
	if answer := send(server, call{body: []byte(jsonRequest)}); answer.Code != http.StatusOK {
		t.Fatalf("standalone status=%d", answer.Code)
	}
	select {
	case value := <-body:
		if bytes.Contains(value, []byte("hunter2")) {
			t.Fatal("standalone destination received unmasked trace text")
		}
	case <-time.After(time.Second):
		t.Fatal("standalone trace was not offered")
	}
}

func TestRunServesAndStops(t *testing.T) {
	server, transport := newTestServer(t)
	server.pods.Set([]inventory.Pod{{Namespace: "shop", Name: "p", Workload: "p", Addresses: []netip.Addr{netip.MustParseAddr("127.0.0.1")}}})
	shutdownContext, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan struct{})
	go func() { server.Run(shutdownContext); close(done) }()
	_, port, _ := strings.Cut(strings.TrimPrefix(server.Address(), "[::]"), ":")
	answer, err := http.Post("http://127.0.0.1:"+port+otlp.TracesPath, "application/json", strings.NewReader(jsonRequest))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(answer.Body)
	_ = answer.Body.Close()
	if answer.StatusCode != 200 || string(body) != "{}" || len(transport.bodies) != 1 || !json.Valid([]byte(transport.bodies[0])) {
		t.Errorf("got %d %s", answer.StatusCode, body)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("trace server did not stop")
	}
}

func TestRunReportsAnUnexpectedReceiverError(t *testing.T) {
	server, _ := newTestServer(t)
	if err := server.listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Run(t.Context()); err == nil || err.Error() != "trace receiver stopped" {
		t.Fatalf("got %v", err)
	}
}

func TestSecurityTraceOptionsAndGrpcFailureMapping(t *testing.T) {
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if _, err := ListenWithOptions(port, 0, "", 10000, "prod-a", nil, &inventory.Inventory{}, delivery.Noop{}, slog.Default()); err == nil {
		t.Fatal("an occupied HTTP port was accepted")
	}
	_ = listener.Close()
	listener, err = net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	grpcPort := listener.Addr().(*net.TCPAddr).Port
	defer listener.Close()
	server, err := ListenWithOptions(0, grpcPort, "", 10000, "prod-a", nil, &inventory.Inventory{}, delivery.Noop{}, slog.Default())
	if err == nil || server != nil {
		t.Fatal("an occupied gRPC port was accepted")
	}
	server, err = Listen(0, "prod-a", nil, &inventory.Inventory{}, delivery.Noop{}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer server.listener.Close()
	server.SetSelfMetrics(selfmetrics.New("test"))
	server.serving.Store(true)
	if !server.Serving() {
		t.Fatal("serving state was not reported")
	}
	for _, testCase := range []struct {
		result delivery.Result
		code   string
	}{
		{delivery.Rejected, grpcInvalidArgument}, {delivery.Retry, grpcUnavailable}, {delivery.Failed, grpcInternal},
	} {
		central, transport := newTestServer(t)
		transport.result = testCase.result
		if code, _ := central.exportGRPC(httptest.NewRecorder(), grpcRequest(t, protobufRequest(t), "")); code != testCase.code {
			t.Errorf("result=%v code=%s", testCase.result, code)
		}
	}
}

func FuzzProtobuf(f *testing.F) {
	f.Add([]byte{0x0a, 0x02, 0x12, 0x00})
	f.Fuzz(func(_ *testing.T, data []byte) { _ = decodeProtobuf(data, &collected{}) })
}
