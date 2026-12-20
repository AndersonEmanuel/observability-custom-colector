package delivery

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

func secretFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestNoopDeliveryIsStandalone(t *testing.T) {
	transport := Noop{}
	result, reason := transport.Send(t.Context(), []byte("ignored"))
	if result != Delivered || reason != "" || !IsStandalone(transport) {
		t.Fatalf("noop result=%v reason=%q", result, reason)
	}
	transport.Close()
}

// newTestREST answers each request with the next status and records the delays instead of waiting.
func newTestREST(t *testing.T, retryAfter string, statuses ...int) (*REST, *[]time.Duration, *int) {
	t.Helper()
	requests, delays := 0, []time.Duration{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		if request.URL.Path != intakePath || request.Header.Get("Authorization") != "Bearer token" || string(body) != "{}" {
			t.Errorf("unexpected request: %s %s", request.URL.Path, body)
		}
		if retryAfter != "" {
			writer.Header().Set("Retry-After", retryAfter)
		}
		if statuses[requests] == http.StatusFound {
			writer.Header().Set("Location", "/elsewhere")
		}
		writer.WriteHeader(statuses[requests])
		requests++
	}))
	t.Cleanup(server.Close)
	rest, err := NewREST(config.REST{URL: server.URL, TokenPath: secretFile(t, "token\n")})
	if err != nil {
		t.Fatal(err)
	}
	rest.sleep = func(_ context.Context, delay time.Duration) { delays = append(delays, delay) }
	return rest, &delays, &requests
}

func TestRESTStatuses(t *testing.T) {
	for _, testCase := range []struct {
		statuses []int
		want     Result
		reason   string
	}{
		{[]int{202}, Delivered, ""},
		{[]int{503, 429, 202}, Delivered, ""},
		{[]int{503, 503, 503, 503}, Retry, "http_503"},
		{[]int{401}, Retry, "http_401"},
		{[]int{403}, Retry, "http_403"},
		{[]int{302}, Retry, "http_302"}, // not followed
		{[]int{400}, Rejected, "http_400"},
		{[]int{413}, Rejected, "http_413"},
		{[]int{500, 422}, Rejected, "http_422"},
	} {
		rest, _, requests := newTestREST(t, "", testCase.statuses...)
		result, reason := rest.Send(t.Context(), []byte("{}"))
		if result != testCase.want || reason != testCase.reason || *requests != len(testCase.statuses) {
			t.Errorf("%v: got %v %q after %d requests", testCase.statuses, result, reason, *requests)
		}
	}
}

func TestOTLPIsCompressedAndTriedAsOftenAsAsked(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		reader, err := gzip.NewReader(request.Body)
		if err != nil || request.Header.Get("Content-Encoding") != "gzip" || request.URL.Path != "/v1/logs" {
			t.Errorf("unexpected request: %v %v", err, request.Header)
			return
		}
		if body, _ := io.ReadAll(reader); string(body) != "{}" {
			t.Errorf("got %s", body)
		}
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	transport, err := NewOTLP(config.OTLP{URL: server.URL, TokenPath: secretFile(t, "token")}, "/v1/logs", 1)
	if err != nil {
		t.Fatal(err)
	}
	if result, reason := transport.Send(t.Context(), []byte("{}")); result != Retry || reason != "http_503" || requests != 1 {
		t.Errorf("got %v %q after %d requests", result, reason, requests)
	}
	if _, err := NewOTLP(config.OTLP{TokenPath: secretFile(t, "")}, "/", 1); err == nil || !strings.Contains(err.Error(), "CENTRAL_OTLP_TOKEN_FILE") {
		t.Errorf("got %v", err)
	}
}

func TestRESTWaitsAsAskedWithinABound(t *testing.T) {
	rest, delays, _ := newTestREST(t, "2", 429, 202)
	rest.Send(t.Context(), []byte("{}"))
	if !slices.Equal(*delays, []time.Duration{2 * time.Second}) {
		t.Errorf("got %v", *delays)
	}
	rest, delays, _ = newTestREST(t, "bad", 503, 503, 503, 503)
	rest.Send(t.Context(), []byte("{}"))
	for index, delay := range *delays {
		if low := 250 * time.Millisecond << index; delay < low || delay >= low+250*time.Millisecond {
			t.Errorf("delay %d is %v", index, delay)
		}
	}
	if len(*delays) != 3 {
		t.Errorf("%d delays", len(*delays))
	}
	for raw, want := range map[string]time.Duration{"999": time.Minute, "-5": 0, "NaN": -1, "": -1, "Inf": time.Minute} {
		if got := retryAfter(raw); got != want {
			t.Errorf("Retry-After %q: got %v", raw, got)
		}
	}
}

func TestRESTUnreachableAndCanceled(t *testing.T) {
	rest, _, _ := newTestREST(t, "", 202)
	rest.url = "http://127.0.0.1:1/"
	if result, reason := rest.Send(t.Context(), []byte("{}")); result != Retry || reason != "unreachable" {
		t.Errorf("got %v %q", result, reason)
	}
	rest.sleep = sleep
	requestContext, cancel := context.WithCancel(t.Context())
	cancel()
	started := time.Now()
	if result, _ := rest.Send(requestContext, []byte("{}")); result != Retry || time.Since(started) > time.Second {
		t.Error("a stopped collector kept retrying")
	}
}

func TestTransportsNameABrokenFile(t *testing.T) {
	empty := secretFile(t, "")
	if _, err := NewREST(config.REST{TokenPath: empty}); err == nil || !strings.Contains(err.Error(), "CENTRAL_TOKEN_FILE") {
		t.Errorf("got %v", err)
	}
	if _, err := NewKafka("c", config.Kafka{PasswordPath: empty}); err == nil || !strings.Contains(err.Error(), "PASSWORD_FILE") {
		t.Errorf("got %v", err)
	}
	settings := config.Kafka{Brokers: []string{"k:1"}, PasswordPath: secretFile(t, "p"), CAPath: empty}
	if _, err := NewKafka("c", settings); err == nil || !strings.Contains(err.Error(), "KAFKA_CA_FILE") {
		t.Errorf("got %v", err)
	}
}

func TestKafkaProducesWithSCRAM(t *testing.T) {
	cluster, err := kfake.NewCluster(
		kfake.NumBrokers(1),
		kfake.SeedTopics(1, "telemetry.prod-a"),
		kfake.EnableSASL(),
		kfake.Superuser("SCRAM-SHA-512", "collector", "password"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	settings := config.Kafka{
		Brokers: cluster.ListenAddrs(), Mechanism: "SCRAM-SHA-512", Username: "collector",
		PasswordPath: secretFile(t, "password\n"), AllowPlaintext: true,
	}
	transport, err := NewKafka("prod-a", settings)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	if result, reason := transport.Send(t.Context(), []byte("{}")); result != Delivered {
		t.Fatalf("got %v %q", result, reason)
	}
	if result, reason := transport.Send(t.Context(), make([]byte, 2*kafkaMaxMessage)); result != Rejected || reason != "too_large" {
		t.Errorf("too large: got %v %q", result, reason)
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cluster.ListenAddrs()...),
		kgo.ConsumeTopics("telemetry.prod-a"),
		kgo.SASL(scram.Auth{User: "collector", Pass: "password"}.AsSha512Mechanism()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	requestContext, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	records := consumer.PollFetches(requestContext).Records()
	if len(records) != 1 || string(records[0].Value) != "{}" {
		t.Errorf("got %d records", len(records))
	}
}

func TestKafkaUnavailableKeepsTheBatch(t *testing.T) {
	transport, err := NewKafka("prod-a", config.Kafka{
		Brokers: []string{"127.0.0.1:1"}, Mechanism: "SCRAM-SHA-256", Username: "u",
		PasswordPath: secretFile(t, "p"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	requestContext, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if result, _ := transport.Send(requestContext, []byte("{}")); result != Retry {
		t.Errorf("got %v", result)
	}
}

func TestBufferIsFIFOAndDropsTheOldest(t *testing.T) {
	now := time.Unix(1_000, 0)
	buffer := NewBuffer(time.Minute)
	buffer.now = func() time.Time { return now }
	add := func(body string) {
		t.Helper()
		if err := buffer.Append([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	front := func(want string) {
		t.Helper()
		if body, err := buffer.Front(); err != nil || string(body) != want {
			t.Fatalf("got %q, %v; want %q", body, err, want)
		}
	}
	add("one")
	add("two")
	front("one")
	buffer.Pop()
	front("two")
	now = now.Add(61 * time.Second)
	add("three") // "two" waited too long
	front("three")
	if buffer.Len() != 1 || buffer.TakeDropped() != 1 || buffer.TakeDropped() != 0 {
		t.Error("the dropped batch was not counted once")
	}
	buffer.maxBytes = buffer.size
	add("four") // over the size limit: "three" goes
	front("four")
	buffer.Pop()
	if buffer.size != 0 || buffer.Len() != 0 {
		t.Errorf("size %d, %d batches after emptying", buffer.size, buffer.Len())
	}
}

func TestBufferRefusesAnOversizedBatch(t *testing.T) {
	buffer := NewBuffer(time.Minute)
	if err := buffer.Append(make([]byte, maxStoredBatch+1)); err == nil {
		t.Fatal("an oversized batch was accepted")
	}
}

func TestBufferFrontRefusesAnOversizedCompressedBatch(t *testing.T) {
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(make([]byte, maxStoredBatch+1)); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	buffer := NewBuffer(time.Minute)
	buffer.items = []waiting{{data: compressed.Bytes()}}
	if _, err := buffer.Front(); err == nil {
		t.Fatal("an oversized compressed batch was accepted")
	}
}

// upgradedConnection answers 101 and records whether its body, the upgraded connection, was read.
type upgradedConnection struct{ read, closed bool }

func (connection *upgradedConnection) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusSwitchingProtocols, Header: http.Header{}, Body: connection}, nil
}

func (connection *upgradedConnection) Read([]byte) (int, error) {
	connection.read = true
	return 0, io.EOF
}

func (connection *upgradedConnection) Close() error {
	connection.closed = true
	return nil
}

func TestSecurityUpgradedConnectionIsClosedUnread(t *testing.T) {
	rest := newHTTP("http://localhost", secretFile(t, "token"), 1, false)
	connection := new(upgradedConnection)
	rest.client.Transport = connection
	status, _ := rest.post(t.Context(), nil)
	if status != http.StatusSwitchingProtocols || connection.read || !connection.closed {
		t.Fatal("an upgraded connection must be closed without reading from it")
	}
	if result, reason := rest.Send(t.Context(), nil); result != Retry || reason != "http_101" {
		t.Fatalf("101 gave %v %q", result, reason)
	}
}
