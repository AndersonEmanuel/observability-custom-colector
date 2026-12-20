package health

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

func TestHealthResponsesChangeWithLocalState(t *testing.T) {
	state := NewState()
	server := &Server{state: state, interval: time.Minute}
	for _, testCase := range []struct {
		path string
		code int
		body string
	}{
		{"/livez", http.StatusOK, "ok"},
		{"/readyz", http.StatusServiceUnavailable, "not ready"},
	} {
		request := httptest.NewRequest(http.MethodGet, testCase.path, nil)
		answer := httptest.NewRecorder()
		server.ServeHTTP(answer, request)
		if answer.Code != testCase.code || answer.Body.String() != testCase.body {
			t.Errorf("%s: got %d %q", testCase.path, answer.Code, answer.Body.String())
		}
	}
	state.MarkCycle(false)
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, request)
	if answer.Code != http.StatusServiceUnavailable {
		t.Errorf("a failed cycle made the collector ready: got %d", answer.Code)
	}
	unknown := httptest.NewRecorder()
	server.ServeHTTP(unknown, httptest.NewRequest(http.MethodGet, "/other", nil))
	if unknown.Code != http.StatusNotFound || unknown.Body.Len() != 0 {
		t.Errorf("unknown path: got %d %q", unknown.Code, unknown.Body.String())
	}
	state.MarkCycle(true)
	request = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	answer = httptest.NewRecorder()
	server.ServeHTTP(answer, request)
	if answer.Code != http.StatusOK || answer.Body.String() != "ok" {
		t.Errorf("ready: got %d %q", answer.Code, answer.Body.String())
	}
}

func TestSecurityHealthMethodsAndBodies(t *testing.T) {
	server := &Server{state: NewState(), interval: time.Minute}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		request := httptest.NewRequest(method, "/livez", strings.NewReader("untrusted request body"))
		answer := httptest.NewRecorder()
		server.ServeHTTP(answer, request)
		if answer.Code != http.StatusMethodNotAllowed || answer.Body.Len() != 0 {
			t.Errorf("%s: got %d body length %d", method, answer.Code, answer.Body.Len())
		}
	}
	request := httptest.NewRequest(http.MethodHead, "/livez", nil)
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, request)
	if answer.Code != http.StatusOK || answer.Body.Len() != 0 {
		t.Errorf("HEAD: got %d body length %d", answer.Code, answer.Body.Len())
	}
}

func TestMetricsEndpointUsesPrometheusText(t *testing.T) {
	state := NewState()
	state.SetMetrics(selfmetrics.New("test"))
	state.metrics.Add("cycles_total", 2, selfmetrics.Label{Name: "result", Value: "success"})
	server := &Server{state: state, interval: time.Minute}
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if answer.Code != http.StatusOK || !strings.Contains(answer.Body.String(), "log_sentinel_collector_cycles_total") {
		t.Fatalf("got %d %q", answer.Code, answer.Body.String())
	}
}

func TestMetricsEndpointAppendsTheAddedWriters(t *testing.T) {
	state := NewState()
	state.SetMetrics(selfmetrics.New("test"))
	state.AddMetricsWriter(nil)
	state.AddMetricsWriter(func(writer io.Writer) error {
		_, err := io.WriteString(writer, "log_sentinel_collector_export_sent_entries_total{signal=\"logs\",endpoint=\"0\"} 2\n")
		return err
	})
	state.AddMetricsWriter(func(io.Writer) error { return io.ErrShortWrite })
	state.AddMetricsWriter(func(io.Writer) error {
		t.Error("a writer after a failed one was called")
		return nil
	})
	server := &Server{state: state, interval: time.Minute}
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := answer.Body.String()
	registry := strings.Index(body, "log_sentinel_collector_build_info")
	delivery := strings.Index(body, "log_sentinel_collector_export_sent_entries_total")
	if answer.Code != http.StatusOK || registry < 0 || delivery < registry {
		t.Fatalf("got %d %q", answer.Code, body)
	}
	onlyWriters := NewState()
	onlyWriters.AddMetricsWriter(func(writer io.Writer) error {
		_, err := io.WriteString(writer, "x 1\n")
		return err
	})
	answer = httptest.NewRecorder()
	(&Server{state: onlyWriters, interval: time.Minute}).ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if answer.Code != http.StatusOK || answer.Body.String() != "x 1\n" {
		t.Fatalf("writers without registry: %d %q", answer.Code, answer.Body.String())
	}
}

func TestSecurityMetricsEndpointRequiresEnabledRegistry(t *testing.T) {
	server := &Server{state: NewState(), interval: time.Minute}
	for _, method := range []string{http.MethodPost, http.MethodHead} {
		answer := httptest.NewRecorder()
		server.ServeHTTP(answer, httptest.NewRequest(method, "/metrics", nil))
		if answer.Code != http.StatusNotFound && answer.Code != http.StatusMethodNotAllowed {
			t.Fatalf("method=%s status=%d", method, answer.Code)
		}
	}
	state := NewState()
	state.SetMetrics(selfmetrics.New("test"))
	server.state = state
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if answer.Code != http.StatusMethodNotAllowed {
		t.Fatalf("disabled or wrong method status=%d", answer.Code)
	}
}

func TestSecurityHealthServerStopsWithContext(t *testing.T) {
	state := NewState()
	server, err := Listen(0, state, time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	contextValue, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- server.Run(contextValue) }()
	client := &http.Client{Timeout: time.Second}
	answer, err := client.Get("http://" + server.Address() + "/livez")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(answer.Body)
	_ = answer.Body.Close()
	cancel()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("health server did not stop")
	}
}

func TestSecurityHealthSlowHeadersAreBounded(t *testing.T) {
	if readHeaderTimeout <= 0 || readHeaderTimeout > 5*time.Second || maxHeaderBytes > 16<<10 {
		t.Fatalf("unsafe header bounds: timeout=%s bytes=%d", readHeaderTimeout, maxHeaderBytes)
	}
}

func TestHealthReadinessNeedsServingTraceAndLivenessExpires(t *testing.T) {
	state := NewState()
	state.MarkCycle(true)
	server := &Server{state: state, interval: time.Minute, tracesEnabled: true}
	answer := httptest.NewRecorder()
	server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready without trace serving: %d", answer.Code)
	}
	state.SetTraceServing(true)
	answer = httptest.NewRecorder()
	server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if answer.Code != http.StatusOK {
		t.Fatalf("ready with trace serving: %d", answer.Code)
	}
	state.last.Store(time.Now().Add(-4 * time.Minute).UnixNano())
	answer = httptest.NewRecorder()
	server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if answer.Code != http.StatusServiceUnavailable {
		t.Fatalf("expired liveness: %d", answer.Code)
	}
}

func TestComponentHealthAndAliases(t *testing.T) {
	state := NewState()
	state.SetMetrics(selfmetrics.New("test"))
	server := &Server{state: state, interval: time.Minute, slots: make(chan struct{}, 1)}
	get := func(path string) (int, string) {
		answer := httptest.NewRecorder()
		server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, path, nil))
		return answer.Code, answer.Body.String()
	}
	if code, body := get("/-/healthy"); code != http.StatusOK || body != "ok" {
		t.Errorf("no component: %d %q", code, body)
	}
	state.SetComponent("discovery", false, "stale")
	state.SetComponent("configuration", true, "ok")
	state.SetComponent("bad name\n", false, "x")
	state.SetComponent("discovery", false, "SENTINEL text")
	if code, body := get("/-/healthy"); code != http.StatusServiceUnavailable || body != "discovery: stale" {
		t.Errorf("got %d %q", code, body)
	}
	ready := false
	state.SetReadyCheck(func() bool { return ready })
	if code, _ := get("/-/ready"); code != http.StatusServiceUnavailable {
		t.Errorf("ready before the check: %d", code)
	}
	ready = true
	if code, _ := get("/-/ready"); code != http.StatusOK {
		t.Errorf("not ready after the check: %d", code)
	}
	var rendered strings.Builder
	_ = state.metrics.Render(&rendered)
	if !strings.Contains(rendered.String(), `component_healthy{component="discovery"} 0`) {
		t.Errorf("component health is not a metric: %s", rendered.String())
	}
	server.slots <- struct{}{} // every slot busy
	if code, _ := get("/livez"); code != http.StatusServiceUnavailable {
		t.Errorf("requests past the limit were served: %d", code)
	}
}

func TestListenOnABindAddress(t *testing.T) {
	server, err := ListenOn("127.0.0.1", 0, NewState(), time.Minute, false)
	if err != nil || !strings.HasPrefix(server.Address(), "127.0.0.1:") {
		t.Fatalf("%v", err)
	}
	_ = server.listener.Close()
	if _, err := ListenOn("192.0.2.1", 0, NewState(), time.Minute, false); err == nil ||
		!strings.Contains(err.Error(), "COLLECTOR_HEALTH_BIND_ADDRESS") {
		t.Errorf("got %v", err)
	}
}

func TestLogsDegradeBeforeReadinessFailsAndRecover(t *testing.T) {
	state := NewState()
	state.SetMetrics(selfmetrics.New("test"))
	state.MarkCycle(true)
	server := &Server{state: state, interval: time.Minute}
	check := func(path string, status int, detail string) {
		t.Helper()
		answer := httptest.NewRecorder()
		server.ServeHTTP(answer, httptest.NewRequest(http.MethodGet, path, nil))
		if answer.Code != status || answer.Body.String() != detail {
			t.Errorf("%s: %d %q", path, answer.Code, answer.Body.String())
		}
	}
	state.SetLogHealth("stream_limit", false)
	check("/readyz", 200, "ok\nlogs: stream_limit")
	check("/-/healthy", 503, "logs: stream_limit")
	var output strings.Builder
	state.renderMetrics(&output)
	if !strings.Contains(output.String(), `component_healthy{component="logs"} 0`) {
		t.Fatal("missing degraded metric")
	}
	state.SetLogHealth("forbidden", true)
	check("/readyz", 200, "ok\nlogs: forbidden")
	state.logsUnavailableSince.Store(time.Now().Add(-logOutageLimit).UnixNano())
	state.SetLogHealth("reconnecting", true)
	check("/readyz", 503, "not ready\nlogs: reconnecting")
	check("/-/ready", 503, "not ready\nlogs: reconnecting")
	check("/livez", 200, "ok")
	state.SetLogHealth("ok", false)
	check("/readyz", 200, "ok")
	check("/-/healthy", 200, "ok")
	output.Reset()
	state.renderMetrics(&output)
	if !strings.Contains(output.String(), `component_healthy{component="logs"} 1`) {
		t.Fatal("missing recovered metric")
	}
}

func runHealthServer(t *testing.T, state *State) (*Server, context.CancelFunc, <-chan error) {
	t.Helper()
	server, err := ListenOn("127.0.0.1", 0, state, time.Minute, false)
	if err != nil {
		t.Fatal(err)
	}
	shutdown, stop := context.WithCancel(t.Context())
	t.Cleanup(stop)
	done := make(chan error, 1)
	go func() { done <- server.Run(shutdown) }()
	return server, stop, done
}

func TestSecurityHealthConnectionsBeforeHeaders(t *testing.T) {
	server, stop, done := runHealthServer(t, NewState())
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for range maxConnections {
		connection, err := net.DialTimeout("tcp", server.Address(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		if _, err := io.WriteString(connection, "GET /livez HTTP/1.1\r\n"); err != nil {
			t.Fatal(err)
		}
	}
	client := http.Client{Timeout: time.Second}
	if response, err := client.Get("http://" + server.Address() + "/livez"); err == nil {
		response.Body.Close()
		t.Fatal("served a connection above the cap")
	}
}

func TestHealthShutdownWaitsForMetrics(t *testing.T) {
	state := NewState()
	started, release := make(chan struct{}), make(chan struct{})
	state.AddMetricsWriter(func(io.Writer) error {
		close(started)
		select {
		case <-release:
		case <-time.After(3 * time.Second):
		}
		return nil
	})
	server, stop, done := runHealthServer(t, state)
	connection, err := net.DialTimeout("tcp", server.Address(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if _, err := io.WriteString(connection, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("metrics did not start")
	}
	stop()
	select {
	case err := <-done:
		close(release)
		t.Fatalf("returned during metrics rendering: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish")
	}
}
