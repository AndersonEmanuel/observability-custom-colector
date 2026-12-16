package health

import (
	"context"
	"io"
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
