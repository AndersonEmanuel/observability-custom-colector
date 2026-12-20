package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/health"
	"andersonemanuel/log-sentinel-collector/internal/logprocess"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

var oneSpan = otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{ScopeSpans: []otlp.ScopeSpans{{
	Spans: []otlp.Span{{TraceID: "0af7651916cd43dd8448eb211c80319c", SpanID: "b7ad6b7169203331"}},
}}}}}

func tracesExporter(t *testing.T) *export.Exporter {
	t.Helper()
	destination := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		_, _ = io.Copy(io.Discard, request.Body)
		writer.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(destination.Close)
	exporter, err := export.NewWithSelfMetrics(config.Export{Destinations: [3][]config.Destination{{}, {{URL: destination.URL,
		Timeout: time.Second, DeliveryOptions: config.DeliveryOptions{QueueBlockOnOverflow: true}}}}},
		slog.New(slog.DiscardHandler), selfmetrics.New("test"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(exporter.Close)
	return exporter
}

// A source that admits spans while it stops, as the trace receiver flushing its batch, must still
// find the exporter open.
func TestShutdownClosesTheExporterOnlyAfterTheSourcesStopped(t *testing.T) {
	exporter := tracesExporter(t)
	workContext, stop := context.WithCancel(t.Context())
	var running sync.WaitGroup
	admitted := make(chan error, 1)
	running.Go(func() {
		<-workContext.Done()
		time.Sleep(50 * time.Millisecond) // the exporter would be closed by now if it did not wait
		admitted <- exporter.SubmitTraces(context.WithoutCancel(workContext), oneSpan)
	})
	shutdown(stop, &running, exporter)
	if err := <-admitted; err != nil {
		t.Fatalf("a stopping source could not admit: %v", err)
	}
	if err := exporter.SubmitTraces(t.Context(), oneSpan); !errors.Is(err, export.ErrClosed) {
		t.Fatalf("the exporter was not closed: %v", err)
	}
	var none sync.WaitGroup
	shutdown(func() {}, &none, nil) // without an exporter
}

func TestHealthMetricsHaveTheSelfAndTheDeliveryMetrics(t *testing.T) {
	exporter := tracesExporter(t)
	for _, testCase := range []struct {
		registry *selfmetrics.Registry
		status   int
		delivery bool
	}{
		{selfmetrics.NewForCluster("test", "prod-east"), http.StatusOK, true},
		{nil, http.StatusNotFound, false},
	} {
		exporter.SetSelfMetrics(testCase.registry)
		state := newHealthState(testCase.registry, exporter)
		server, err := health.ListenOn("127.0.0.1", 0, state, time.Minute, false)
		if err != nil {
			t.Fatal(err)
		}
		serveContext, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- server.Run(serveContext) }()
		answer, err := http.Get("http://" + server.Address() + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(answer.Body)
		_ = answer.Body.Close()
		stop()
		<-done
		text := string(body)
		if answer.StatusCode != testCase.status ||
			strings.Contains(text, "log_sentinel_collector_export_sent_entries_total{signal=\"traces\",endpoint=\"0\",cluster=\"prod-east\"}") != testCase.delivery ||
			(testCase.delivery && !strings.Contains(text, "log_sentinel_collector_build_info")) {
			t.Fatalf("status %d body %q", answer.StatusCode, text)
		}
		if testCase.delivery {
			for _, line := range strings.Split(strings.TrimSpace(text), "\n") {
				if !strings.HasPrefix(line, "#") && strings.Count(line, `cluster="prod-east"`) != 1 {
					t.Errorf("missing or duplicate cluster label: %s", line)
				}
			}
		}
		if strings.Count(text, "# TYPE log_sentinel_collector_queue_items ") > 1 {
			t.Fatal("a family is written twice")
		}
	}
}

func TestLogWorkerCancellationReleasesRateLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		processor := logprocess.New(config.LogsProcessing{Level: config.LevelSettings{KeepUnknown: true}, Limit: &config.RateLimit{Rate: 1, Burst: 1, MaxDistinctLabels: 10000}})
		workerContext, stop := context.WithCancel(t.Context())
		defer stop()
		run := func(context.Context, time.Duration) {
			time.AfterFunc(10*time.Millisecond, stop)
			processor.Process([]otlp.LogRecord{{Body: otlp.Value{StringValue: "one"}}, {Body: otlp.Value{StringValue: "two"}}}, otlp.Resource{})
		}
		start := time.Now()
		if err := logWorker(run, processor, selfmetrics.New("test"), time.Minute)(workerContext); err != nil {
			t.Fatal(err)
		}
		if time.Since(start) != 10*time.Millisecond || processor.Counts().RateLimitWait != time.Second {
			t.Fatalf("elapsed %v counts %+v", time.Since(start), processor.Counts())
		}
	})
}
