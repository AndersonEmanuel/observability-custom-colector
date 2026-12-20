package selfmetrics

import (
	"errors"
	"io"
	"math"
	"os"
	"regexp"
	"runtime/metrics"
	"strings"
	"testing"
	"time"
)

func TestAlertSelfMetricNamesAreRegistered(t *testing.T) {
	data, err := os.ReadFile("../../deploy/openshift/alerts.yaml")
	if err != nil {
		t.Fatal(err)
	}
	pattern := regexp.MustCompile(`log_sentinel_collector_([a-z0-9_]+)`)
	for _, match := range pattern.FindAllSubmatch(data, -1) {
		name := string(match[1])
		if name == "build_info" || !valid(name, nil) {
			t.Errorf("alert uses an unregistered self metric %q", name)
		}
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestRegistryRendersCountersAndBuildInfo(t *testing.T) {
	registry := New("test")
	registry.Add("items_dropped_total", 3, Label{"signal", "logs"}, Label{"destination", "export"}, Label{"reason", "queue_full"})
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	if !strings.Contains(text, `log_sentinel_collector_items_dropped_total{signal="logs",destination="export",reason="queue_full"} 3`) ||
		!strings.Contains(text, `# TYPE log_sentinel_collector_items_dropped_total counter`) ||
		!strings.Contains(text, `# TYPE log_sentinel_collector_build_info gauge`) ||
		!strings.Contains(text, `log_sentinel_collector_build_info{version="test",goversion="`) ||
		!strings.Contains(text, "# HELP log_sentinel_collector_items_dropped_total ") {
		t.Fatalf("unexpected metrics: %s", text)
	}
}

func TestRegistryPreservesGaugeFractionsAndTimestampSeconds(t *testing.T) {
	registry := New("test")
	registry.Set("cycle_duration_seconds", 0.3)
	registry.SetTimestamp("last_success_timestamp_seconds", time.Unix(1_700_000_000, 500_000_000))
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	if !strings.Contains(text, "log_sentinel_collector_cycle_duration_seconds 0.3") ||
		!strings.Contains(text, "log_sentinel_collector_last_success_timestamp_seconds 1700000000") ||
		!strings.Contains(text, "# TYPE log_sentinel_collector_cycle_duration_seconds gauge") ||
		!strings.Contains(text, "# TYPE log_sentinel_collector_last_success_timestamp_seconds gauge") {
		t.Fatalf("gauge precision or type was lost: %s", text)
	}
}

func TestSecurityRegistryLabelsEverySampleWithTheConfiguredCluster(t *testing.T) {
	registry := NewForCluster("test", "prod-east")
	registry.Add("items_sent_total", 2, Label{"signal", "logs"})
	registry.Set("component_healthy", 1, Label{"component", "discovery"})
	registry.Add("items_sent_total", 1, Label{"cluster", "forged"})
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(strings.TrimSpace(output.String()), "\n") {
		if !strings.HasPrefix(line, "#") && strings.Count(line, `cluster="prod-east"`) != 1 {
			t.Errorf("missing or duplicate cluster label: %s", line)
		}
	}
	for _, sample := range registry.Samples() {
		clusters := 0
		for _, label := range sample.Labels {
			if label.Name == "cluster" && label.Value == "prod-east" {
				clusters++
			}
		}
		if clusters != 1 {
			t.Errorf("sample %s has %d configured cluster labels", sample.Name, clusters)
		}
	}
}

func TestSecurityRegistryRejectsUntrustedLabels(t *testing.T) {
	registry := New("test")
	registry.Add("items_sent_total", 1, Label{"signal", "logs\nforged"})
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "forged") {
		t.Fatalf("untrusted label was rendered: %s", output.String())
	}
}

func TestSecurityRegistryEscapesBuildVersionLabels(t *testing.T) {
	registry := New("quote\\slash\"line\nnext")
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	want := `log_sentinel_collector_build_info{version="quote\\slash\"line\nnext",goversion=`
	if !strings.Contains(output.String(), want) {
		t.Fatalf("escaped label missing: %q", output.String())
	}
}

func TestRegistrySamplesUseGaugeBitsAndIgnoreInvalidSeries(t *testing.T) {
	registry := New("test")
	registry.Set("cycle_duration_seconds", 0.3)
	registry.Add("not_a_metric", 1)
	registry.Add("items_sent_total", 1, Label{"signal", "untrusted"})
	samples := registry.Samples()
	names := map[string]float64{}
	for _, sample := range samples {
		if !strings.HasPrefix(sample.Name, "go_") && !strings.HasPrefix(sample.Name, "process_") {
			names[sample.Name] = sample.Value
		}
	}
	// The two refused updates are counted, never rendered as series of their own.
	if len(names) != 3 || names["self_metrics_rejected_total"] != 2 || names["build_info"] != 1 {
		t.Fatalf("samples=%+v", samples)
	}
	for _, sample := range samples {
		if sample.Name == "cycle_duration_seconds" && sample.Value != 0.3 {
			t.Fatalf("gauge sample=%v", sample.Value)
		}
	}
}

func TestRegistryRenderReportsWriterFailure(t *testing.T) {
	registry := New("test")
	registry.Add("cycles_total", 1, Label{"result", "success"})
	if err := registry.Render(io.Writer(failingWriter{})); err == nil {
		t.Fatal("render hid a writer failure")
	}
}

func TestRegistryRefusesWrongKindsAndCapsSeries(t *testing.T) {
	registry := New("test")
	registry.Set("cycles_total", 1)                            // a counter set as a gauge
	registry.Add("queue_items", 1)                             // a gauge added as a counter
	registry.Add("cycles_total", 1, Label{"reason", "closed"}) // a label the metric does not have
	registry.Add("kubernetes_watch_events_total", 1, Label{"type", "added"})
	for index := range maxSeries + 10 {
		registry.Add("kubernetes_watch_events_total", 1, Label{"type", []string{"added", "modified", "deleted", "bookmark", "error"}[index%5]})
	}
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	if !strings.Contains(text, "log_sentinel_collector_self_metrics_rejected_total 3") ||
		!strings.Contains(text, "# HELP log_sentinel_collector_kubernetes_watch_events_total Watch events, by type.") ||
		!strings.Contains(text, "# TYPE go_goroutines gauge") || !strings.Contains(text, "process_start_time_seconds ") {
		t.Errorf("got %s", text)
	}
	if len(Descriptors()) != len(descriptors) || Help("unknown") == "" || !IsGauge("go_goroutines") || IsGauge("go_gc_cycles_total") {
		t.Error("descriptor lookups are wrong")
	}
}

func TestRuntimeSamplesAreReadable(t *testing.T) {
	names := map[string]bool{}
	for _, sample := range runtimeSamples() {
		names[sample.Name] = true
		if _, known := runtimeDescriptors[sample.Name]; !known {
			t.Errorf("%s has no descriptor", sample.Name)
		}
	}
	for _, name := range []string{"go_goroutines", "go_memstats_alloc_bytes", "go_gc_cycles_total", "process_start_time_seconds"} {
		if !names[name] {
			t.Errorf("%s missing", name)
		}
	}
	if total := histogramSum(&metrics.Float64Histogram{Counts: []uint64{1, 2, 0}, Buckets: []float64{math.Inf(-1), 1, 3, math.Inf(1)}}); total != 5 {
		t.Errorf("histogram sum %v", total)
	}
}

func TestSecurityCanonicalLabelsRejectDuplicateNames(t *testing.T) {
	registry := New("test")
	signal, destination := Label{"signal", "logs"}, Label{"destination", "export"}
	labels := []Label{destination, signal}
	registry.Add("items_sent_total", 1, labels...)
	registry.Add("items_sent_total", 2, signal, destination)
	registry.Add("items_sent_total", 4, signal, Label{"signal", "metrics"})
	samples := registry.copySeries()
	if labels[0] != destination || len(samples) != 2 || samples[0].Value != 3 || samples[0].Labels[0] != signal || samples[1].Name != "self_metrics_rejected_total" || samples[1].Value != 1 {
		t.Fatalf("%+v", samples)
	}
}

func TestCounterHandleSharesSeriesWithoutRegistryLock(t *testing.T) {
	registry := New("test")
	label := Label{"result", "received"}
	handle := registry.ResolveCounter("log_lines_total", label)
	registry.Add("log_lines_total", 2, label)
	registry.mu.Lock()
	done := make(chan struct{})
	go func() { handle.Add(3); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Error("counter blocked behind registry")
	}
	registry.mu.Unlock()
	if samples := registry.copySeries(); len(samples) != 1 || samples[0].Value != 5 {
		t.Fatalf("%+v", samples)
	}
}
