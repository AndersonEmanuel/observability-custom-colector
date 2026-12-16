package selfmetrics

import (
	"errors"
	"io"
	"os"
	"regexp"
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
		!strings.Contains(text, `log_sentinel_collector_build_info{version="test"} 1`) {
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
	want := `log_sentinel_collector_build_info{version="quote\\slash\"line\nnext"} 1`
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
	if len(samples) != 2 {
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
