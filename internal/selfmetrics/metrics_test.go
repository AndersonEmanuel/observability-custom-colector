package selfmetrics

import (
	"strings"
	"testing"
)

func TestRegistryRendersCountersAndBuildInfo(t *testing.T) {
	registry := New("test")
	registry.Add("items_dropped_total", 3, Label{"signal", "logs"}, Label{"destination", "export"}, Label{"reason", "queue_full"})
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	if !strings.Contains(text, `log_sentinel_collector_items_dropped_total{signal="logs",destination="export",reason="queue_full"} 3`) ||
		!strings.Contains(text, `log_sentinel_collector_build_info{version="test"} 1`) {
		t.Fatalf("unexpected metrics: %s", text)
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
