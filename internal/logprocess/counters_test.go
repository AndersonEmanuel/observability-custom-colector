package logprocess

import (
	"testing"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

func TestPublishCountsRegistersEveryKeyAsASelfMetric(t *testing.T) {
	processor := New(defaults())
	processor.Process([]otlp.LogRecord{record("password=hunter2"), record("   ")}, shopResource)
	registry := selfmetrics.New("test")
	processor.PublishCounts(registry)
	processor.PublishCounts(registry) // a second publication sets the same totals
	values := map[string]float64{}
	series := 0
	for _, sample := range registry.Samples() {
		if sample.Name == "self_metrics_rejected_total" {
			t.Fatalf("%v self metric updates were refused", sample.Value)
		}
		key := sample.Name
		for _, label := range sample.Labels {
			key += " " + label.Value
		}
		values[key] = sample.Value
		switch sample.Name {
		case "log_records_total", "log_records_dropped_total", "log_parse_failures_total", "log_secrets_redacted_total",
			"log_rate_limit_wait_seconds_total":
			series++
		}
	}
	if want := 2 + len(dropReasons) + len(parseFormats) + len(secretCategories) + 1; series != want {
		t.Fatalf("series=%d, want %d", series, want)
	}
	if values["log_records_total received"] != 2 || values["log_records_total kept"] != 1 ||
		values["log_records_dropped_total empty"] != 1 || values["log_secrets_redacted_total assignment"] != 1 {
		t.Fatalf("%v", values)
	}
	var missing *Processor
	missing.PublishCounts(registry)
	processor.PublishCounts(nil)
}
