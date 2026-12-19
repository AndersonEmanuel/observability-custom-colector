package selfmetrics

import (
	"strings"
	"testing"
)

// The names and label words the trace receiver, the export and log processing emit. A new one must be
// registered here and in descriptors, or the registry refuses it.
func TestEveryWorkstreamMetricIsRegistered(t *testing.T) {
	registry := New("test")
	for _, reason := range []string{"unknown_sender", "namespace_not_allowed", "malformed", "busy", "pending_limit",
		"memory_limit", "not_admitted", "rejected", "request_failed"} {
		registry.Add("trace_requests_refused_total", 1, Label{"reason", reason})
	}
	for _, trigger := range []string{"size", "timeout", "shutdown"} {
		registry.Add("trace_batches_sent_total", 1, Label{"trigger", trigger})
	}
	registry.Add("trace_batch_spans_total", 5)
	for _, reason := range []string{"queue_full", "closed", "canceled", "rejected", "request_failed"} {
		registry.Add("items_dropped_total", 1, Label{"signal", "logs"}, Label{"destination", "export"}, Label{"endpoint", "3"},
			Label{"reason", reason})
	}
	for _, result := range []string{"received", "kept"} {
		registry.SetTotal("log_records_total", 2, Label{"result", result})
	}
	for _, reason := range []string{"profile", "malformed", "level", "drop_rule", "sampling", "limit", "empty"} {
		registry.SetTotal("log_records_dropped_total", 1, Label{"reason", reason})
	}
	for _, format := range []string{"json", "logfmt", "regex", "timestamp"} {
		registry.SetTotal("log_parse_failures_total", 1, Label{"format", format})
	}
	for _, category := range []string{"private_key", "provider_token", "webhook", "jwt", "authorization",
		"connection_string", "assignment", "email", "custom", "luhn"} {
		registry.SetTotal("log_secrets_redacted_total", 1, Label{"category", category})
	}
	registry.SetTotal("log_rate_limit_wait_seconds_total", 1.5)
	if rejected := registry.rejected.Load(); rejected != 0 {
		t.Fatalf("%d updates were refused", rejected)
	}
	var output strings.Builder
	if err := registry.Render(&output); err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		"# TYPE log_sentinel_collector_log_rate_limit_wait_seconds_total counter",
		"log_sentinel_collector_log_rate_limit_wait_seconds_total 1.5",
		`log_sentinel_collector_trace_batches_sent_total{trigger="timeout"} 1`,
		`log_sentinel_collector_log_records_total{result="kept"} 2`,
	} {
		if !strings.Contains(output.String(), line+"\n") {
			t.Errorf("missing %q", line)
		}
	}
}

func TestSecuritySetTotalRefusesGaugesAndUnknownWords(t *testing.T) {
	registry := New("test")
	registry.SetTotal("queue_items", 1)
	registry.SetTotal("log_records_total", 1, Label{"result", "attacker text"})
	registry.SetTotal("not_registered_total", 1)
	if rejected := registry.rejected.Load(); rejected != 3 {
		t.Fatalf("rejected=%d, want 3", rejected)
	}
}
