package config

import (
	"strings"
	"testing"
	"time"
)

func TestExportDeliveryDefaultsPerSignal(t *testing.T) {
	environment := standaloneEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/otlp/v1/logs"
	environment["COLLECTOR_TRACES_ENABLED"] = "true"
	environment["COLLECTOR_TRACES_EXPORT_URL"] = "https://tempo.example/v1/traces"
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	logs, traces, metrics := settings.Export.Destinations[0][0], settings.Export.Destinations[1][0], settings.Export.Destinations[2][0]
	if logs.Timeout != 10*time.Second || logs.RetryInitialInterval != 500*time.Millisecond || logs.RetryMaxInterval != 5*time.Minute ||
		logs.RetryMaxElapsedTime != 0 || logs.RetryMaxRetries != 10 || logs.Senders != 1 || logs.QueueMaxSize != 10<<20 ||
		logs.BatchSize != 1<<20 || logs.BatchWait != time.Second || logs.MaxStreams != 0 || logs.Protocol != "otlp_http" ||
		!logs.RetryOnHTTP429 || !logs.QueueBlockOnOverflow || !logs.EnableHTTP2 || logs.QueueDrainTimeout != 15*time.Second ||
		logs.WALMaxSegmentAge != time.Hour {
		t.Fatalf("logs %+v", logs)
	}
	if traces.Senders != 10 || traces.QueueMaxItems != 1000 || traces.RetryInitialInterval != 5*time.Second ||
		traces.RetryMaxElapsedTime != 5*time.Minute || traces.RetryMaxRetries != 0 || traces.BatchSize != 0 || traces.Protocol != "otlp_http" {
		t.Fatalf("traces %+v", traces)
	}
	if metrics.Senders != 4 || metrics.QueueMaxSize != 4<<20 || metrics.Timeout != 30*time.Second {
		t.Fatalf("metrics %+v", metrics)
	}
	if settings.Export.MemoryMaxSize != 0 {
		t.Fatalf("memory %d", settings.Export.MemoryMaxSize)
	}
}

func TestStandaloneAcceptsIndexedDestinations(t *testing.T) {
	environment := map[string]string{
		"COLLECTOR_CLUSTER_NAME": "prod", "COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_METRICS_EXPORT_0_URL": "https://mimir.example/otlp/v1/metrics",
		"COLLECTOR_LOGS_ENABLED":         "true", "COLLECTOR_LOGS_EXPORT_0_URL": "https://loki-a.example/otlp/v1/logs",
		"COLLECTOR_LOGS_EXPORT_1_URL": "https://loki-b.example/otlp/v1/logs",
		"COLLECTOR_TRACES_ENABLED":    "true", "COLLECTOR_TRACES_EXPORT_0_URL": "https://tempo.example/v1/traces",
		"COLLECTOR_LOGS_EXPORT_1_NAME": "loki-b",
	}
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	if len(settings.Export.Destinations[0]) != 2 || len(settings.Export.Destinations[1]) != 1 || settings.Export.Destinations[0][1].Name != "loki-b" {
		t.Fatalf("destinations %+v", settings.Export.Destinations)
	}
}

func TestExportDeliverySettingsFailWithTheirName(t *testing.T) {
	for name, test := range map[string]struct {
		set  map[string]string
		want string
	}{
		"retries without bound": {map[string]string{"COLLECTOR_LOGS_EXPORT_RETRY_MAX_RETRIES": "0"}, "COLLECTOR_LOGS_EXPORT_RETRY_MAX_RETRIES"},
		"protocol":              {map[string]string{"COLLECTOR_LOGS_EXPORT_PROTOCOL": "snappy"}, "COLLECTOR_LOGS_EXPORT_PROTOCOL"},
		"batch size":            {map[string]string{"COLLECTOR_LOGS_EXPORT_BATCH_SIZE": "8MB"}, "COLLECTOR_LOGS_EXPORT_BATCH_SIZE"},
		"batch wait":            {map[string]string{"COLLECTOR_EXPORT_BATCH_WAIT": "soon"}, "COLLECTOR_EXPORT_BATCH_WAIT"},
		"max streams":           {map[string]string{"COLLECTOR_LOGS_EXPORT_MAX_STREAMS": "-1"}, "COLLECTOR_LOGS_EXPORT_MAX_STREAMS"},
		"items":                 {map[string]string{"COLLECTOR_METRICS_EXPORT_QUEUE_MAX_ITEMS": "0"}, "COLLECTOR_METRICS_EXPORT_QUEUE_MAX_ITEMS"},
		"switch":                {map[string]string{"COLLECTOR_LOGS_EXPORT_RETRY_ON_HTTP_429": "yes"}, "COLLECTOR_LOGS_EXPORT_RETRY_ON_HTTP_429"},
		"drain":                 {map[string]string{"COLLECTOR_EXPORT_QUEUE_DRAIN_TIMEOUT": "1h"}, "COLLECTOR_EXPORT_QUEUE_DRAIN_TIMEOUT"},
		"wal without directory": {map[string]string{"COLLECTOR_LOGS_EXPORT_WAL_ENABLED": "true"}, "COLLECTOR_LOGS_EXPORT_WAL_ENABLED"},
		"wal age":               {map[string]string{"COLLECTOR_LOGS_EXPORT_WAL_MAX_SEGMENT_AGE": "1s"}, "COLLECTOR_LOGS_EXPORT_WAL_MAX_SEGMENT_AGE"},
		"name":                  {map[string]string{"COLLECTOR_LOGS_EXPORT_NAME": "two words"}, "COLLECTOR_LOGS_EXPORT_NAME"},
		"labels file":           {map[string]string{"COLLECTOR_LOGS_EXPORT_EXTERNAL_LABELS_FILE": "a\x00b"}, "COLLECTOR_LOGS_EXPORT_EXTERNAL_LABELS_FILE"},
		"shard size":            {map[string]string{"COLLECTOR_METRICS_EXPORT_QUEUE_MAX_SIZE": "256KB", "COLLECTOR_METRICS_EXPORT_SENDERS": "16"}, "COLLECTOR_METRICS_EXPORT_QUEUE_MAX_SIZE"},
		"memory":                {map[string]string{"COLLECTOR_EXPORT_MEMORY_MAX_SIZE": "1MB"}, "COLLECTOR_EXPORT_MEMORY_MAX_SIZE"},
		"logs-only shared":      {map[string]string{"COLLECTOR_LOGS_ENABLED": "", "COLLECTOR_LOGS_EXPORT_URL": "", "COLLECTOR_EXPORT_BATCH_SIZE": "1MB"}, "COLLECTOR_EXPORT_BATCH_SIZE"},
		"master switch":         {map[string]string{"COLLECTOR_LOGS_EXPORT_ALLOW_EXTERNAL": "true"}, "COLLECTOR_EXPORT_ALLOW_EXTERNAL"},
		"indexed master switch": {map[string]string{"COLLECTOR_METRICS_EXPORT_URL": "", "COLLECTOR_METRICS_EXPORT_0_URL": "https://m.example", "COLLECTOR_METRICS_EXPORT_0_ALLOW_EXTERNAL": "true"}, "COLLECTOR_EXPORT_ALLOW_EXTERNAL"},
	} {
		environment := standaloneEnvironment()
		environment["COLLECTOR_LOGS_ENABLED"] = "true"
		environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/otlp/v1/logs"
		for key, value := range test.set {
			if value == "" {
				delete(environment, key)
			} else {
				environment[key] = value
			}
		}
		_, err := loadMap(environment)
		if err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestExportMemoryNeedsAnExportURL(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_EXPORT_MEMORY_MAX_SIZE"] = "64MB"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_MEMORY_MAX_SIZE") {
		t.Fatalf("error %v", err)
	}
	environment = restEnvironment()
	environment["COLLECTOR_EXPORT_QUEUE_MAX_ITEMS"] = "10"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_QUEUE_MAX_ITEMS") {
		t.Fatalf("error %v", err)
	}
}

func TestStandaloneTracesRequireBlockingAdmission(t *testing.T) {
	for _, name := range []string{"COLLECTOR_EXPORT_QUEUE_BLOCK_ON_OVERFLOW", "COLLECTOR_TRACES_EXPORT_QUEUE_BLOCK_ON_OVERFLOW", "COLLECTOR_TRACES_EXPORT_0_QUEUE_BLOCK_ON_OVERFLOW"} {
		environment := standaloneEnvironment()
		environment["COLLECTOR_TRACES_ENABLED"] = "true"
		environment["COLLECTOR_TRACES_EXPORT_0_URL"] = "https://tempo.example/v1/traces"
		environment[name] = "false"
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "false") {
			t.Errorf("%s: %v", name, err)
		}
		environment["COLLECTOR_TRACES_EXPORT_0_QUEUE_BLOCK_ON_OVERFLOW"] = "true"
		if _, err := loadMap(environment); err != nil {
			t.Fatal(err)
		}
	}
	environment := standaloneEnvironment()
	environment["COLLECTOR_TRACES_ENABLED"] = "true"
	environment["COLLECTOR_TRACES_EXPORT_URL"] = "https://tempo.example/v1/traces"
	environment["COLLECTOR_METRICS_EXPORT_QUEUE_BLOCK_ON_OVERFLOW"] = "false"
	if _, err := loadMap(environment); err != nil {
		t.Fatal(err)
	}
}

func TestQueueItemsCoverEverySender(t *testing.T) {
	for _, name := range []string{"COLLECTOR_EXPORT_QUEUE_MAX_ITEMS", "COLLECTOR_TRACES_EXPORT_QUEUE_MAX_ITEMS", "COLLECTOR_TRACES_EXPORT_0_QUEUE_MAX_ITEMS"} {
		environment := standaloneEnvironment()
		environment["COLLECTOR_TRACES_ENABLED"] = "true"
		environment["COLLECTOR_TRACES_EXPORT_0_URL"] = "https://tempo.example/v1/traces"
		environment[name] = "9"
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "9") {
			t.Errorf("%s: %v", name, err)
		}
		environment[name] = "10"
		if _, err := loadMap(environment); err != nil {
			t.Fatal(err)
		}
	}
}

func TestExportMemoryAndQueueSizeLimits(t *testing.T) {
	const memory = "COLLECTOR_EXPORT_MEMORY_MAX_SIZE"
	for raw, size := range map[string]int{"2GB": 2 << 30, "4096MB": 4 << 30} {
		environment := standaloneEnvironment()
		environment[memory] = raw
		settings, err := loadMap(environment)
		if err != nil || settings.Export.MemoryMaxSize != size {
			t.Errorf("%s: %v", raw, err)
		}
	}
	for name, raw := range map[string]string{memory: "4097MB", "COLLECTOR_METRICS_EXPORT_QUEUE_MAX_SIZE": "2GB"} {
		environment := standaloneEnvironment()
		environment[memory] = "4GB"
		environment[name] = raw
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
