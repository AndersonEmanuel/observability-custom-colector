package config

import (
	"maps"
	"strings"
	"testing"
	"time"
)

func logSourceEnvironment(extra map[string]string) map[string]string {
	environment := restEnvironment()
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://logs.example:4318"
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	maps.Copy(environment, extra)
	return environment
}

func TestLogSourceDefaultsAreAlloys(t *testing.T) {
	settings, err := loadMap(logSourceEnvironment(nil))
	if err != nil {
		t.Fatal(err)
	}
	source := settings.Logs.LogSource
	if source.MaxStreams != 500 || source.BufferMaxBytes != 8<<20 || source.TailFromEnd || source.StreamMaxAge != time.Hour ||
		source.DrainTimeout != 2*time.Minute || source.PositionsDirectory != "" || source.PositionsSyncInterval != 10*time.Second ||
		source.MultilineMode != "auto" || source.MultilineMaxLines != 128 || source.MultilineMaxWait != 3*time.Second ||
		source.RequestsPerSecond != 5 || source.RequestBurst != 10 || source.RotationDetection != "auto" ||
		settings.Logs.MaxBatchBytes != 1<<20 {
		t.Errorf("got %+v", source)
	}
	settings, err = loadMap(logSourceEnvironment(map[string]string{
		"COLLECTOR_LOGS_POSITIONS_DIRECTORY": t.TempDir() + "/collector/", "COLLECTOR_LOGS_MULTILINE_MODE": "FirstLine",
		"COLLECTOR_LOGS_MULTILINE_FIRSTLINE": `^\d{4}-`, "COLLECTOR_LOGS_TAIL_FROM_END": "true",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if source := settings.Logs.LogSource; !strings.HasSuffix(source.PositionsDirectory, "collector") ||
		source.MultilineMode != "firstline" || !source.MultilineFirstLine.MatchString("2026-12") || !source.TailFromEnd {
		t.Errorf("got %+v", source)
	}
}

func TestSecurityInvalidLogSourceSettingsNameTheVariable(t *testing.T) {
	for name, value := range map[string]string{
		"COLLECTOR_LOGS_MAX_STREAMS":         "5001",
		"COLLECTOR_LOGS_BUFFER_MAX_SIZE":     "1KB",
		"COLLECTOR_LOGS_TAIL_FROM_END":       "yes",
		"COLLECTOR_LOGS_STREAM_MAX_AGE":      "10s",
		"COLLECTOR_LOGS_DRAIN_TIMEOUT":       "2h",
		"COLLECTOR_LOGS_POSITIONS_DIRECTORY": "relative/path",
		"COLLECTOR_LOGS_MULTILINE_MODE":      "regex",
		"COLLECTOR_LOGS_MULTILINE_FIRSTLINE": "^x",
		"COLLECTOR_LOGS_MULTILINE_MAX_LINES": "0",
		"COLLECTOR_LOGS_MULTILINE_MAX_WAIT":  "5m",
		"COLLECTOR_LOGS_REQUEST_QPS":         "0",
		"COLLECTOR_LOGS_REQUEST_BURST":       "x",
		"COLLECTOR_LOGS_ROTATION_DETECTION":  "sometimes",
	} {
		if _, err := loadMap(logSourceEnvironment(map[string]string{name: value})); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%s: got %v", name, value, err)
		}
	}
	for extra, name := range map[string]string{
		"COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL": "COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL",
		"COLLECTOR_LOGS_MULTILINE_MODE":          "COLLECTOR_LOGS_MULTILINE_FIRSTLINE",
	} {
		values := map[string]string{extra: "5s"}
		if extra == "COLLECTOR_LOGS_MULTILINE_MODE" {
			values[extra] = "firstline"
		}
		if _, err := loadMap(logSourceEnvironment(values)); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: got %v", extra, err)
		}
	}
	for _, pattern := range []string{"(", strings.Repeat("a", maxFirstLinePattern+1)} {
		_, err := loadMap(logSourceEnvironment(map[string]string{
			"COLLECTOR_LOGS_MULTILINE_MODE": "firstline", "COLLECTOR_LOGS_MULTILINE_FIRSTLINE": pattern}))
		if err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_MULTILINE_FIRSTLINE") {
			t.Errorf("pattern %d bytes: got %v", len(pattern), err)
		}
	}
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_MAX_STREAMS"] = "10"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_MAX_STREAMS") {
		t.Errorf("a log setting without logs: %v", err)
	}
}
