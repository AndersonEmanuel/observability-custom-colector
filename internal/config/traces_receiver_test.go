package config

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

func tracesEnvironment(extra map[string]string) map[string]string {
	environment := restEnvironment()
	maps.Copy(environment, map[string]string{"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_CENTRAL_OTLP_URL": "https://central"})
	maps.Copy(environment, extra)
	return environment
}

func TestTracesReceiverDefaultsAreAlloys(t *testing.T) {
	settings, err := loadMap(tracesEnvironment(nil))
	if err != nil {
		t.Fatal(err)
	}
	receiver := settings.Traces.Receiver
	if receiver.HTTPMaxRequestBodySize != 20<<20 || receiver.GRPCMaxReceiveMessageSize != 4<<20 ||
		receiver.MaxSpansPerRequest != 20_000 || receiver.MaxResourceGroups != 256 || receiver.MaxPendingSpans != 40_000 ||
		receiver.HTTPReadHeaderTimeout != time.Minute || receiver.HTTPWriteTimeout != 30*time.Second ||
		receiver.GRPCKeepaliveTime != 2*time.Hour || receiver.GRPCKeepaliveTimeout != 20*time.Second ||
		!slices.Equal(receiver.HTTPCompressionAlgorithms, []string{"identity", "gzip", "zlib", "deflate"}) ||
		receiver.TLSMinimumVersion != "1.2" || receiver.HTTPTLS.Enabled() || receiver.MemoryLimiter.Enabled() {
		t.Fatalf("receiver=%+v", receiver)
	}
	if (receiver.Batch != TracesBatch{SendBatchSize: 2000, SendBatchMaxSize: 3000, Timeout: 200 * time.Millisecond}) {
		t.Fatalf("batch=%+v", receiver.Batch)
	}
	limiter := receiver.MemoryLimiter
	if limiter.CheckInterval != time.Second || limiter.MinGCIntervalWhenSoftLimited != 10*time.Second ||
		limiter.MinGCIntervalWhenHardLimited != 0 || limiter.MaxGCIntervalWhenSoftLimited != 30*time.Second ||
		limiter.MaxGCIntervalWhenHardLimited != 30*time.Second {
		t.Fatalf("limiter=%+v", limiter)
	}
	if DefaultTracesReceiver().MaxConnections != 512 {
		t.Fatal("defaults without environment")
	}
}

func TestTracesReceiverSettingsAreRead(t *testing.T) {
	settings, err := loadMap(tracesEnvironment(map[string]string{
		"COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE": "8MB", "COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE": "512KB",
		"COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST": "50000", "COLLECTOR_TRACES_MAX_PENDING_SPANS": "100000",
		"COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS": "gzip, identity,gzip",
		"COLLECTOR_TRACES_BATCH_ENABLED":               "true", "COLLECTOR_TRACES_BATCH_TIMEOUT": "1s",
		"COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE": "100", "COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE": "0",
		"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT": "88MB", "COLLECTOR_TRACES_MEMORY_LIMITER_CHECK_INTERVAL": "250ms",
		"COLLECTOR_TRACES_HTTP_TLS_CERTIFICATE_FILE": "/tls/cert", "COLLECTOR_TRACES_HTTP_TLS_KEY_FILE": "/tls/key",
		"COLLECTOR_TRACES_HTTP_TLS_CLIENT_CA_FILE": "/tls/ca", "COLLECTOR_TRACES_TLS_MIN_VERSION": "1.3",
		"COLLECTOR_TRACES_TLS_RELOAD_INTERVAL": "5m", "COLLECTOR_TRACES_GRPC_MAX_CONNECTION_IDLE": "2h",
	}))
	if err != nil {
		t.Fatal(err)
	}
	receiver := settings.Traces.Receiver
	if receiver.HTTPMaxRequestBodySize != 8<<20 || receiver.GRPCMaxReceiveMessageSize != 512<<10 ||
		receiver.MaxSpansPerRequest != 50_000 || !slices.Equal(receiver.HTTPCompressionAlgorithms, []string{"gzip", "identity"}) ||
		!receiver.Batch.Enabled || receiver.Batch.Timeout != time.Second || receiver.Batch.SendBatchMaxSize != 0 ||
		receiver.MemoryLimiter.Limit != 88<<20 || receiver.MemoryLimiter.SpikeLimit != 17<<20 ||
		receiver.MemoryLimiter.CheckInterval != 250*time.Millisecond || receiver.HTTPTLS.ClientCAPath != "/tls/ca" ||
		receiver.TLSMinimumVersion != "1.3" || receiver.TLSReloadInterval != 5*time.Minute ||
		receiver.GRPCMaxConnectionIdle != 2*time.Hour {
		t.Fatalf("receiver=%+v", receiver)
	}
	settings, err = loadMap(tracesEnvironment(map[string]string{
		"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE": "80", "COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE": "15",
	}))
	if err != nil || settings.Traces.Receiver.MemoryLimiter.LimitPercentage != 80 {
		t.Fatalf("percentage: %v", err)
	}
}

func TestSecurityTracesReceiverRefusesUnsupportedSettings(t *testing.T) {
	for name, testCase := range map[string]struct {
		extra map[string]string
		want  string
	}{
		"zstd":            {map[string]string{"COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS": "gzip,zstd"}, "zstd, snappy and lz4 are not supported"},
		"unknown codec":   {map[string]string{"COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS": "br"}, "COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS"},
		"body size":       {map[string]string{"COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE": "1GB"}, "COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE"},
		"spans":           {map[string]string{"COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST": "0"}, "COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST"},
		"pending":         {map[string]string{"COLLECTOR_TRACES_MAX_PENDING_SPANS": "10"}, "COLLECTOR_TRACES_MAX_PENDING_SPANS"},
		"duration":        {map[string]string{"COLLECTOR_TRACES_HTTP_READ_TIMEOUT": "15"}, "COLLECTOR_TRACES_HTTP_READ_TIMEOUT"},
		"duration range":  {map[string]string{"COLLECTOR_TRACES_HTTP_READ_TIMEOUT": "1ms"}, "COLLECTOR_TRACES_HTTP_READ_TIMEOUT"},
		"duration sign":   {map[string]string{"COLLECTOR_TRACES_GRPC_KEEPALIVE_TIME": "-5m"}, "COLLECTOR_TRACES_GRPC_KEEPALIVE_TIME"},
		"tls version":     {map[string]string{"COLLECTOR_TRACES_TLS_MIN_VERSION": "1.0"}, "COLLECTOR_TRACES_TLS_MIN_VERSION"},
		"key alone":       {map[string]string{"COLLECTOR_TRACES_GRPC_TLS_KEY_FILE": "/key"}, "COLLECTOR_TRACES_GRPC_TLS_CERTIFICATE_FILE"},
		"client ca alone": {map[string]string{"COLLECTOR_TRACES_HTTP_TLS_CLIENT_CA_FILE": "/ca"}, "COLLECTOR_TRACES_HTTP_TLS_CLIENT_CA_FILE"},
		"long path":       {map[string]string{"COLLECTOR_TRACES_HTTP_TLS_CERTIFICATE_FILE": strings.Repeat("a", 5000)}, "COLLECTOR_TRACES_HTTP_TLS_CERTIFICATE_FILE"},
		"reload no tls":   {map[string]string{"COLLECTOR_TRACES_TLS_RELOAD_INTERVAL": "1m"}, "COLLECTOR_TRACES_TLS_RELOAD_INTERVAL"},
		"batch off":       {map[string]string{"COLLECTOR_TRACES_BATCH_TIMEOUT": "1s"}, "COLLECTOR_TRACES_BATCH_ENABLED=true"},
		"batch flag":      {map[string]string{"COLLECTOR_TRACES_BATCH_ENABLED": "yes"}, "COLLECTOR_TRACES_BATCH_ENABLED"},
		"batch sizes": {map[string]string{"COLLECTOR_TRACES_BATCH_ENABLED": "true", "COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE": "5000"},
			"COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE"},
		"limiter off":    {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_CHECK_INTERVAL": "1s"}, "COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT"},
		"limiter unit":   {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT": "88000KB"}, "COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT"},
		"limiter both":   {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT": "88MB", "COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE": "50"}, "not both"},
		"spike alone":    {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT": "8MB"}, "COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT"},
		"spike too high": {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT": "8MB", "COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT": "8MB"}, "must be below"},
		"spike percent":  {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE": "10"}, "COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE"},
		"percent order": {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE": "10", "COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE": "10"},
			"must be below"},
		"soft gc": {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT": "88MB", "COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_SOFT_LIMITED": "1m"},
			"MIN_GC_INTERVAL_WHEN_SOFT_LIMITED"},
		"hard gc": {map[string]string{"COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT": "88MB", "COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_HARD_LIMITED": "0s",
			"COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_HARD_LIMITED": "1s"}, "MIN_GC_INTERVAL_WHEN_HARD_LIMITED"},
	} {
		if _, err := loadMap(tracesEnvironment(testCase.extra)); err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%s: got %v, want %q", name, err, testCase.want)
		}
	}
}

func TestTracesReceiverSettingsNeedTheirReceiver(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_TRACES_BATCH_ENABLED"] = "true"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_TRACES_BATCH_ENABLED needs COLLECTOR_TRACES_ENABLED") {
		t.Errorf("without traces: %v", err)
	}
	environment = tracesEnvironment(map[string]string{"COLLECTOR_TRACES_GRPC_PORT": "0", "COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE": "8MB"})
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE needs the gRPC receiver") {
		t.Errorf("without gRPC: %v", err)
	}
	environment = tracesEnvironment(map[string]string{"COLLECTOR_TRACES_GRPC_KEEPALIVE_MIN_TIME": "5m"})
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_TRACES_GRPC_KEEPALIVE_MIN_TIME") {
		t.Errorf("unsupported Alloy setting: %v", err)
	}
}
