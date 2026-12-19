package config

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// TracesReceiver holds the limits, transport controls, batching and memory limiter of the OTLP trace
// receiver. Defaults are those of Grafana Alloy's otelcol.receiver.otlp, otelcol.processor.batch and
// otelcol.processor.memory_limiter, except where docs/README.md says otherwise.
type TracesReceiver struct {
	HTTPMaxRequestBodySize    int
	GRPCMaxReceiveMessageSize int
	MaxConcurrentRequests     int
	MaxConnections            int
	MaxSpansPerRequest        int
	MaxResourceGroups         int
	MaxPendingSpans           int
	GRPCMaxConcurrentStreams  int

	HTTPIdleTimeout       time.Duration
	HTTPReadHeaderTimeout time.Duration
	HTTPReadTimeout       time.Duration
	HTTPWriteTimeout      time.Duration
	GRPCKeepaliveTime     time.Duration
	GRPCKeepaliveTimeout  time.Duration
	GRPCMaxConnectionIdle time.Duration

	// HTTPCompressionAlgorithms are the accepted Content-Encoding values; identity is no encoding.
	HTTPCompressionAlgorithms []string

	HTTPTLS           ReceiverTLS
	GRPCTLS           ReceiverTLS
	TLSMinimumVersion string
	TLSReloadInterval time.Duration

	Batch         TracesBatch
	MemoryLimiter TracesMemoryLimiter
}

// ReceiverTLS are the PEM files of one listener. An empty Certificate leaves the listener in clear text.
type ReceiverTLS struct {
	CertificatePath string
	KeyPath         string
	ClientCAPath    string
}

// Enabled reports whether the listener serves TLS.
func (files ReceiverTLS) Enabled() bool { return files.CertificatePath != "" }

// TracesBatch combines the spans of several requests, like otelcol.processor.batch.
type TracesBatch struct {
	Enabled          bool
	SendBatchSize    int
	SendBatchMaxSize int
	Timeout          time.Duration
}

// TracesMemoryLimiter refuses trace requests while the process heap is above its soft limit, like
// otelcol.processor.memory_limiter. It is off while both limits are zero.
type TracesMemoryLimiter struct {
	CheckInterval                time.Duration
	Limit                        int64
	SpikeLimit                   int64
	LimitPercentage              int
	SpikeLimitPercentage         int
	MinGCIntervalWhenSoftLimited time.Duration
	MinGCIntervalWhenHardLimited time.Duration
	MaxGCIntervalWhenSoftLimited time.Duration
	MaxGCIntervalWhenHardLimited time.Duration
}

// Enabled reports whether a limit is configured.
func (limiter TracesMemoryLimiter) Enabled() bool {
	return limiter.Limit > 0 || limiter.LimitPercentage > 0
}

// DefaultTracesReceiver returns the defaults, for a receiver built without settings.
func DefaultTracesReceiver() TracesReceiver {
	receiver, _ := lookup(func(string) (string, bool) { return "", false }).readTracesReceiver()
	return receiver
}

var tracesReceiverNames = []string{
	"COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE", "COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE",
	"COLLECTOR_TRACES_MAX_CONCURRENT_REQUESTS", "COLLECTOR_TRACES_MAX_CONNECTIONS",
	"COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST", "COLLECTOR_TRACES_MAX_RESOURCE_GROUPS",
	"COLLECTOR_TRACES_MAX_PENDING_SPANS", "COLLECTOR_TRACES_GRPC_MAX_CONCURRENT_STREAMS",
	"COLLECTOR_TRACES_HTTP_IDLE_TIMEOUT", "COLLECTOR_TRACES_HTTP_READ_HEADER_TIMEOUT",
	"COLLECTOR_TRACES_HTTP_READ_TIMEOUT", "COLLECTOR_TRACES_HTTP_WRITE_TIMEOUT",
	"COLLECTOR_TRACES_GRPC_KEEPALIVE_TIME", "COLLECTOR_TRACES_GRPC_KEEPALIVE_TIMEOUT",
	"COLLECTOR_TRACES_GRPC_MAX_CONNECTION_IDLE", "COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS",
	"COLLECTOR_TRACES_HTTP_TLS_CERTIFICATE_FILE", "COLLECTOR_TRACES_HTTP_TLS_KEY_FILE",
	"COLLECTOR_TRACES_HTTP_TLS_CLIENT_CA_FILE", "COLLECTOR_TRACES_GRPC_TLS_CERTIFICATE_FILE",
	"COLLECTOR_TRACES_GRPC_TLS_KEY_FILE", "COLLECTOR_TRACES_GRPC_TLS_CLIENT_CA_FILE",
	"COLLECTOR_TRACES_TLS_MIN_VERSION", "COLLECTOR_TRACES_TLS_RELOAD_INTERVAL",
	"COLLECTOR_TRACES_BATCH_ENABLED", "COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE",
	"COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE", "COLLECTOR_TRACES_BATCH_TIMEOUT",
	"COLLECTOR_TRACES_MEMORY_LIMITER_CHECK_INTERVAL", "COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT",
	"COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT", "COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE",
	"COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE",
	"COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_SOFT_LIMITED",
	"COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_HARD_LIMITED",
	"COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_SOFT_LIMITED",
	"COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_HARD_LIMITED",
}

func init() {
	for _, name := range tracesReceiverNames {
		knownNames[name] = true
	}
}

// tracesReceiver reads the receiver settings into settings.Traces, and refuses them without traces.
func (environment lookup) tracesReceiver(settings *Settings) error {
	if settings.Traces == nil {
		for _, name := range tracesReceiverNames {
			if _, ok := environment(name); ok {
				return fmt.Errorf("%s needs COLLECTOR_TRACES_ENABLED=true", name)
			}
		}
		return nil
	}
	if settings.Traces.GRPCPort == 0 {
		for _, name := range tracesReceiverNames {
			if _, ok := environment(name); ok && strings.HasPrefix(name, "COLLECTOR_TRACES_GRPC_") {
				return fmt.Errorf("%s needs the gRPC receiver: COLLECTOR_TRACES_GRPC_PORT is 0", name)
			}
		}
	}
	receiver, err := environment.readTracesReceiver()
	if err != nil {
		return err
	}
	settings.Traces.Receiver = receiver
	return nil
}

// receiverReader keeps the first error, so that the settings read in one straight list.
type receiverReader struct {
	environment lookup
	err         error
}

func (reader *receiverReader) keep(err error) {
	if reader.err == nil {
		reader.err = err
	}
}

func (reader *receiverReader) integer(name string, fallback, low, high int) int {
	value, err := reader.environment.integer(name, fallback, low, high)
	reader.keep(err)
	return value
}

func (reader *receiverReader) size(name string, fallback, low, high int) int {
	value, err := reader.environment.size(name, fallback, low, high)
	reader.keep(err)
	return value
}

func (reader *receiverReader) flag(name string, fallback bool) bool {
	value, err := reader.environment.switchValue(name, fallback)
	reader.keep(err)
	return value
}

// megabytes reads a whole number of MB, as the memory limiter counts in MiB.
func (reader *receiverReader) megabytes(name string, high int64) int64 {
	value, ok, err := reader.environment.quantity(name, map[string]int64{"MB": 1 << 20}, 0, high)
	if err != nil {
		reader.keep(fmt.Errorf("%s must be a whole number of MB from 0MB to %dMB", name, high>>20))
	}
	if !ok {
		return 0
	}
	return value
}

// duration reads a whole number with ms, s, m or h, from low to high.
func (reader *receiverReader) duration(name string, fallback, low, high time.Duration) time.Duration {
	raw, ok := reader.environment(name)
	if !ok {
		return fallback
	}
	raw = strings.TrimSpace(raw)
	units := []struct {
		suffix string
		unit   time.Duration
	}{{"ms", time.Millisecond}, {"s", time.Second}, {"m", time.Minute}, {"h", time.Hour}}
	for _, unit := range units {
		digits, found := strings.CutSuffix(raw, unit.suffix)
		if !found {
			continue
		}
		number, err := strconv.ParseUint(digits, 10, 32)
		value := time.Duration(number) * unit.unit // #nosec G115 -- at most 32 bits times an hour
		if err == nil && value >= low && value <= high {
			return value
		}
		break
	}
	reader.keep(fmt.Errorf("%s must be a duration from %s to %s, for example 200ms, 30s or 5m", name, low, high))
	return fallback
}

func (reader *receiverReader) path(name string) string {
	value := reader.environment.text(name, "")
	if len(value) > 4096 {
		reader.keep(fmt.Errorf("%s is longer than 4096 characters", name))
	}
	return value
}

// supportedEncodings are the HTTP encodings the standard library can read. Alloy also accepts zstd,
// snappy and lz4, which would need a library outside the allowed dependencies.
var supportedEncodings = []string{"identity", "gzip", "zlib", "deflate"}

func (reader *receiverReader) encodings(name string) []string {
	raw := reader.environment.text(name, strings.Join(supportedEncodings, ","))
	var result []string
	for item := range strings.SplitSeq(strings.ToLower(raw), ",") {
		item = strings.TrimSpace(item)
		switch {
		case slices.Contains(result, item):
		case slices.Contains(supportedEncodings, item):
			result = append(result, item)
		case item == "zstd" || item == "snappy" || item == "lz4":
			reader.keep(fmt.Errorf("%s: zstd, snappy and lz4 are not supported; use identity, gzip, zlib or deflate", name))
		default:
			reader.keep(fmt.Errorf("%s must list identity, gzip, zlib or deflate", name))
		}
	}
	return result
}

func (reader *receiverReader) listenerTLS(protocol string) ReceiverTLS {
	prefix := "COLLECTOR_TRACES_" + protocol + "_TLS_"
	files := ReceiverTLS{
		CertificatePath: reader.path(prefix + "CERTIFICATE_FILE"),
		KeyPath:         reader.path(prefix + "KEY_FILE"),
		ClientCAPath:    reader.path(prefix + "CLIENT_CA_FILE"),
	}
	switch {
	case (files.CertificatePath == "") != (files.KeyPath == ""):
		reader.keep(fmt.Errorf("%sCERTIFICATE_FILE and %sKEY_FILE must be set together", prefix, prefix))
	case files.ClientCAPath != "" && files.CertificatePath == "":
		reader.keep(fmt.Errorf("%sCLIENT_CA_FILE needs %sCERTIFICATE_FILE and %sKEY_FILE", prefix, prefix, prefix))
	}
	return files
}

func (environment lookup) readTracesReceiver() (TracesReceiver, error) {
	reader := &receiverReader{environment: environment}
	receiver := TracesReceiver{
		HTTPMaxRequestBodySize:    reader.size("COLLECTOR_TRACES_HTTP_MAX_REQUEST_BODY_SIZE", 20<<20, 1<<10, 64<<20),
		GRPCMaxReceiveMessageSize: reader.size("COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE", 4<<20, 1<<10, 64<<20),
		MaxConcurrentRequests:     reader.integer("COLLECTOR_TRACES_MAX_CONCURRENT_REQUESTS", 3, 1, 64),
		MaxConnections:            reader.integer("COLLECTOR_TRACES_MAX_CONNECTIONS", 512, 1, 4096),
		MaxSpansPerRequest:        reader.integer("COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST", 20_000, 1, 1_000_000),
		MaxResourceGroups:         reader.integer("COLLECTOR_TRACES_MAX_RESOURCE_GROUPS", 256, 1, 4096),
		MaxPendingSpans:           reader.integer("COLLECTOR_TRACES_MAX_PENDING_SPANS", 40_000, 1, 1_000_000),
		GRPCMaxConcurrentStreams:  reader.integer("COLLECTOR_TRACES_GRPC_MAX_CONCURRENT_STREAMS", 32, 1, 1000),

		HTTPIdleTimeout:       reader.duration("COLLECTOR_TRACES_HTTP_IDLE_TIMEOUT", time.Minute, time.Second, 24*time.Hour),
		HTTPReadHeaderTimeout: reader.duration("COLLECTOR_TRACES_HTTP_READ_HEADER_TIMEOUT", time.Minute, time.Second, 10*time.Minute),
		HTTPReadTimeout:       reader.duration("COLLECTOR_TRACES_HTTP_READ_TIMEOUT", 15*time.Second, time.Second, 10*time.Minute),
		HTTPWriteTimeout:      reader.duration("COLLECTOR_TRACES_HTTP_WRITE_TIMEOUT", 30*time.Second, time.Second, 10*time.Minute),
		GRPCKeepaliveTime:     reader.duration("COLLECTOR_TRACES_GRPC_KEEPALIVE_TIME", 2*time.Hour, time.Second, 24*time.Hour),
		GRPCKeepaliveTimeout:  reader.duration("COLLECTOR_TRACES_GRPC_KEEPALIVE_TIMEOUT", 20*time.Second, time.Second, 10*time.Minute),
		GRPCMaxConnectionIdle: reader.duration("COLLECTOR_TRACES_GRPC_MAX_CONNECTION_IDLE", time.Hour, time.Second, 24*time.Hour),

		HTTPCompressionAlgorithms: reader.encodings("COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS"),
		HTTPTLS:                   reader.listenerTLS("HTTP"),
		GRPCTLS:                   reader.listenerTLS("GRPC"),
		TLSMinimumVersion:         environment.text("COLLECTOR_TRACES_TLS_MIN_VERSION", "1.2"),
		TLSReloadInterval:         reader.duration("COLLECTOR_TRACES_TLS_RELOAD_INTERVAL", 0, 0, 24*time.Hour),

		Batch: TracesBatch{
			Enabled:          reader.flag("COLLECTOR_TRACES_BATCH_ENABLED", false),
			SendBatchSize:    reader.integer("COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE", 2000, 0, 1_000_000),
			SendBatchMaxSize: reader.integer("COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE", 3000, 0, 1_000_000),
			Timeout:          reader.duration("COLLECTOR_TRACES_BATCH_TIMEOUT", 200*time.Millisecond, 0, time.Minute),
		},
		MemoryLimiter: TracesMemoryLimiter{
			CheckInterval:        reader.duration("COLLECTOR_TRACES_MEMORY_LIMITER_CHECK_INTERVAL", time.Second, 10*time.Millisecond, time.Minute),
			Limit:                reader.megabytes("COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT", 1<<40),
			SpikeLimit:           reader.megabytes("COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT", 1<<40),
			LimitPercentage:      reader.integer("COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE", 0, 0, 100),
			SpikeLimitPercentage: reader.integer("COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE", 0, 0, 100),
			MinGCIntervalWhenSoftLimited: reader.duration("COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_SOFT_LIMITED",
				10*time.Second, 0, time.Hour),
			MinGCIntervalWhenHardLimited: reader.duration("COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_HARD_LIMITED",
				0, 0, time.Hour),
			MaxGCIntervalWhenSoftLimited: reader.duration("COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_SOFT_LIMITED",
				30*time.Second, 0, time.Hour),
			MaxGCIntervalWhenHardLimited: reader.duration("COLLECTOR_TRACES_MEMORY_LIMITER_MAX_GC_INTERVAL_WHEN_HARD_LIMITED",
				30*time.Second, 0, time.Hour),
		},
	}
	if reader.err != nil {
		return TracesReceiver{}, reader.err
	}
	for _, name := range tracesReceiverNames {
		_, set := environment(name)
		switch {
		case !set:
		case strings.HasPrefix(name, "COLLECTOR_TRACES_BATCH_") && name != "COLLECTOR_TRACES_BATCH_ENABLED" && !receiver.Batch.Enabled:
			return TracesReceiver{}, fmt.Errorf("%s needs COLLECTOR_TRACES_BATCH_ENABLED=true", name)
		case strings.Contains(name, "_GC_INTERVAL_") || strings.HasSuffix(name, "_CHECK_INTERVAL"):
			if !receiver.MemoryLimiter.Enabled() {
				return TracesReceiver{}, fmt.Errorf("%s needs COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT or COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE", name)
			}
		}
	}
	if receiver.MemoryLimiter.Limit > 0 && receiver.MemoryLimiter.SpikeLimit == 0 {
		// Alloy's spike_limit defaults to 20% of limit, rounded down to whole MiB.
		receiver.MemoryLimiter.SpikeLimit = receiver.MemoryLimiter.Limit / 5 >> 20 << 20
	}
	return receiver, receiver.validate()
}

func (receiver TracesReceiver) validate() error {
	batch, limiter := receiver.Batch, receiver.MemoryLimiter
	switch {
	case len(receiver.HTTPCompressionAlgorithms) == 0:
		return errors.New("COLLECTOR_TRACES_HTTP_COMPRESSION_ALGORITHMS must list identity, gzip, zlib or deflate")
	case receiver.TLSMinimumVersion != "1.2" && receiver.TLSMinimumVersion != "1.3":
		return errors.New("COLLECTOR_TRACES_TLS_MIN_VERSION must be 1.2 or 1.3")
	case receiver.TLSReloadInterval > 0 && !receiver.HTTPTLS.Enabled() && !receiver.GRPCTLS.Enabled():
		return errors.New("COLLECTOR_TRACES_TLS_RELOAD_INTERVAL needs a receiver certificate")
	case receiver.MaxPendingSpans < receiver.MaxSpansPerRequest:
		return errors.New("COLLECTOR_TRACES_MAX_PENDING_SPANS must be at least COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST")
	case batch.SendBatchMaxSize > 0 && batch.SendBatchMaxSize < batch.SendBatchSize:
		return errors.New("COLLECTOR_TRACES_BATCH_SEND_BATCH_MAX_SIZE must be 0 or at least COLLECTOR_TRACES_BATCH_SEND_BATCH_SIZE")
	case limiter.Limit > 0 && limiter.LimitPercentage > 0:
		return errors.New("set COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT or COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE, not both")
	case limiter.SpikeLimit > 0 && limiter.Limit == 0:
		return errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT needs COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT")
	case limiter.Limit > 0 && limiter.SpikeLimit >= limiter.Limit:
		return errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT must be below COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT")
	case limiter.SpikeLimitPercentage > 0 && limiter.LimitPercentage == 0:
		return errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE needs COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE")
	case limiter.LimitPercentage > 0 && limiter.SpikeLimitPercentage >= limiter.LimitPercentage:
		return errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_SPIKE_LIMIT_PERCENTAGE must be below COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE")
	case limiter.MinGCIntervalWhenSoftLimited > limiter.MaxGCIntervalWhenSoftLimited:
		return errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_SOFT_LIMITED must not exceed the maximum")
	case limiter.MinGCIntervalWhenHardLimited > limiter.MaxGCIntervalWhenHardLimited:
		return errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_MIN_GC_INTERVAL_WHEN_HARD_LIMITED must not exceed the maximum")
	}
	return nil
}
