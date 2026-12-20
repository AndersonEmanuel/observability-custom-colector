package config

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// DeliveryOptions are the export delivery settings added to match Grafana Alloy's loki.write and
// the OpenTelemetry exporter helper. They are embedded in Destination.
type DeliveryOptions struct {
	// Name is an optional stable identity for the disk queue; without it the identity comes from
	// the URL and the tenant, as in Alloy's WAL.
	Name string
	// Protocol is otlp_http or, for logs only, loki_push (Loki JSON push API).
	Protocol string
	// ExternalLabelsPath is a file of name=value lines added to every log stream (logs only).
	ExternalLabelsPath string
	// BatchSize and BatchWait group logs into requests per destination (logs only).
	BatchSize int
	BatchWait time.Duration
	// MaxStreams limits the streams of one log request; 0 means no limit (logs only).
	MaxStreams int
	// QueueMaxItems bounds the queued batches of one destination.
	QueueMaxItems int
	// RetryMaxRetries is the total number of HTTP attempts; 0 means bounded by the elapsed time.
	RetryMaxRetries int
	// QueueDrainTimeout bounds how long Close keeps sending queued data.
	QueueDrainTimeout time.Duration
	// WALMaxSegmentAge is the age after which a record of the disk queue is discarded.
	WALMaxSegmentAge time.Duration
	// RetryOnHTTP429, QueueBlockOnOverflow and EnableHTTP2 are Alloy's switches.
	RetryOnHTTP429, QueueBlockOnOverflow, EnableHTTP2 bool
}

var (
	commonDeliveryProperties = []string{"NAME", "QUEUE_MAX_ITEMS", "QUEUE_DRAIN_TIMEOUT", "QUEUE_BLOCK_ON_OVERFLOW",
		"WAL_ENABLED", "WAL_MAX_SEGMENT_AGE", "ENABLE_HTTP2", "RETRY_ON_HTTP_429", "RETRY_MAX_RETRIES"}
	logDeliveryProperties = []string{"PROTOCOL", "EXTERNAL_LABELS_FILE", "BATCH_SIZE", "BATCH_WAIT", "MAX_STREAMS"}
)

// signalDefaults are the defaults of the destination settings that differ per signal: logs follow
// Alloy's loki.write, traces Alloy's otelcol exporter, metrics keep the exporter helper values.
var signalDefaults = map[string]map[string]string{
	"LOGS": {"TIMEOUT": "10s", "RETRY_INITIAL_INTERVAL": "500ms", "RETRY_MAX_INTERVAL": "5m",
		"RETRY_MAX_ELAPSED_TIME": "0s", "RETRY_MAX_RETRIES": "10", "SENDERS": "1", "QUEUE_MAX_SIZE": "10MB",
		"QUEUE_MAX_ITEMS": "4096"},
	"TRACES": {"TIMEOUT": "30s", "RETRY_INITIAL_INTERVAL": "5s", "RETRY_MAX_INTERVAL": "30s",
		"RETRY_MAX_ELAPSED_TIME": "5m", "RETRY_MAX_RETRIES": "0", "SENDERS": "10", "QUEUE_MAX_SIZE": "4MB",
		"QUEUE_MAX_ITEMS": "1000"},
	"METRICS": {"TIMEOUT": "30s", "RETRY_INITIAL_INTERVAL": "5s", "RETRY_MAX_INTERVAL": "30s",
		"RETRY_MAX_ELAPSED_TIME": "5m", "RETRY_MAX_RETRIES": "0", "SENDERS": "4", "QUEUE_MAX_SIZE": "4MB",
		"QUEUE_MAX_ITEMS": "4096"},
}

// minimumShardBytes is the smallest queue share of one sender.
const minimumShardBytes = 64 << 10

func deliveryProperties(signal string, properties []string) []string {
	result := append(append([]string(nil), properties...), commonDeliveryProperties...)
	if signal == "LOGS" {
		result = append(result, logDeliveryProperties...)
	}
	return result
}

// hasExportURL accepts the single URL or the first indexed one.
func (environment lookup) hasExportURL(signal string) bool {
	prefix := "COLLECTOR_" + signal + "_EXPORT_"
	return environment.text(prefix+"URL", "") != "" || environment.text(prefix+"0_URL", "") != ""
}

type resolveSetting func(property, fallback string) (string, string)

// signalOf returns LOGS, TRACES or METRICS from a setting prefix.
func signalOf(prefix string) string {
	for _, signal := range []string{"LOGS", "TRACES", "METRICS"} {
		if strings.HasPrefix(prefix, "COLLECTOR_"+signal+"_") {
			return signal
		}
	}
	return "METRICS"
}

// withSignalDefaults replaces the fallback of a property with the default of its signal.
func withSignalDefaults(resolve resolveSetting, signal string) resolveSetting {
	defaults := signalDefaults[signal]
	return func(property, fallback string) (string, string) {
		if value, ok := defaults[property]; ok {
			fallback = value
		}
		return resolve(property, fallback)
	}
}

// delivery reads the DeliveryOptions of one destination.
func delivery(destination Destination, resolve resolveSetting, prefix string) (Destination, error) {
	signal := signalOf(prefix)
	options := &destination.DeliveryOptions
	var err error
	fail := func(name, property, rule string) {
		if name == "" {
			name = prefix + property
		}
		if err == nil {
			err = fmt.Errorf("%s %s", name, rule)
		}
	}
	number := func(property string, minimum, maximum int) int {
		raw, name := resolve(property, "0")
		value, parseError := strconv.Atoi(raw)
		if parseError != nil || value < minimum || value > maximum {
			fail(name, property, fmt.Sprintf("must be a whole number from %d to %d", minimum, maximum))
		}
		return value
	}
	duration := func(property, fallback string, minimum, maximum time.Duration) time.Duration {
		raw, name := resolve(property, fallback)
		value, parseError := time.ParseDuration(raw)
		if parseError != nil || value < minimum || value > maximum {
			fail(name, property, fmt.Sprintf("must be a duration from %s to %s", minimum, maximum))
		}
		return value
	}
	flag := func(property string, fallback bool) bool {
		raw, name := resolve(property, strconv.FormatBool(fallback))
		if raw != "true" && raw != "false" {
			fail(name, property, "must be true or false")
		}
		return raw == "true"
	}
	options.EnableHTTP2 = flag("ENABLE_HTTP2", true)
	options.QueueBlockOnOverflow = flag("QUEUE_BLOCK_ON_OVERFLOW", true)
	options.RetryOnHTTP429 = flag("RETRY_ON_HTTP_429", true)
	options.QueueMaxItems = number("QUEUE_MAX_ITEMS", 1, 16384)
	if options.QueueMaxItems < destination.Senders {
		_, itemsName := resolve("QUEUE_MAX_ITEMS", "")
		fail(itemsName, "QUEUE_MAX_ITEMS", "must be at least the number of senders")
	}
	options.RetryMaxRetries = number("RETRY_MAX_RETRIES", 0, 1000)
	if options.RetryMaxRetries == 0 && destination.RetryEnabled && destination.RetryMaxElapsedTime == 0 {
		_, name := resolve("RETRY_MAX_RETRIES", "")
		fail(name, "RETRY_MAX_RETRIES", "must be at least 1 when the retry elapsed time is 0s")
	}
	options.QueueDrainTimeout = duration("QUEUE_DRAIN_TIMEOUT", "15s", 0, 5*time.Minute)
	options.WALMaxSegmentAge = duration("WAL_MAX_SEGMENT_AGE", "1h", time.Minute, 30*24*time.Hour)
	walEnabled := flag("WAL_ENABLED", destination.QueueDirectory != "")
	if walEnabled != (destination.QueueDirectory != "") {
		_, name := resolve("WAL_ENABLED", "")
		fail(name, "WAL_ENABLED", "must match whether a QUEUE_DIRECTORY is set")
	}
	name, nameSetting := resolve("NAME", "")
	if len(name) > 128 || strings.ContainsFunc(name, func(character rune) bool { return character < 33 || character > 126 }) {
		fail(nameSetting, "NAME", "must be at most 128 printable ASCII characters without spaces")
	}
	options.Name = name
	if destination.Senders > 0 && destination.QueueMaxSize/destination.Senders < minimumShardBytes {
		_, sizeName := resolve("QUEUE_MAX_SIZE", "")
		fail(sizeName, "QUEUE_MAX_SIZE", "divided by the senders must be at least 64KB")
	}
	options.Protocol = "otlp_http"
	if signal == "LOGS" {
		options.BatchWait = duration("BATCH_WAIT", "1s", 0, time.Minute)
		options.MaxStreams = number("MAX_STREAMS", 0, 4096)
		raw, sizeName := resolve("BATCH_SIZE", "1MB")
		size, parseError := parseSize(raw)
		if parseError != nil || size < 1<<10 || size > 4<<20 {
			fail(sizeName, "BATCH_SIZE", "must be a size from 1KB to 4MB")
		}
		options.BatchSize = size
		var protocolName string
		options.Protocol, protocolName = resolve("PROTOCOL", "otlp_http")
		if options.Protocol != "otlp_http" && options.Protocol != "loki_push" {
			fail(protocolName, "PROTOCOL", "must be otlp_http or loki_push")
		}
		var labelsName string
		options.ExternalLabelsPath, labelsName = resolve("EXTERNAL_LABELS_FILE", "")
		if len(options.ExternalLabelsPath) > 4096 || strings.IndexByte(options.ExternalLabelsPath, 0) >= 0 {
			fail(labelsName, "EXTERNAL_LABELS_FILE", "is invalid")
		}
	}
	return destination, err
}

// deliveryLimits reads the exporter-wide memory budget and enforces the master external switch.
func (environment lookup) deliveryLimits(result *Export, configured bool) error {
	const memory = "COLLECTOR_EXPORT_MEMORY_MAX_SIZE"
	if _, present := environment(memory); present && !configured {
		return errors.New(memory + " has no effect without an export URL")
	}
	if raw := environment.text(memory, ""); raw != "" {
		size, err := parseSize(raw)
		if err != nil || size < 4<<20 || size > 4<<30 {
			return errors.New(memory + " must be a size from 4MB to 4GB")
		}
		result.MemoryMaxSize = size
	}
	for _, property := range append(append([]string(nil), commonDeliveryProperties...), logDeliveryProperties...) {
		name := "COLLECTOR_EXPORT_" + property
		if _, present := environment(name); !present {
			continue
		}
		if !configured {
			return errors.New(name + " has no effect without an export URL")
		}
		if containsProperty(logDeliveryProperties, property) && len(result.Destinations[0]) == 0 {
			return errors.New(name + " has no effect without a logs export URL")
		}
	}
	if !result.AllowExternal {
		for _, signal := range []string{"LOGS", "TRACES", "METRICS"} {
			for _, infix := range []string{"", "0_", "1_", "2_", "3_"} {
				name := "COLLECTOR_" + signal + "_EXPORT_" + infix + "ALLOW_EXTERNAL"
				if environment.text(name, "") == "true" {
					return fmt.Errorf("%s requires COLLECTOR_EXPORT_ALLOW_EXTERNAL=true", name)
				}
			}
		}
	}
	return nil
}

func containsProperty(properties []string, property string) bool {
	for _, candidate := range properties {
		if candidate == property {
			return true
		}
	}
	return false
}
