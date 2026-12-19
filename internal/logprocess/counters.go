package logprocess

import (
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// The reasons a record is dropped, a fixed vocabulary for metrics.
const (
	reasonProfile   = "profile"
	reasonMalformed = "malformed"
	reasonLevel     = "level"
	reasonDropRule  = "drop_rule"
	reasonSampling  = "sampling"
	reasonLimit     = "limit"
	reasonEmpty     = "empty"
)

// The categories of the optional masking, beside those of telemetry.MaskSecrets.
const (
	categoryCustom = "custom"
	categoryLuhn   = "luhn"
)

var (
	dropReasons      = []string{reasonProfile, reasonMalformed, reasonLevel, reasonDropRule, reasonSampling, reasonLimit, reasonEmpty}
	parseFormats     = []string{formatJSON, formatLogfmt, formatRegex, formatTimestamp}
	secretCategories = []string{
		telemetry.CategoryPrivateKey, telemetry.CategoryProviderToken, telemetry.CategoryWebhook,
		telemetry.CategoryJWT, telemetry.CategoryAuthorization, telemetry.CategoryConnectionString,
		telemetry.CategoryAssignment, telemetry.CategoryEmail, categoryCustom, categoryLuhn,
	}
)

// Counts are the processing totals since the start. The map keys are fixed words, never text
// read from a record, so they can become metric labels:
//
//	log_records_total{result="received"|"kept"}
//	log_records_dropped_total{reason}       profile, malformed, level, drop_rule, sampling, limit, empty
//	log_parse_failures_total{format}        json, logfmt, regex, timestamp
//	log_secrets_redacted_total{category}    the telemetry categories, custom, luhn
//	log_rate_limit_wait_seconds_total
type Counts struct {
	Received, Kept  uint64
	Dropped         map[string]uint64
	ParseFailures   map[string]uint64
	SecretsRedacted map[string]uint64
	RateLimitWait   time.Duration
}

type counters struct {
	received, kept atomic.Uint64
	dropped        [7]atomic.Uint64
	parseFailures  [4]atomic.Uint64
	secrets        [10]atomic.Uint64
	limitWait      atomic.Uint64
}

func indexOf(words []string, word string) int {
	for index, candidate := range words {
		if candidate == word {
			return index
		}
	}
	return -1
}

func (counters *counters) drop(reason string, amount int) {
	counters.dropped[indexOf(dropReasons, reason)].Add(uint64(amount)) // #nosec G115 -- a count
}

func (counters *counters) parseFailure(format string) {
	counters.parseFailures[indexOf(parseFormats, format)].Add(1)
}

func (counters *counters) secret(category string, amount int) {
	if index := indexOf(secretCategories, category); index >= 0 && amount > 0 {
		counters.secrets[index].Add(uint64(amount)) // #nosec G115 -- a count
	}
}

// secretCategory is the callback of telemetry.MaskSecrets.
func (counters *counters) secretCategory(category string) { counters.secret(category, 1) }

func (counters *counters) snapshot() Counts {
	result := Counts{
		Received: counters.received.Load(), Kept: counters.kept.Load(),
		Dropped: map[string]uint64{}, ParseFailures: map[string]uint64{}, SecretsRedacted: map[string]uint64{},
		RateLimitWait: time.Duration(counters.limitWait.Load()), // #nosec G115 -- a duration
	}
	for index, reason := range dropReasons {
		result.Dropped[reason] = counters.dropped[index].Load()
	}
	for index, format := range parseFormats {
		result.ParseFailures[format] = counters.parseFailures[index].Load()
	}
	for index, category := range secretCategories {
		result.SecretsRedacted[category] = counters.secrets[index].Load()
	}
	return result
}

// PublishCounts writes the processing totals into the self-metrics registry, under the names listed
// on Counts. It does nothing without a processor or a registry.
func (processor *Processor) PublishCounts(registry *selfmetrics.Registry) {
	if processor == nil || registry == nil {
		return
	}
	counts := processor.Counts()
	registry.SetTotal("log_records_total", float64(counts.Received), selfmetrics.Label{Name: "result", Value: "received"})
	registry.SetTotal("log_records_total", float64(counts.Kept), selfmetrics.Label{Name: "result", Value: "kept"})
	for _, reason := range dropReasons {
		registry.SetTotal("log_records_dropped_total", float64(counts.Dropped[reason]), selfmetrics.Label{Name: "reason", Value: reason})
	}
	for _, format := range parseFormats {
		registry.SetTotal("log_parse_failures_total", float64(counts.ParseFailures[format]), selfmetrics.Label{Name: "format", Value: format})
	}
	for _, category := range secretCategories {
		registry.SetTotal("log_secrets_redacted_total", float64(counts.SecretsRedacted[category]),
			selfmetrics.Label{Name: "category", Value: category})
	}
	registry.SetTotal("log_rate_limit_wait_seconds_total", counts.RateLimitWait.Seconds())
}
