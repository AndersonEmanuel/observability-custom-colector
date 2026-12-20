// Package logprocess is the fixed, configurable processing of container log records, the built-in
// counterpart of Alloy's loki.process stages and loki.secretfilter. There is no pipeline language:
// the order is fixed and each step is switched on by a COLLECTOR_LOGS_* setting.
//
// Order: cleaning, profile, extraction (JSON, logfmt, RE2), severity, application timestamp, drop
// rules, sampling, rate limit, body selection, masking. Log text is untrusted: every input, map,
// pattern and wait is bounded, and nothing read from a record is ever logged or used as a metric
// label.
package logprocess

import (
	"strings"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// Trusted resource attributes that profiles and per-label limits select on.
const (
	namespaceAttribute = "k8s.namespace.name"
	podAttribute       = "k8s.pod.name"
	containerAttribute = "k8s.container.name"
)

// Processor processes the records of one container at a time. It is safe for concurrent use.
type Processor struct {
	settings   config.LogsProcessing
	attributes []recordAttribute
	fields     fieldSet
	parsers    []parser
	// levelFields are the indexes of the extracted fields that may hold the level.
	levelFields []int
	output      int
	timestamp   *timestampParser
	dropRules   []dropRule
	limiter     *limiter
	sampling    *config.Sampling
	// needsIdentity is whether profiles, timestamps, sampling or limits read the resource.
	needsIdentity bool
	samplingMin   int32
	counters      *counters

	now   func() time.Time
	sleep func(time.Duration, <-chan struct{}) bool

	closeOnce sync.Once
	closed    chan struct{}
}

// New builds a Processor from validated settings (config.Load checks them).
func New(settings config.LogsProcessing) *Processor {
	processor := &Processor{
		settings: settings,
		counters: &counters{},
		now:      time.Now,
		sleep:    sleepUnlessClosed,
		closed:   make(chan struct{}),
		output:   -1,
	}
	processor.fields = newFieldSet(settings)
	processor.prepareAttributes()
	processor.parsers = newParsers(settings, processor.fields)
	for _, name := range settings.Level.Fields {
		if index, ok := processor.fields.index[name]; ok {
			processor.levelFields = append(processor.levelFields, index)
		}
	}
	if index, ok := processor.fields.index[settings.OutputSource]; ok {
		processor.output = index
	}
	if settings.Timestamp.Source != "" {
		processor.timestamp = newTimestampParser(settings.Timestamp, processor.fields.index[settings.Timestamp.Source])
	}
	for _, rule := range settings.DropRules {
		processor.dropRules = append(processor.dropRules, newDropRule(rule, processor.fields))
	}
	if settings.Limit != nil {
		processor.limiter = newLimiter(*settings.Limit)
	}
	if settings.Sampling != nil {
		processor.sampling = settings.Sampling
		processor.samplingMin = severityNumber(settings.Sampling.KeepMinimumLevel)
	}
	processor.needsIdentity = len(settings.Profiles) > 0 || processor.timestamp != nil ||
		processor.limiter != nil || processor.sampling != nil
	return processor
}

// Close releases the records that wait for the rate limit; later calls do not wait.
func (processor *Processor) Close() {
	processor.closeOnce.Do(func() { close(processor.closed) })
}

// Counts returns the totals of the processing so far.
func (processor *Processor) Counts() Counts { return processor.counters.snapshot() }

// MasksRecords reports that Process masks every record it returns with telemetry.MaskLog, last.
func (processor *Processor) MasksRecords() bool { return true }

// Process filters and transforms the records of one container in place and returns the records
// to send. resource is the trusted identity of the container.
func (processor *Processor) Process(records []otlp.LogRecord, resource otlp.Resource) []otlp.LogRecord {
	if len(records) == 0 {
		return records
	}
	var identity identity // only built when a setting reads it: it costs a map per call
	if processor.needsIdentity {
		identity = newIdentity(resource)
	}
	profile := processor.profile(identity)
	processor.counters.received.Add(uint64(len(records)))
	if profile != nil && profile.Action == "drop" {
		processor.counters.drop(reasonProfile, len(records))
		return records[:0]
	}
	output := processor.output
	if profile != nil && profile.OutputSource != "" {
		output = processor.fields.index[profile.OutputSource]
	}
	values := processor.fields.newValues()
	occurrences := newOccurrences()
	kept := records[:0]
	for _, record := range records {
		record.Body.StringValue = telemetry.CleanLog(record.Body.StringValue)
		values.reset()
		if !processor.extract(record.Body.StringValue, values, profile) {
			processor.counters.drop(reasonMalformed, 1)
			continue
		}
		if !processor.severity(&record, values) {
			processor.counters.drop(reasonLevel, 1)
			continue
		}
		if processor.timestamp != nil {
			processor.applyTimestamp(&record, values, identity)
		}
		if processor.dropped(record, values) {
			processor.counters.drop(reasonDropRule, 1)
			continue
		}
		if !processor.sampled(record, identity, occurrences) {
			processor.counters.drop(reasonSampling, 1)
			continue
		}
		if processor.limiter != nil && !processor.admit(identity) {
			processor.counters.drop(reasonLimit, 1)
			continue
		}
		if output >= 0 && values.present[output] && values.values[output] != "" {
			record.Body.StringValue = values.values[output] // cleaned and masked below
		}
		record.Body.StringValue = processor.mask(record.Body.StringValue)
		if strings.TrimSpace(record.Body.StringValue) == "" {
			processor.counters.drop(reasonEmpty, 1)
			continue
		}
		processor.attachAttributes(&record, values, resource)
		kept = append(kept, record)
	}
	processor.counters.kept.Add(uint64(len(kept)))
	return kept
}

// extract runs the parsers that the profile allows. It reports false when the record must be
// dropped as malformed JSON.
func (processor *Processor) extract(body string, values *fieldValues, profile *config.LogsProfile) bool {
	for _, parser := range processor.parsers {
		if profile != nil && profile.Format != "" && profile.Format != parser.format() {
			continue
		}
		source, ok := body, true
		if index := parser.sourceIndex(); index >= 0 {
			source, ok = values.values[index], values.present[index]
		}
		if !ok {
			continue
		}
		if !parser.parse(source, values) {
			processor.counters.parseFailure(parser.format())
			if parser.dropMalformed() {
				return false
			}
		}
	}
	return true
}

// mask applies the optional replacement and redactions, then the mandatory masking, which has the
// last word on what leaves the collector.
func (processor *Processor) mask(body string) string {
	settings := processor.settings
	if settings.Replace != nil {
		body = telemetry.ReplaceLiteral(body, settings.Replace.Expression, settings.Replace.Value)
	}
	if len(settings.Redactions) > 0 {
		var replaced int
		body, replaced = telemetry.MaskExpressions(body, settings.Redactions)
		processor.counters.secret(categoryCustom, replaced)
	}
	if settings.Luhn != nil {
		var replaced int
		body, replaced = telemetry.MaskLuhn(body, settings.Luhn.MinimumLength, settings.Luhn.Delimiters, settings.Luhn.Replacement)
		processor.counters.secret(categoryLuhn, replaced)
	}
	return strings.TrimRight(telemetry.MaskLog(telemetry.CleanLog(body), processor.counters.secretCategory), " \t\r\n")
}

func sleepUnlessClosed(duration time.Duration, closed <-chan struct{}) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-closed:
		return false
	}
}
