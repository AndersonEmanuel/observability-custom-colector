package logprocess

import (
	"encoding/hex"
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	maxAttributes          = 16
	maxAttributeBytes      = 512
	maxTotalAttributeBytes = 2048
)

// Resolve mappings once. The record path only reads the parser's value slices.
type recordAttribute struct {
	name    string
	index   int // negative for static values
	literal string
}

func (processor *Processor) prepareAttributes() {
	seen := make(map[string]bool)
	add := func(name string, index int, literal string) {
		if config.ValidLogAttribute(name) && !seen[name] {
			seen[name] = true
			processor.attributes = append(processor.attributes, recordAttribute{name, index, literal})
		}
	}
	for _, mapping := range processor.settings.StaticAttributes {
		add(mapping.Name, -1, mapping.Source)
	}
	if len(processor.settings.Attributes) == 0 {
		for index, name := range processor.fields.names {
			add(name, index, "")
		}
	} else {
		for _, mapping := range processor.settings.Attributes {
			if index, ok := processor.fields.index[mapping.Source]; ok && config.ValidLogAttribute(mapping.Source) {
				add(mapping.Name, index, "")
			}
		}
	}
}

func correlationID(value string, length int) string {
	if len(value) != length || strings.Trim(value, "0") == "" {
		return ""
	}
	if _, err := hex.DecodeString(value); err != nil {
		return ""
	}
	return strings.ToLower(value)
}

func (processor *Processor) attachAttributes(record *otlp.LogRecord, values *fieldValues, resource otlp.Resource) {
	record.Attributes, record.TraceID, record.SpanID = nil, "", ""
	for index, name := range processor.fields.names {
		if !values.present[index] {
			continue
		}
		switch strings.ToLower(name) {
		case "trace_id", "traceid":
			record.TraceID = correlationID(values.values[index], 32)
		case "span_id", "spanid":
			record.SpanID = correlationID(values.values[index], 16)
		}
	}
	remaining := maxTotalAttributeBytes
	for _, attribute := range processor.attributes {
		if len(record.Attributes) == maxAttributes {
			break
		}
		value := attribute.literal
		if attribute.index >= 0 {
			if !values.present[attribute.index] {
				continue
			}
			value = values.values[attribute.index]
		}
		if resourceContains(resource, attribute.name) {
			continue
		}
		if telemetry.SensitiveName(attribute.name) {
			value = telemetry.Redacted
		} else {
			// Remove single-line controls before masking so their removal cannot join a secret.
			value = telemetry.SanitizeLabel(telemetry.CleanLog(value), len(value))
			value = telemetry.SanitizeLabel(processor.mask(value), maxAttributeBytes)
		}
		size := len(attribute.name) + len(value)
		if size > remaining || value == "" {
			continue
		}
		remaining -= size
		record.Attributes = append(record.Attributes, otlp.String(attribute.name, strings.Clone(value)))
	}
}

func resourceContains(resource otlp.Resource, name string) bool {
	for _, attribute := range resource.Attributes {
		if strings.EqualFold(attribute.Key, name) {
			return true
		}
	}
	return false
}
