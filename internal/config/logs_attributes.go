package config

import (
	"strings"
	"unicode"
)

// ValidLogAttribute excludes identity and reserved names, including their Loki spellings.
func ValidLogAttribute(name string) bool {
	if len(name) > 64 || !extractedFieldName.MatchString(name) {
		return false
	}
	key := strings.ToLower(strings.ReplaceAll(strings.ReplaceAll(name, ".", "_"), "-", "_"))
	for _, prefix := range []string{"__", "service_", "k8s_", "log_sentinel_", "tenant", "x_scope_orgid"} {
		if strings.HasPrefix(key, prefix) {
			return false
		}
	}
	switch key {
	case "trace_id", "span_id", "traceid", "spanid", "severity_text", "severity_number":
		return false
	}
	return true
}

func (reader *processingReader) attributes(settings *LogsProcessing, produced map[string]string) {
	seen := make(map[string]bool)
	check := func(variable, name string) {
		if !ValidLogAttribute(name) || seen[name] {
			reader.fail(variable, "must use unique, non-reserved attribute names")
		}
		seen[name] = true
	}
	for _, item := range reader.list("STATIC_ATTRIBUTES") {
		name, value, found := strings.Cut(item, "=")
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if !found || value == "" || len(value) > 512 || strings.IndexFunc(value, unicode.IsControl) >= 0 {
			reader.fail("STATIC_ATTRIBUTES", "must use name=value with printable values up to 512 bytes")
		}
		check("STATIC_ATTRIBUTES", name)
		settings.StaticAttributes = append(settings.StaticAttributes, FieldMapping{Name: name, Source: value})
	}
	settings.Attributes = reader.mappings("ATTRIBUTES", func(source string) bool {
		_, ok := produced[source]
		return ok && ValidLogAttribute(source)
	})
	for _, mapping := range settings.Attributes {
		check("ATTRIBUTES", mapping.Name)
	}
	if len(seen) > 16 {
		if len(settings.StaticAttributes) > 16 {
			reader.fail("STATIC_ATTRIBUTES", "must have at most 16 items")
		}
		reader.fail("ATTRIBUTES", "must have at most 16 items including static attributes")
	}
}
