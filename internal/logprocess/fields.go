package logprocess

import (
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// fieldSet is the fixed set of fields that the parsers can extract, known from the settings, so
// that a record needs two small slices and never a map.
type fieldSet struct {
	names []string
	index map[string]int
	// sensitive fields name a credential: their decoded value is never kept.
	sensitive []bool
}

type fieldValues struct {
	values  []string
	present []bool
}

func newFieldSet(settings config.LogsProcessing) fieldSet {
	set := fieldSet{index: map[string]int{}}
	add := func(name string, sourceSensitive bool) {
		if _, duplicate := set.index[name]; duplicate {
			return
		}
		set.index[name] = len(set.names)
		set.names = append(set.names, name)
		set.sensitive = append(set.sensitive, telemetry.SensitiveName(name) || sourceSensitive)
	}
	for _, mapping := range settings.JSON.Fields {
		add(mapping.Name, sensitivePath(mapping.Source))
	}
	for _, mapping := range settings.Logfmt.Fields {
		add(mapping.Name, telemetry.SensitiveName(mapping.Source))
	}
	if settings.Regex.Expression != nil {
		for _, name := range settings.Regex.Expression.SubexpNames()[1:] {
			if name != "" {
				add(name, false)
			}
		}
	}
	return set
}

// sensitivePath reports whether any key of a dotted JSON path names a credential: the value of
// credentials.value is as secret as the value of password.
func sensitivePath(source string) bool {
	for component := range strings.SplitSeq(source, ".") {
		if telemetry.SensitiveName(component) {
			return true
		}
	}
	return false
}

func (set fieldSet) newValues() *fieldValues {
	return &fieldValues{values: make([]string, len(set.names)), present: make([]bool, len(set.names))}
}

// sourceIndex is the index of a field, or -1 for the body.
func (set fieldSet) sourceIndex(name string) int {
	if index, ok := set.index[name]; ok && name != "" {
		return index
	}
	return -1
}

func (values *fieldValues) reset() {
	for index := range values.values {
		values.values[index], values.present[index] = "", false
	}
}

// set keeps a value; a credential is replaced before anything can read it.
func (values *fieldValues) set(set fieldSet, index int, value string) {
	if set.sensitive[index] && value != "" {
		value = telemetry.Redacted
	}
	values.values[index], values.present[index] = value, true
}
