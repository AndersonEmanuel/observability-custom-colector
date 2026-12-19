// Package selfmetrics records the collector's bounded, fixed-label metrics.
package selfmetrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	metricPrefix = "log_sentinel_collector_"
	maxSeries    = 512
)

// Sample is one self metric in a form suitable for OTLP or text rendering.
type Sample struct {
	Name   string
	Labels []Label
	Value  float64
}

// Samples returns a bounded point-in-time copy for OTLP encoding.
func (registry *Registry) Samples() []Sample {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	result := make([]Sample, 0, len(registry.counters)+1)
	for seriesKey, series := range registry.counters {
		name, labels := splitKey(seriesKey)
		value := seriesValue(name, series)
		result = append(result, Sample{name, labels, value})
	}
	result = append(result, Sample{"build_info", []Label{{"version", registry.version}}, 1})
	sort.Slice(result, func(first, second int) bool { return result[first].Name < result[second].Name })
	return result
}

// Label is a fixed-word label pair.
type Label struct{ Name, Value string }

type counter struct {
	value atomic.Uint64
	gauge bool
}

// Registry is safe for concurrent use. It only accepts the fixed vocabularies in this package.
type Registry struct {
	mu       sync.Mutex
	counters map[string]*counter
	series   int
	version  string
}

// New creates an enabled registry. The version is only emitted in build_info.
func New(version string) *Registry {
	return &Registry{counters: map[string]*counter{}, version: version}
}

func key(name string, labels []Label) string {
	result := name
	for _, label := range labels {
		result += "\x00" + label.Name + "=" + label.Value
	}
	return result
}

func (registry *Registry) get(name string, labels []Label) *counter {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	seriesKey := key(name, labels)
	result := registry.counters[seriesKey]
	if result == nil && registry.series < maxSeries {
		result = &counter{}
		registry.counters[seriesKey] = result
		registry.series++
	}
	return result
}

// Add increments a fixed self-metric series. Unknown names or labels are ignored.
func (registry *Registry) Add(name string, amount uint64, labels ...Label) {
	if !valid(name, labels) {
		return
	}
	if series := registry.get(name, labels); series != nil {
		series.value.Add(amount)
	}
}

// Set records a last-value gauge or timestamp.
func (registry *Registry) Set(name string, value float64, labels ...Label) {
	if !valid(name, labels) {
		return
	}
	if series := registry.get(name, labels); series != nil {
		series.gauge = true
		series.value.Store(math.Float64bits(value))
	}
}

// SetTimestamp records a Unix timestamp in seconds.
func (registry *Registry) SetTimestamp(name string, at time.Time, labels ...Label) {
	registry.Set(name, float64(at.Unix()), labels...)
}

// Render writes Prometheus text format 0.0.4 with no untrusted values.
func (registry *Registry) Render(writer io.Writer) error {
	registry.mu.Lock()
	keys := make([]string, 0, len(registry.counters))
	for seriesKey := range registry.counters {
		keys = append(keys, seriesKey)
	}
	sort.Strings(keys)
	items := make([]Sample, 0, len(keys)+1)
	for _, seriesKey := range keys {
		metric, labels := splitKey(seriesKey)
		series := registry.counters[seriesKey]
		items = append(items, Sample{metricName(metric), labels, seriesValue(metric, series)})
	}
	version := registry.version
	registry.mu.Unlock()
	items = append(items, Sample{"build_info", []Label{{"version", version}}, 1})
	lastMetric := ""
	for _, item := range items {
		if item.Name != lastMetric {
			kind := "counter"
			if IsGauge(item.Name) {
				kind = "gauge"
			}
			if _, err := fmt.Fprintf(writer, "# TYPE %s%s %s\n", metricPrefix, item.Name, kind); err != nil {
				return err
			}
			lastMetric = item.Name
		}
		if _, err := fmt.Fprintf(writer, "%s%s %s\n", metricPrefix+item.Name, renderLabels(item.Labels), strconv.FormatFloat(item.Value, 'f', -1, 64)); err != nil {
			return err
		}
	}
	return nil
}

func splitKey(value string) (string, []Label) {
	parts := make([]string, 0, 4)
	start := 0
	for index := 0; index <= len(value); index++ {
		if index == len(value) || value[index] == '\x00' {
			parts = append(parts, value[start:index])
			start = index + 1
		}
	}
	labels := make([]Label, 0, len(parts)-1)
	for _, part := range parts[1:] {
		for index := 0; index < len(part); index++ {
			if part[index] == '=' {
				labels = append(labels, Label{part[:index], part[index+1:]})
				break
			}
		}
	}
	return parts[0], labels
}

func metricName(name string) string {
	if name == "last_success_timestamp_seconds" {
		return name
	}
	return name
}

// IsGauge reports whether a self metric is a last-value gauge.
func IsGauge(name string) bool {
	return name == "last_success_timestamp_seconds" || name == "queue_items" || name == "cycle_duration_seconds" || name == "build_info"
}

func seriesValue(name string, series *counter) float64 {
	if IsGauge(name) {
		return math.Float64frombits(series.value.Load())
	}
	return float64(series.value.Load())
}

func renderLabels(labels []Label) string {
	if len(labels) == 0 {
		return ""
	}
	result := "{"
	for index, label := range labels {
		if index > 0 {
			result += ","
		}
		result += label.Name + "=\"" + escapeLabelValue(label.Value) + "\""
	}
	return result + "}"
}

func escapeLabelValue(value string) string {
	return strings.NewReplacer("\\", "\\\\", "\"", "\\\"", "\n", "\\n").Replace(value)
}

func valid(name string, labels []Label) bool {
	allowed := map[string]bool{
		"items_sent_total": true, "items_dropped_total": true, "export_requests_total": true,
		"last_success_timestamp_seconds": true, "queue_items": true, "cycle_duration_seconds": true,
		"cycles_total": true, "trace_spans_received_total": true, "trace_spans_sampled_out_total": true,
		"log_lines_total": true,
	}
	if !allowed[name] || len(labels) > 4 {
		return false
	}
	for _, label := range labels {
		if label.Name == "" || label.Value == "" || !validLabel(label.Name, label.Value) {
			return false
		}
	}
	return true
}

func validLabel(name, value string) bool {
	allowed := map[string]map[string]bool{
		"signal":      {"metrics": true, "logs": true, "traces": true, "resources": true},
		"destination": {"central": true, "export": true},
		"reason":      {"closed": true, "queue_full": true, "request_failed": true, "canceled": true, "rejected": true},
		"result":      {"success": true, "failure": true, "received": true, "invalid": true, "sent": true, "filtered": true, "dropped": true},
		"endpoint":    {"0": true, "1": true, "2": true, "3": true},
	}
	values, known := allowed[name]
	return known && values[value]
}
