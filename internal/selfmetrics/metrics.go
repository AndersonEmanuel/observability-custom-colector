// Package selfmetrics records the collector's bounded, fixed-label metrics.
package selfmetrics

import (
	"fmt"
	"io"
	"math"
	"runtime"
	"slices"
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
	maxLabels    = 4
)

// Sample is one self metric in a form suitable for OTLP or text rendering.
type Sample struct {
	Name   string
	Labels []Label
	Value  float64
}

// Label is a fixed-word label pair.
type Label struct{ Name, Value string }

// Kind is how a self metric accumulates.
type Kind int

// The kinds of self metric.
const (
	Counter Kind = iota
	Gauge
)

// Descriptor declares one self metric: validation, exposition and OTLP encoding all come from it.
type Descriptor struct {
	Name   string
	Help   string
	Kind   Kind
	Labels []string
}

// descriptors are every self metric the registry accepts.
var descriptors = indexDescriptors([]Descriptor{
	{"items_sent_total", "Items delivered.", Counter, []string{"signal", "destination", "endpoint"}},
	{"items_dropped_total", "Items lost, by reason.", Counter, []string{"signal", "destination", "endpoint", "reason"}},
	{"export_requests_total", "Export requests, by result.", Counter, []string{"signal", "destination", "endpoint", "result"}},
	{"last_success_timestamp_seconds", "Unix time of the last delivery.", Gauge, []string{"signal", "destination", "endpoint"}},
	{"queue_items", "Items waiting for delivery.", Gauge, []string{"signal", "destination", "endpoint"}},
	{"cycle_duration_seconds", "Duration of the last sampling cycle.", Gauge, nil},
	{"collection_duration_seconds", "Duration of the last sampling cycle.", Gauge, nil},
	{"cycles_total", "Sampling cycles, by result.", Counter, []string{"result"}},
	{"trace_spans_received_total", "Trace spans, by result.", Counter, []string{"result"}},
	{"trace_spans_repaired_total", "Trace spans repaired, by reason.", Counter, []string{"reason"}},
	{"trace_spans_sampled_out_total", "Trace spans left out by sampling.", Counter, nil},
	{"trace_requests_refused_total", "Trace requests not accepted, by reason.", Counter, []string{"reason"}},
	{"trace_batches_sent_total", "Trace batches sent, by what triggered them.", Counter, []string{"trigger"}},
	{"trace_batch_spans_total", "Spans in the trace batches sent.", Counter, nil},
	{"log_lines_total", "Log lines, by result.", Counter, []string{"result"}},
	{"log_records_total", "Log records processed, by result.", Counter, []string{"result"}},
	{"log_records_dropped_total", "Log records dropped by processing, by reason.", Counter, []string{"reason"}},
	{"log_parse_failures_total", "Log records whose parsing failed, by format.", Counter, []string{"format"}},
	{"log_secrets_redacted_total", "Secrets redacted in log records, by category.", Counter, []string{"category"}},
	{"log_rate_limit_wait_seconds_total", "Time log records waited for the rate limit.", Counter, nil},
	{"log_streams_open", "Container log streams open.", Gauge, nil},
	{"log_stream_reconnects_total", "Container log streams reopened.", Counter, nil},
	{"log_stream_stalls_total", "Silent container log streams reopened by the rotation check.", Counter, nil},
	{"log_stream_failures_total", "Container log streams that failed to open, by reason.", Counter, []string{"reason"}},
	{"log_streams_rotated_total", "Container log streams that gave their slot to a waiting container.", Counter, nil},
	{"log_missed_restarts_total", "Container restarts whose previous run could not be read.", Counter, nil},
	{"log_previous_reads_total", "Reads of the previous run after a restart, by result.", Counter, []string{"result"}},
	{"log_private_keys_unterminated_total", "Private keys cut off because they never ended.", Counter, nil},
	{"log_targets_invalid_total", "Containers skipped because their identity was invalid.", Counter, nil},
	{"log_targets_skipped_total", "Containers beyond the log target limit.", Counter, nil},
	{"log_positions_write_failures_total", "Failed writes of the positions file.", Counter, nil},
	{"log_targets_discovered", "Containers whose logs are read.", Gauge, nil},
	{"log_targets_waiting", "Containers waiting for a free stream.", Gauge, nil},
	{"log_streams_forbidden", "Containers whose logs are refused.", Gauge, nil},
	{"log_source_lag_seconds", "Age of the oldest unsent log position.", Gauge, nil},
	{"log_buffer_bytes", "Bytes of log records waiting for the batcher.", Gauge, nil},
	{"log_buffer_records", "Log records waiting for the batcher.", Gauge, nil},
	{"log_positions_entries", "Containers with a stored log position.", Gauge, nil},
	{"namespaces_configured", "Namespaces in the settings.", Gauge, nil},
	{"namespaces_readable", "Namespaces whose pods are known and fresh.", Gauge, nil},
	{"namespaces_metrics_available", "Namespaces metrics-server answered for.", Gauge, nil},
	{"namespaces_metrics_unavailable", "Readable namespaces metrics-server did not answer for.", Gauge, nil},
	{"collection_complete", "1 when every source was read completely.", Gauge, nil},
	{"usage_missing_total", "Running containers without a usage measurement.", Counter, []string{"reason"}},
	{"metric_points_dropped_total", "Metric points left out of a cycle.", Counter, []string{"reason"}},
	{"kubernetes_requests_total", "Kubernetes API requests of discovery.", Counter, []string{"operation", "result"}},
	{"kubernetes_watch_streams", "Watches open.", Gauge, nil},
	{"kubernetes_watch_reconnects_total", "Watches that ended and were opened again.", Counter, nil},
	{"kubernetes_watch_events_total", "Watch events, by type.", Counter, []string{"type"}},
	{"kubernetes_watch_relists_total", "Sources listed again after their first list.", Counter, nil},
	{"kubernetes_watch_expired_total", "Watches whose resource version expired (410 Gone).", Counter, nil},
	{"kubernetes_cache_objects", "Objects held by discovery.", Gauge, nil},
	{"kubernetes_cache_bytes", "Bytes held by discovery, as projected.", Gauge, nil},
	{"kubernetes_objects_skipped_total", "Objects left out, by reason.", Counter, []string{"reason"}},
	{"kubernetes_discovery_synced", "1 when every configured namespace has fresh pods.", Gauge, nil},
	{"kubernetes_discovery_sources", "Discovery sources, by mode.", Gauge, []string{"mode"}},
	{"kubernetes_forbidden_namespaces", "Namespaces the service account may not read.", Gauge, nil},
	{"component_healthy", "1 when the component is healthy.", Gauge, []string{"component"}},
	{"self_metrics_rejected_total", "Self metric updates refused as unregistered.", Counter, nil},
})

func indexDescriptors(list []Descriptor) map[string]Descriptor {
	result := make(map[string]Descriptor, len(list))
	for _, descriptor := range list {
		result[descriptor.Name] = descriptor
	}
	return result
}

// Descriptors returns every registered self metric, by name.
func Descriptors() []Descriptor {
	result := make([]Descriptor, 0, len(descriptors))
	for _, descriptor := range descriptors {
		result = append(result, descriptor)
	}
	sort.Slice(result, func(first, second int) bool { return result[first].Name < result[second].Name })
	return result
}

// labelValues are the words each label may take.
var labelValues = map[string][]string{
	"signal":      {"metrics", "logs", "traces", "resources"},
	"destination": {"central", "export"},
	"reason": {"forbidden", "not_found", "closed", "queue_full", "request_failed", "canceled", "rejected", "corrupt", "disk_error",
		"expired", "absent", "invalid_quantity", "source_unavailable", "stale", "capacity", "malformed",
		// traces: why a request was refused
		"unknown_sender", "namespace_not_allowed", "busy", "pending_limit", "not_admitted", "memory_limit", "invalid_parent",
		// logs: why processing dropped a record
		"profile", "level", "drop_rule", "sampling", "limit", "empty"},
	"result":  {"success", "failure", "received", "invalid", "sent", "filtered", "dropped", "kept", "truncated", "partial"},
	"trigger": {"size", "timeout", "shutdown"},
	"format":  {"json", "logfmt", "regex", "timestamp"},
	"category": {"private_key", "provider_token", "webhook", "jwt", "authorization", "connection_string",
		"assignment", "email", "custom", "luhn"},
	"endpoint":  {"0", "1", "2", "3"},
	"operation": {"list", "watch"},
	"type":      {"added", "modified", "deleted", "bookmark", "error"},
	"mode":      {"watch", "poll"},
	"component": {"configuration", "discovery", "usage_collection", "metrics_delivery", "logs", "log_streaming",
		"trace_receiver", "central_delivery"},
}

type counter struct {
	value atomic.Uint64
	gauge bool
}

// Registry is safe for concurrent use. It only accepts the descriptors and fixed vocabularies of
// this package; anything else is refused and counted in self_metrics_rejected_total.
type Registry struct {
	mu       sync.Mutex
	counters map[string]*counter
	series   int
	version  string
	cluster  string
	rejected atomic.Uint64
}

// New creates an enabled registry. The version is only emitted in build_info.
func New(version string) *Registry {
	return NewForCluster(version, "")
}

// NewForCluster attaches the configured cluster name to every sample.
func NewForCluster(version, cluster string) *Registry {
	return &Registry{counters: map[string]*counter{}, version: version, cluster: cluster}
}

// Cluster returns the configured cluster name for supplemental self metrics.
func (registry *Registry) Cluster() string {
	return registry.cluster
}

func key(name string, labels []Label) string {
	result := name
	// Use descriptor order, including when optional labels are omitted.
	for _, declared := range descriptors[name].Labels {
		for _, label := range labels {
			if declared == label.Name {
				result += "\x00" + label.Name + "=" + label.Value
				break
			}
		}
	}
	return result
}

func (registry *Registry) get(name string, labels []Label, gauge bool) *counter {
	seriesKey := key(name, labels)
	registry.mu.Lock()
	defer registry.mu.Unlock()
	result := registry.counters[seriesKey]
	if result == nil && registry.series < maxSeries {
		result = &counter{gauge: gauge}
		registry.counters[seriesKey] = result
		registry.series++
	}
	if result == nil {
		registry.rejected.Add(1)
	}
	return result
}

// Add increments a counter. An unregistered name, a gauge, or a label outside the vocabulary is
// refused and counted.
func (registry *Registry) Add(name string, amount uint64, labels ...Label) {
	registry.ResolveCounter(name, labels...).Add(amount)
}

// CounterHandle increments a validated series without another registry lookup.
// Its zero value discards updates.
type CounterHandle struct{ series *counter }

func (handle CounterHandle) Add(amount uint64) {
	if handle.series != nil {
		handle.series.value.Add(amount)
	}
}

// ResolveCounter registers a fixed series once for frequent updates.
func (registry *Registry) ResolveCounter(name string, labels ...Label) CounterHandle {
	if registry == nil || !registry.accepts(name, Counter, labels) {
		return CounterHandle{}
	}
	return CounterHandle{registry.get(name, labels, false)}
}

// Set records a last-value gauge or timestamp.
func (registry *Registry) Set(name string, value float64, labels ...Label) {
	if !registry.accepts(name, Gauge, labels) {
		return
	}
	if series := registry.get(name, labels, true); series != nil {
		series.value.Store(math.Float64bits(value))
	}
}

// SetTotal records the total of a counter that is kept elsewhere, such as the counts of a
// processor since the start. The caller keeps it monotonic; a series is either added to or set.
func (registry *Registry) SetTotal(name string, total float64, labels ...Label) {
	if !registry.accepts(name, Counter, labels) {
		return
	}
	if series := registry.get(name, labels, true); series != nil {
		series.value.Store(math.Float64bits(total))
	}
}

// SetTimestamp records a Unix timestamp in seconds.
func (registry *Registry) SetTimestamp(name string, at time.Time, labels ...Label) {
	registry.Set(name, float64(at.Unix()), labels...)
}

func (registry *Registry) accepts(name string, kind Kind, labels []Label) bool {
	descriptor, known := descriptors[name]
	if known && descriptor.Kind == kind && valid(name, labels) {
		return true
	}
	registry.rejected.Add(1)
	return false
}

// Samples returns a bounded point-in-time copy for OTLP encoding: the series, the runtime and
// process metrics, and build_info.
func (registry *Registry) Samples() []Sample {
	result := registry.copySeries()
	result = append(result, runtimeSamples()...)
	result = append(result, Sample{"build_info", []Label{{"version", registry.version}}, 1})
	sort.SliceStable(result, func(first, second int) bool { return result[first].Name < result[second].Name })
	return registry.withCluster(result)
}

func (registry *Registry) withCluster(samples []Sample) []Sample {
	if registry.cluster != "" {
		for index := range samples {
			samples[index].Labels = append(samples[index].Labels, Label{"cluster", registry.cluster})
		}
	}
	return samples
}

// copySeries copies the registered series, sorted by key, with the rejection count.
func (registry *Registry) copySeries() []Sample {
	type entry struct {
		key   string
		value float64
	}
	registry.mu.Lock()
	entries := make([]entry, 0, len(registry.counters))
	for seriesKey, series := range registry.counters {
		entries = append(entries, entry{seriesKey, seriesValue(series)})
	}
	registry.mu.Unlock()
	slices.SortFunc(entries, func(first, second entry) int { return strings.Compare(first.key, second.key) })
	result := make([]Sample, 0, len(entries)+1)
	for _, item := range entries {
		name, labels := splitKey(item.key)
		result = append(result, Sample{name, labels, item.value})
	}
	if rejected := registry.rejected.Load(); rejected > 0 {
		result = append(result, Sample{"self_metrics_rejected_total", nil, float64(rejected)})
	}
	return result
}

// Render writes Prometheus text format 0.0.4 with no untrusted values. The runtime and process
// metrics have their usual go_ and process_ names.
func (registry *Registry) Render(writer io.Writer) error {
	items := registry.copySeries()
	items = append(items, Sample{"build_info", []Label{{"version", registry.version}, {"goversion", runtime.Version()}}, 1})
	sort.SliceStable(items, func(first, second int) bool { return items[first].Name < items[second].Name })
	if err := renderFamilies(writer, metricPrefix, registry.withCluster(items)); err != nil {
		return err
	}
	return renderFamilies(writer, "", registry.withCluster(runtimeSamples()))
}

func renderFamilies(writer io.Writer, prefix string, items []Sample) error {
	lastMetric := ""
	for _, item := range items {
		if item.Name != lastMetric {
			kind, help := "counter", Help(item.Name)
			if IsGauge(item.Name) {
				kind = "gauge"
			}
			if _, err := fmt.Fprintf(writer, "# HELP %s%s %s\n# TYPE %s%s %s\n", prefix, item.Name, help,
				prefix, item.Name, kind); err != nil {
				return err
			}
			lastMetric = item.Name
		}
		if _, err := fmt.Fprintf(writer, "%s%s %s\n", prefix+item.Name, renderLabels(item.Labels),
			strconv.FormatFloat(item.Value, 'f', -1, 64)); err != nil {
			return err
		}
	}
	return nil
}

// Help is the description of a self metric.
func Help(name string) string {
	if descriptor, known := descriptors[name]; known {
		return descriptor.Help
	}
	if descriptor, known := runtimeDescriptors[name]; known {
		return descriptor.Help
	}
	if name == "build_info" {
		return "The version of the collector; always 1."
	}
	return "Collector metric."
}

func splitKey(value string) (string, []Label) {
	parts := strings.Split(value, "\x00")
	labels := make([]Label, 0, len(parts)-1)
	for _, part := range parts[1:] {
		name, labelValue, _ := strings.Cut(part, "=")
		labels = append(labels, Label{name, labelValue})
	}
	return parts[0], labels
}

// IsGauge reports whether a self metric is a last-value gauge.
func IsGauge(name string) bool {
	if descriptor, known := descriptors[name]; known {
		return descriptor.Kind == Gauge
	}
	if descriptor, known := runtimeDescriptors[name]; known {
		return descriptor.Kind == Gauge
	}
	return name == "build_info"
}

func seriesValue(series *counter) float64 {
	if series.gauge {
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

// valid tells whether a name is registered and its labels are declared for it, with words of the
// vocabulary.
func valid(name string, labels []Label) bool {
	descriptor, known := descriptors[name]
	if !known || len(labels) > maxLabels {
		return false
	}
	for i, label := range labels {
		for _, previous := range labels[:i] {
			if previous.Name == label.Name {
				return false
			}
		}
		if !slices.Contains(descriptor.Labels, label.Name) || !slices.Contains(labelValues[label.Name], label.Value) {
			return false
		}
	}
	return true
}
