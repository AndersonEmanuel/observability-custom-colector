package export

import (
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"time"
)

// The delivery metrics follow loki.write's (sent and dropped entries and bytes, retries, request
// and batch sizes, request duration, entry propagation latency) under the collector prefix, with
// the signal and the endpoint index as destination labels. They are rendered by WriteMetrics.

const deliveryMetricPrefix = "log_sentinel_collector_export_"

var (
	// Alloy's buckets for entry propagation latency, in seconds.
	latencyBuckets = []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600}
	// Alloy's buckets for batch and request sizes: 1KiB to 64MiB.
	sizeBuckets = []float64{1 << 10, 4 << 10, 16 << 10, 64 << 10, 256 << 10, 512 << 10, 1 << 20, 2 << 20, 4 << 20, 8 << 20, 16 << 20, 32 << 20, 64 << 20}
	// Prometheus' default buckets for request duration.
	durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	// The HTTP attempt classes.
	statusClasses = []string{"2xx", "4xx", "429", "5xx", "no_answer"}
)

type histogram struct {
	bounds []float64
	counts []uint64 // per bucket, not cumulative; the last one is +Inf
	sum    float64
	total  uint64
}

func newHistogram(bounds []float64) histogram {
	return histogram{bounds: bounds, counts: make([]uint64, len(bounds)+1)}
}

func (value *histogram) observe(sample float64) {
	index, _ := slices.BinarySearch(value.bounds, sample)
	value.counts[index]++
	value.sum += sample
	value.total++
}

// endpointMetrics holds the counters of one destination. The queue gauges are read from the shards.
type endpointMetrics struct {
	mu                                                          sync.Mutex
	sentEntries, sentBytes, retries                             uint64
	droppedEntries, droppedBytes                                []uint64 // by dropReasons
	attempts                                                    []uint64 // by statusClasses
	blocked                                                     time.Duration
	recordsWritten, recordsReplayed, corruptRecords             uint64
	writeFailures, acknowledgeFailures, reclaimedBytes          uint64
	batchSize, requestSize, requestDuration, propagationLatency histogram
}

func newEndpointMetrics() *endpointMetrics {
	return &endpointMetrics{
		droppedEntries: make([]uint64, len(dropReasons)), droppedBytes: make([]uint64, len(dropReasons)),
		attempts:  make([]uint64, len(statusClasses)),
		batchSize: newHistogram(sizeBuckets), requestSize: newHistogram(sizeBuckets),
		requestDuration: newHistogram(durationBuckets), propagationLatency: newHistogram(latencyBuckets),
	}
}

func (metrics *endpointMetrics) dropped(reason string, entries, size int) {
	index := slices.Index(dropReasons, reason)
	if index < 0 || entries <= 0 {
		return
	}
	metrics.mu.Lock()
	metrics.droppedEntries[index] += uint64(entries) // #nosec G115 -- positive
	metrics.droppedBytes[index] += uint64(max(0, size))
	metrics.mu.Unlock()
}

func (metrics *endpointMetrics) attempt(duration time.Duration, status int, retried bool) {
	class := "no_answer"
	switch {
	case status == 429:
		class = "429"
	case status >= 200 && status < 300:
		class = "2xx"
	case status >= 500:
		class = "5xx"
	case status > 0:
		class = "4xx"
	}
	metrics.mu.Lock()
	metrics.attempts[slices.Index(statusClasses, class)]++
	metrics.requestDuration.observe(duration.Seconds())
	if retried {
		metrics.retries++
	}
	metrics.mu.Unlock()
}

func (metrics *endpointMetrics) delivered(batch []*fragment, entries, logicalBytes, wireBytes int) {
	now := time.Now()
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	metrics.sentEntries += uint64(max(0, entries))
	metrics.sentBytes += uint64(max(0, wireBytes))
	metrics.batchSize.observe(float64(logicalBytes))
	metrics.requestSize.observe(float64(wireBytes))
	for _, item := range batch {
		metrics.propagationLatency.observe(now.Sub(item.admitted).Seconds())
	}
}

func (metrics *endpointMetrics) add(field *uint64, amount int) {
	metrics.mu.Lock()
	*field += uint64(max(0, amount))
	metrics.mu.Unlock()
}

func (metrics *endpointMetrics) blockedFor(duration time.Duration) {
	metrics.mu.Lock()
	metrics.blocked += duration
	metrics.mu.Unlock()
}

// queueState is a snapshot of a destination's shards.
type queueState struct {
	bytes, entries, inflightBytes, capacity, records int
	oldest                                           time.Duration
}

func (target *destination) queueState() queueState {
	var state queueState
	now := time.Now()
	for _, current := range target.shards {
		current.mu.Lock()
		state.bytes += current.bytes
		state.capacity += current.capacity
		for _, item := range current.pending {
			state.entries += item.count
			state.oldest = max(state.oldest, now.Sub(item.admitted))
		}
		for _, item := range current.inflight {
			state.entries += item.count
			state.inflightBytes += item.physical
			state.oldest = max(state.oldest, now.Sub(item.admitted))
		}
		state.records += len(current.pending) + len(current.inflight)
		current.mu.Unlock()
	}
	return state
}

// WriteMetrics writes the delivery metrics in the Prometheus text format 0.0.4. Every series of a
// configured destination is present from the start, at zero, as Alloy initializes its counters.
func (exporter *Exporter) WriteMetrics(writer io.Writer) error {
	type series struct {
		labels  string
		target  *destination
		metrics *endpointMetrics
		state   queueState
	}
	clusterLabel := ""
	if registry := exporter.registry.Load(); registry != nil && registry.Cluster() != "" {
		clusterLabel = ",cluster=" + strconv.Quote(registry.Cluster())
	}
	var all []series
	for _, targets := range exporter.destinations {
		for _, target := range targets {
			labels := fmt.Sprintf(`signal="%s",endpoint="%d"`, signalName(target.signal), target.index) + clusterLabel
			all = append(all, series{labels, target, target.metrics, target.queueState()})
		}
	}
	var output []byte
	family := func(name, kind string, value func(item series) []string) {
		output = fmt.Appendf(output, "# TYPE %s%s %s\n", deliveryMetricPrefix, name, kind)
		for _, item := range all {
			item.metrics.mu.Lock()
			lines := value(item)
			item.metrics.mu.Unlock()
			for _, line := range lines {
				output = append(output, deliveryMetricPrefix+name...)
				output = append(output, line...)
				output = append(output, '\n')
			}
		}
	}
	number := func(value float64) string { return strconv.FormatFloat(value, 'g', -1, 64) }
	simple := func(get func(item series) float64) func(item series) []string {
		return func(item series) []string { return []string{"{" + item.labels + "} " + number(get(item))} }
	}
	histogramLines := func(get func(metrics *endpointMetrics) *histogram) func(item series) []string {
		return func(item series) []string {
			value := get(item.metrics)
			lines := make([]string, 0, len(value.bounds)+3)
			cumulative := uint64(0)
			for index, bound := range value.bounds {
				cumulative += value.counts[index]
				lines = append(lines, fmt.Sprintf(`_bucket{%s,le="%s"} %d`, item.labels, number(bound), cumulative))
			}
			lines = append(lines, fmt.Sprintf(`_bucket{%s,le="+Inf"} %d`, item.labels, value.total))
			lines = append(lines, fmt.Sprintf(`_sum{%s} %s`, item.labels, number(value.sum)))
			return append(lines, fmt.Sprintf(`_count{%s} %d`, item.labels, value.total))
		}
	}
	family("sent_entries_total", "counter", simple(func(item series) float64 { return float64(item.metrics.sentEntries) }))
	family("sent_bytes_total", "counter", simple(func(item series) float64 { return float64(item.metrics.sentBytes) }))
	family("batch_retries_total", "counter", simple(func(item series) float64 { return float64(item.metrics.retries) }))
	family("dropped_entries_total", "counter", func(item series) []string {
		lines := make([]string, len(dropReasons))
		for index, reason := range dropReasons {
			lines[index] = fmt.Sprintf(`{%s,reason="%s"} %d`, item.labels, reason, item.metrics.droppedEntries[index])
		}
		return lines
	})
	family("dropped_bytes_total", "counter", func(item series) []string {
		lines := make([]string, len(dropReasons))
		for index, reason := range dropReasons {
			lines[index] = fmt.Sprintf(`{%s,reason="%s"} %d`, item.labels, reason, item.metrics.droppedBytes[index])
		}
		return lines
	})
	family("http_attempts_total", "counter", func(item series) []string {
		lines := make([]string, len(statusClasses))
		for index, class := range statusClasses {
			lines[index] = fmt.Sprintf(`{%s,status="%s"} %d`, item.labels, class, item.metrics.attempts[index])
		}
		return lines
	})
	family("queue_blocked_seconds_total", "counter", simple(func(item series) float64 { return item.metrics.blocked.Seconds() }))
	family("queue_bytes", "gauge", simple(func(item series) float64 { return float64(item.state.bytes) }))
	family("queue_capacity_bytes", "gauge", simple(func(item series) float64 { return float64(item.state.capacity) }))
	family("queue_entries", "gauge", simple(func(item series) float64 { return float64(item.state.entries) }))
	family("inflight_bytes", "gauge", simple(func(item series) float64 { return float64(item.state.inflightBytes) }))
	family("queue_oldest_age_seconds", "gauge", simple(func(item series) float64 { return item.state.oldest.Seconds() }))
	family("wal_physical_bytes", "gauge", simple(func(item series) float64 {
		if item.target.persistent() {
			return float64(item.state.bytes)
		}
		return 0
	}))
	family("wal_records", "gauge", simple(func(item series) float64 {
		if item.target.persistent() {
			return float64(item.state.records)
		}
		return 0
	}))
	family("wal_records_written_total", "counter", simple(func(item series) float64 { return float64(item.metrics.recordsWritten) }))
	family("wal_records_replayed_total", "counter", simple(func(item series) float64 { return float64(item.metrics.recordsReplayed) }))
	family("wal_corrupt_records_total", "counter", simple(func(item series) float64 { return float64(item.metrics.corruptRecords) }))
	family("wal_write_failures_total", "counter", simple(func(item series) float64 { return float64(item.metrics.writeFailures) }))
	family("wal_ack_failures_total", "counter", simple(func(item series) float64 { return float64(item.metrics.acknowledgeFailures) }))
	family("wal_reclaimed_bytes_total", "counter", simple(func(item series) float64 { return float64(item.metrics.reclaimedBytes) }))
	family("batch_size_bytes", "histogram", histogramLines(func(metrics *endpointMetrics) *histogram { return &metrics.batchSize }))
	family("request_size_bytes", "histogram", histogramLines(func(metrics *endpointMetrics) *histogram { return &metrics.requestSize }))
	family("request_duration_seconds", "histogram", histogramLines(func(metrics *endpointMetrics) *histogram { return &metrics.requestDuration }))
	family("entry_propagation_latency_seconds", "histogram", histogramLines(func(metrics *endpointMetrics) *histogram { return &metrics.propagationLatency }))
	_, err := writer.Write(output)
	return err
}
