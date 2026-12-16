package export

import (
	"math"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// maxCPUGap is the longest time between two samples that one rate may stand for.
const maxCPUGap = 10 * time.Minute

type cpuKey struct {
	identity  telemetry.PodIdentity
	container string
}

// cpuTotal is the CPU time of a container since start, up to at.
type cpuTotal struct {
	seconds   float64
	start, at time.Time
	restarts  int64
}

// cpuCounter turns the CPU rate of metrics-server into the counter that cAdvisor has: it adds rate x
// elapsed time. It holds the containers of the last update only.
type cpuCounter struct{ totals map[cpuKey]cpuTotal }

// update returns the total of each sample, in the same order.
func (counter *cpuCounter) update(samples []telemetry.MetricSample) []cpuTotal {
	next := make(map[cpuKey]cpuTotal, len(samples))
	result := make([]cpuTotal, len(samples))
	for i, sample := range samples {
		key := cpuKey{sample.Identity, sample.Container}
		total := cpuTotal{start: sample.Timestamp, at: sample.Timestamp, restarts: sample.Restarts}
		last, known := counter.totals[key]
		elapsed := sample.Timestamp.Sub(last.at)
		if known && last.restarts == sample.Restarts && elapsed <= maxCPUGap {
			total.start, total.seconds = last.start, last.seconds
			if elapsed < 0 {
				total.at = last.at // the clock went back: count from where it was
			} else if sum := last.seconds + sample.CPUMillicores/1000*elapsed.Seconds(); sum > last.seconds &&
				!math.IsInf(sum, 1) {
				total.seconds = sum
			}
		}
		next[key], result[i] = total, total
	}
	counter.totals = next
	return result
}

// The exported metrics have the names of cAdvisor and kube-state-metrics.
const (
	memoryMetric = iota
	cpuMetric
	limitMetric
	restartMetric
)

var metricKinds = [...]struct {
	name, unit string
	counter    bool
}{
	memoryMetric:  {"container_memory_working_set_bytes", "By", false},
	cpuMetric:     {"container_cpu_usage_seconds_total", "s", true},
	limitMetric:   {"kube_pod_container_resource_limits", "", false},
	restartMetric: {"kube_pod_container_status_restarts_total", "", true},
}

type podMetrics struct {
	resource, labels []byte
	points           [len(metricKinds)][]byte
}

func (metrics *podMetrics) add(kind int, fields ...[]byte) {
	metrics.points[kind] = append(metrics.points[kind], message(1, fields...)...)
}

// encodeMetrics writes one resource for each pod. cpu holds the total of each sample.
func encodeMetrics(samples []telemetry.MetricSample, cpu []cpuTotal) []byte {
	pods := map[telemetry.PodIdentity]*podMetrics{}
	var order []*podMetrics
	for i, sample := range samples {
		pod := pods[sample.Identity]
		if pod == nil {
			pod = newPodMetrics(sample)
			pods[sample.Identity] = pod
			order = append(order, pod)
		}
		labels := append(pod.labels[:len(pod.labels):len(pod.labels)], label("container", sample.Container)...)
		withImage := labels
		if image := telemetry.SanitizeLabel(sample.Image, 512); image != "" {
			withImage = append(labels[:len(labels):len(labels)], label("image", image)...)
		}
		at := nanos(3, sample.Timestamp)
		pod.add(memoryMetric, withImage, at, integer(sample.MemoryBytes))
		pod.add(cpuMetric, withImage, nanos(2, cpu[i].start), at, double(cpu[i].seconds))
		if limit := sample.MemoryLimitBytes; limit != nil {
			pod.add(limitMetric, labels, label("resource", "memory"), label("unit", "byte"), at, integer(*limit))
		}
		if limit := sample.CPULimitMillicores; limit != nil {
			pod.add(limitMetric, labels, label("resource", "cpu"), label("unit", "core"), at, double(*limit/1000))
		}
		// No start time: the restarts are counted since the pod began, which is not known here.
		pod.add(restartMetric, labels, at, integer(sample.Restarts))
	}
	var result []byte
	for _, pod := range order {
		var metrics []byte
		for i, kind := range metricKinds {
			if len(pod.points[i]) == 0 {
				continue
			}
			data := message(5, pod.points[i]) // gauge
			if kind.counter {
				data = message(7, pod.points[i], varint(2, 2), varint(3, 1)) // cumulative, monotonic sum
			}
			metrics = append(metrics, message(2, stringField(1, kind.name), stringField(3, kind.unit), data)...)
		}
		result = append(result, message(1, message(1, pod.resource), message(2, metrics))...)
	}
	return result
}

func newPodMetrics(sample telemetry.MetricSample) *podMetrics {
	identity, result := sample.Identity, &podMetrics{}
	pod := inventory.Pod{Namespace: identity.Namespace, Name: identity.Pod,
		Workload: identity.Workload, WorkloadKind: sample.WorkloadKind}
	for _, resourceAttribute := range otlp.ResourceAttributes(identity.Cluster, pod, identity.Workload, "") {
		result.resource = append(result.resource, fieldBytes(1, attribute(resourceAttribute))...)
	}
	for _, pointAttribute := range otlp.PointAttributes(identity.Cluster, pod) {
		result.labels = append(result.labels, fieldBytes(7, attribute(pointAttribute))...)
	}
	if telemetry.ValidName(sample.Node) {
		result.labels = append(result.labels, label("node", sample.Node)...)
	}
	return result
}

func label(key, value string) []byte { return fieldBytes(7, attribute(otlp.String(key, value))) }
func integer(value int64) []byte {
	return fixed64(6, uint64(value)) // #nosec G115 -- sfixed64 keeps the sign bits
}
func double(value float64) []byte { return fixed64(4, math.Float64bits(value)) }
func nanos(field int, at time.Time) []byte {
	return fixed64(field, uint64(at.UnixNano())) // #nosec G115 -- a time after 1970
}
