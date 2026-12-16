package export

import (
	"math"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// maxCPUGap is the longest time between two samples that one rate may stand for.
const maxCPUGap = 10 * time.Minute

var processStartTime = time.Now()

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
	requestMetric
	phaseMetric
	terminationMetric
)

var metricKinds = [...]struct {
	name, unit string
	counter    bool
}{
	memoryMetric:      {"container_memory_working_set_bytes", "By", false},
	cpuMetric:         {"container_cpu_usage_seconds_total", "s", true},
	limitMetric:       {"kube_pod_container_resource_limits", "", false},
	restartMetric:     {"kube_pod_container_status_restarts_total", "", true},
	requestMetric:     {"kube_pod_container_resource_requests", "", false},
	phaseMetric:       {"kube_pod_status_phase", "", false},
	terminationMetric: {"kube_pod_container_status_last_terminated_reason", "", false},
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
		if request := sample.MemoryRequestBytes; request != nil {
			pod.add(requestMetric, labels, label("resource", "memory"), label("unit", "byte"), at, integer(*request))
		}
		if request := sample.CPURequestMillicores; request != nil {
			pod.add(requestMetric, labels, label("resource", "cpu"), label("unit", "core"), at, double(*request/1000))
		}
		pod.add(restartMetric, labels, nanos(2, processStartTime), at, integer(sample.Restarts))
		if sample.Phase != "" && len(pod.points[phaseMetric]) == 0 {
			for _, phaseName := range []string{"Pending", "Running", "Succeeded", "Failed", "Unknown"} {
				value := int64(0)
				if sample.Phase == phaseName {
					value = 1
				}
				pod.add(phaseMetric, pod.labels, label("phase", phaseName), at, integer(value))
			}
		}
		if sample.LastTerminationReason != nil {
			pod.add(terminationMetric, labels, label("reason", terminationReasonLabel(*sample.LastTerminationReason)), at, integer(1))
		}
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

func terminationReasonLabel(value string) string {
	switch value {
	case "OOMKilled", "Error", "Completed", "ContainerCannotRun", "DeadlineExceeded", "Evicted":
		return value
	default:
		return "Other"
	}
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

func encodeWorkloads(workloads []telemetry.WorkloadMetric) []byte {
	var points [4][]byte
	for _, workload := range workloads {
		if !telemetry.ValidName(workload.Namespace) || !telemetry.ValidName(workload.Name) || !telemetry.ValidName(workload.Cluster) {
			continue
		}
		labels := []byte{}
		labels = append(labels, label("namespace", workload.Namespace)...)
		labels = append(labels, label("cluster", workload.Cluster)...)
		labels = append(labels, label("service_name", workload.ServiceName)...)
		workloadLabel := "deployment"
		if workload.Kind == "statefulsets" {
			workloadLabel = "statefulset"
		}
		labels = append(labels, label(workloadLabel, workload.Name)...)
		at := nanos(3, time.Now())
		if workload.Kind == "deployments" {
			points[0] = append(points[0], message(1, labels, at, integer(workload.Desired))...)
			points[1] = append(points[1], message(1, labels, at, integer(workload.Available))...)
		} else if workload.Kind == "statefulsets" {
			points[2] = append(points[2], message(1, labels, at, integer(workload.Desired))...)
			points[3] = append(points[3], message(1, labels, at, integer(workload.Available))...)
		}
	}
	names := []string{"kube_deployment_spec_replicas", "kube_deployment_status_replicas_available", "kube_statefulset_replicas", "kube_statefulset_status_replicas_ready"}
	var metrics []byte
	for index, point := range points {
		if len(point) > 0 {
			metrics = append(metrics, message(2, stringField(1, names[index]), message(5, point))...)
		}
	}
	if len(metrics) == 0 {
		return nil
	}
	return message(1, message(1, resource(otlp.Resource{Attributes: []otlp.Attribute{otlp.String("service.name", "log-sentinel-collector")}})), message(2, metrics))
}

func encodeSelfMetrics(samples []selfmetrics.Sample) []byte {
	var metrics []byte
	version := "dev"
	for _, sample := range samples {
		if sample.Name == "build_info" && len(sample.Labels) == 1 && sample.Labels[0].Name == "version" {
			version = sample.Labels[0].Value
		}
		var attributes []byte
		for _, labelValue := range sample.Labels {
			attributes = append(attributes, fieldBytes(7, attribute(otlp.String(labelValue.Name, labelValue.Value)))...)
		}
		exportTime := time.Now()
		point := message(1, attributes, nanos(3, exportTime), double(sample.Value))
		data := message(5, point)
		if !selfmetrics.IsGauge(sample.Name) {
			point = message(1, attributes, nanos(2, processStartTime), nanos(3, exportTime), double(sample.Value))
			data = message(7, point, varint(2, 2), varint(3, 1))
		}
		metrics = append(metrics, message(2, stringField(1, "log_sentinel_collector_"+sample.Name), data)...)
	}
	if len(metrics) == 0 {
		return nil
	}
	resourceAttributes := []otlp.Attribute{
		otlp.String("service.name", "log-sentinel-collector"),
		otlp.String("service.version", version),
	}
	return message(1, message(1, resource(otlp.Resource{Attributes: resourceAttributes})), message(2, metrics))
}
