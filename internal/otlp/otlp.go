// Package otlp encodes the OTLP/HTTP JSON requests for logs and traces.
package otlp

import (
	"strconv"
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
)

// Paths of the OTLP/HTTP specification.
const (
	LogsPath   = "/v1/logs"
	TracesPath = "/v1/traces"
)

// Nanos is a Unix time in nanoseconds, written as a string as OTLP JSON requires.
type Nanos uint64

// MarshalJSON implements json.Marshaler.
func (nanoseconds Nanos) MarshalJSON() ([]byte, error) {
	return []byte(`"` + strconv.FormatUint(uint64(nanoseconds), 10) + `"`), nil
}

// Value is a string AnyValue, the only kind the collector sends.
type Value struct {
	StringValue string `json:"stringValue"`
}

// Attribute is one key and value.
type Attribute struct {
	Key   string `json:"key"`
	Value Value  `json:"value"`
}

// String makes an attribute.
func String(key, value string) Attribute { return Attribute{key, Value{value}} }

// Resource describes the sender of logs or spans.
type Resource struct {
	Attributes []Attribute `json:"attributes"`
}

// LogsRequest is an ExportLogsServiceRequest.
type LogsRequest struct {
	ResourceLogs []ResourceLogs `json:"resourceLogs"`
}

// ResourceLogs are the records of one container.
type ResourceLogs struct {
	Resource  Resource    `json:"resource"`
	ScopeLogs []ScopeLogs `json:"scopeLogs"`
}

// ScopeLogs holds the records.
type ScopeLogs struct {
	LogRecords []LogRecord `json:"logRecords"`
}

// LogRecord is one log message.
type LogRecord struct {
	TimeUnixNano   Nanos       `json:"timeUnixNano"`
	SeverityNumber int32       `json:"severityNumber,omitempty"`
	SeverityText   string      `json:"severityText,omitempty"`
	Body           Value       `json:"body"`
	Attributes     []Attribute `json:"attributes,omitempty"`
	TraceID        string      `json:"traceId,omitempty"`
	SpanID         string      `json:"spanId,omitempty"`
}

// TracesRequest is an ExportTraceServiceRequest.
type TracesRequest struct {
	ResourceSpans []ResourceSpans `json:"resourceSpans"`
}

// ResourceSpans are the spans of one service.
type ResourceSpans struct {
	Resource   Resource     `json:"resource"`
	ScopeSpans []ScopeSpans `json:"scopeSpans"`
}

// ScopeSpans holds the spans.
type ScopeSpans struct {
	Spans []Span `json:"spans"`
}

// Span is one operation. The identifiers are hexadecimal.
type Span struct {
	TraceID           string      `json:"traceId"`
	SpanID            string      `json:"spanId"`
	ParentSpanID      string      `json:"parentSpanId,omitempty"`
	Name              string      `json:"name"`
	Kind              int         `json:"kind"`
	StartTimeUnixNano Nanos       `json:"startTimeUnixNano"`
	EndTimeUnixNano   Nanos       `json:"endTimeUnixNano"`
	Attributes        []Attribute `json:"attributes"`
	Status            Status      `json:"status"`
}

// Status is the result of a span: code 0 unset, 1 ok, 2 error.
type Status struct {
	Code    int    `json:"code"`
	Message string `json:"message,omitempty"`
}

// WorkloadKey names the workload whatever its kind, also for a pod without one.
const WorkloadKey = "log_sentinel.workload"

// The semantic conventions have one attribute per kind.
var kindKeys = map[string]string{
	"Deployment":       "k8s.deployment.name",
	"StatefulSet":      "k8s.statefulset.name",
	"DaemonSet":        "k8s.daemonset.name",
	"ReplicaSet":       "k8s.replicaset.name",
	"CronJob":          "k8s.cronjob.name",
	"Job":              "k8s.job.name",
	"DeploymentConfig": "k8s.deploymentconfig.name",
}

// ResourceAttributes identify a workload instance consistently in every signal.
func ResourceAttributes(cluster string, pod inventory.Pod, serviceName, instanceSuffix string) []Attribute {
	attributes := []Attribute{
		String("k8s.cluster.name", cluster),
		String("k8s.namespace.name", pod.Namespace),
		String("k8s.pod.name", pod.Name),
		String(WorkloadKey, pod.Workload),
		String("service.name", serviceName),
		String("service.namespace", pod.Namespace),
		String("service.instance.id", pod.Namespace+"/"+pod.Name+instanceSuffix),
	}
	if key, known := kindKeys[pod.WorkloadKind]; known {
		attributes = append(attributes, String(key, pod.Workload))
	}
	return attributes
}

// PointAttributes are the labels needed by Prometheus-compatible metric stores.
func PointAttributes(cluster string, pod inventory.Pod) []Attribute {
	return []Attribute{
		String("cluster", cluster), String("namespace", pod.Namespace),
		String("pod", pod.Name), String("service.name", pod.Workload),
		String("workload", pod.Workload),
		String("workload_type", strings.ToLower(pod.WorkloadKind)),
	}
}
