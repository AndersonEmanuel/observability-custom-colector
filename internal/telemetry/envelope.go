// Package telemetry holds the TelemetryBatch v1 envelope shared with the central instance, and the
// rules that keep untrusted Kubernetes text inside its bounds.
//
// The schema is owned by python/log-sentinel-core (domain/monitoring.py), which refuses unknown
// fields and out-of-range values. collector/testdata/batch.json is checked by the tests of both languages.
package telemetry

import (
	"regexp"
	"time"
)

// Bounds of the envelope; a value outside them makes the intake refuse the whole batch.
const (
	MaxMillicores     = 10_000_000
	MaxRestarts       = 1_000_000
	MaxEventCount     = 1_000_000
	MaxMessage        = 1024
	MaxReason         = 64
	MaxPhase          = 32
	MaxResourceDetail = 253
)

// Reasons an event can carry.
const (
	ReasonOOMKilled          = "oom_killed"
	ReasonCrashBackoff       = "crash_backoff"
	ReasonPodsNotReady       = "pods_not_ready"
	ReasonMetricsUnavailable = "metrics_unavailable"
)

var kubernetesName = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?$`)

// ValidName reports whether value is a name the envelope accepts (at most 253 characters).
func ValidName(value string) bool {
	return len(value) <= 253 && kubernetesName.MatchString(value)
}

// PodIdentity places a pod in its cluster, namespace and workload.
type PodIdentity struct {
	Cluster   string `json:"cluster"`
	Namespace string `json:"namespace"`
	Workload  string `json:"workload"`
	Pod       string `json:"pod"`
}

// Valid reports whether every part is an accepted name.
func (identity PodIdentity) Valid() bool {
	return ValidName(identity.Cluster) && ValidName(identity.Namespace) && ValidName(identity.Workload) && ValidName(identity.Pod)
}

// MetricSample is one container's usage. A nil limit means "no limit configured".
type MetricSample struct {
	Timestamp             time.Time   `json:"timestamp"`
	Identity              PodIdentity `json:"identity"`
	WorkloadKind          string      `json:"-"`
	Container             string      `json:"container"`
	MemoryBytes           int64       `json:"memory_bytes"`
	MemoryLimitBytes      *int64      `json:"memory_limit_bytes"`
	CPUMillicores         float64     `json:"cpu_millicores"`
	CPULimitMillicores    *float64    `json:"cpu_limit_millicores"`
	MemoryRequestBytes    *int64      `json:"-"`
	CPURequestMillicores  *float64    `json:"-"`
	Phase                 string      `json:"-"`
	Restarts              int64       `json:"restarts"`
	LastTerminationReason *string     `json:"last_termination_reason"`
	// Node and Image are text from the cluster, only for the export: clean them before use.
	Node  string `json:"-"`
	Image string `json:"-"`
}

// WorkloadMetric is a workload replica snapshot for the optional OTLP metrics destination.
type WorkloadMetric struct {
	Namespace, Name, Cluster, ServiceName string
	Kind                                  string
	Desired, Available                    int64
}

// PodStatus is one pod's phase and readiness.
type PodStatus struct {
	Identity PodIdentity `json:"identity"`
	Phase    string      `json:"phase"`
	Ready    bool        `json:"ready"`
}

// Event is one Kubernetes event of a pod, already masked.
type Event struct {
	Timestamp time.Time   `json:"timestamp"`
	Identity  PodIdentity `json:"identity"`
	Reason    string      `json:"reason"`
	Message   string      `json:"message"`
	Count     int64       `json:"count"`
}

// ResourceStatus is the state of one resource, such as a volume claim. Reasons and Details are never
// nil: the schema refuses null.
type ResourceStatus struct {
	Cluster    string            `json:"cluster"`
	Namespace  string            `json:"namespace"`
	Name       string            `json:"name"`
	Kind       string            `json:"kind"`
	ObservedAt time.Time         `json:"observed_at"`
	CreatedAt  *time.Time        `json:"created_at"`
	State      string            `json:"state"`
	Reasons    []string          `json:"reasons"`
	Details    map[string]string `json:"details"`
}
