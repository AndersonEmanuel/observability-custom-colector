// Package metricpoint is the one form of a metric sample that the Kubernetes state and usage
// metrics take before an export encodes them. It has no dependency, so export can read it without
// knowing Kubernetes.
package metricpoint

import "time"

// Kind is how a family accumulates.
type Kind int

// The kinds of a family.
const (
	Gauge Kind = iota
	Counter
)

// Label is one label. Names are fixed words; values are valid Kubernetes names, sanitized text or
// words of a fixed vocabulary, never free text from the cluster.
type Label struct{ Name, Value string }

// Point is one sample of one series.
type Point struct {
	// Name is the family, such as kube_pod_status_ready, with the names of kube-state-metrics and
	// cAdvisor where they have the family.
	Name   string
	Kind   Kind
	Labels []Label
	Value  float64
	// Time is when the value was observed: the metrics-server window end for usage, the snapshot
	// time for state.
	Time time.Time
	// Start is when a counter started counting; zero when unknown, and for gauges.
	Start time.Time
}
