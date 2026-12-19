package kube

import "encoding/json"

// StateKinds are the resources a Discovery can keep for the state metrics, as named in the
// Kubernetes API. Pods are always kept.
var StateKinds = []string{
	"deployments", "statefulsets", "daemonsets", "replicasets", "jobs", "cronjobs",
	"horizontalpodautoscalers", "poddisruptionbudgets", "persistentvolumeclaims", "services",
	"endpointslices", "resourcequotas", "deploymentconfigs",
}

// StateObject holds the fields of the namespaced resources that the state metrics use, and only
// those: Route TLS keys, environment, annotations and messages have no field, so they are skipped
// as they are read and never held.
type StateObject struct {
	// Kind is the resource, such as deployments. It is set by the reader, not read from the object.
	Kind     string   `json:"-"`
	Metadata Metadata `json:"metadata"`
	Spec     struct {
		Replicas    *int64 `json:"replicas"`
		MinReplicas *int64 `json:"minReplicas"`
		MaxReplicas int64  `json:"maxReplicas"`
		Suspend     *bool  `json:"suspend"`
		Type        string `json:"type"`
		Resources   struct {
			Requests struct {
				Storage string `json:"storage"`
			} `json:"requests"`
		} `json:"resources"`
	} `json:"spec"`
	Status struct {
		Replicas               int64             `json:"replicas"`
		ReadyReplicas          int64             `json:"readyReplicas"`
		AvailableReplicas      int64             `json:"availableReplicas"`
		CurrentReplicas        int64             `json:"currentReplicas"`
		UpdatedReplicas        int64             `json:"updatedReplicas"`
		UnavailableReplicas    int64             `json:"unavailableReplicas"`
		DesiredReplicas        int64             `json:"desiredReplicas"`
		ObservedGeneration     int64             `json:"observedGeneration"`
		CurrentNumberScheduled int64             `json:"currentNumberScheduled"`
		DesiredNumberScheduled int64             `json:"desiredNumberScheduled"`
		UpdatedNumberScheduled int64             `json:"updatedNumberScheduled"`
		NumberAvailable        int64             `json:"numberAvailable"`
		NumberReady            int64             `json:"numberReady"`
		NumberUnavailable      int64             `json:"numberUnavailable"`
		NumberMisscheduled     int64             `json:"numberMisscheduled"`
		CurrentHealthy         int64             `json:"currentHealthy"`
		DesiredHealthy         int64             `json:"desiredHealthy"`
		DisruptionsAllowed     int64             `json:"disruptionsAllowed"`
		ExpectedPods           int64             `json:"expectedPods"`
		Active                 ActiveCount       `json:"active"`
		Succeeded              int64             `json:"succeeded"`
		Failed                 int64             `json:"failed"`
		StartTime              string            `json:"startTime"`
		CompletionTime         string            `json:"completionTime"`
		LastScheduleTime       string            `json:"lastScheduleTime"`
		LastSuccessfulTime     string            `json:"lastSuccessfulTime"`
		Phase                  string            `json:"phase"`
		Conditions             []StateCondition  `json:"conditions"`
		Hard                   map[string]string `json:"hard"`
		Used                   map[string]string `json:"used"`
		Capacity               struct {
			Storage string `json:"storage"`
		} `json:"capacity"`
	} `json:"status"`
	// Endpoints are those of an EndpointSlice.
	Endpoints []struct {
		Conditions struct {
			Ready *bool `json:"ready"` // absent means ready
		} `json:"conditions"`
	} `json:"endpoints"`
}

// DesiredReplicas is spec.replicas, which Kubernetes defaults to 1.
func (object *StateObject) DesiredReplicas() int64 {
	if object.Spec.Replicas == nil {
		return 1
	}
	return *object.Spec.Replicas
}

// ActiveCount is the active Job count of a Job, or the length of the active list of a CronJob.
type ActiveCount int64

// UnmarshalJSON implements json.Unmarshaler.
func (active *ActiveCount) UnmarshalJSON(raw []byte) error {
	if len(raw) > 0 && raw[0] == '[' {
		var entries []struct{}
		if err := json.Unmarshal(raw, &entries); err != nil {
			return err
		}
		*active = ActiveCount(len(entries))
		return nil
	}
	var count int64
	if err := json.Unmarshal(raw, &count); err != nil {
		return err
	}
	*active = ActiveCount(count)
	return nil
}
