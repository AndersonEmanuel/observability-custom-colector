package kube

import (
	"slices"
	"time"
)

// Only the fields the collector uses are decoded, so annotations and environment variables are
// skipped as they are read and never held in memory. Times stay text: a malformed time must skip
// one metric, not the object or the list, so they are parsed where they are used, with ParseTime.

// Metadata is the part of ObjectMeta the collector needs.
type Metadata struct {
	Name              string  `json:"name"`
	Namespace         string  `json:"namespace"`
	UID               string  `json:"uid"`
	ResourceVersion   string  `json:"resourceVersion"`
	Generation        int64   `json:"generation"`
	CreationTimestamp string  `json:"creationTimestamp"`
	DeletionTimestamp string  `json:"deletionTimestamp"`
	OwnerReferences   []Owner `json:"ownerReferences"`
	Labels            struct {
		// The Service of an EndpointSlice. No other label is decoded.
		ServiceName string `json:"kubernetes.io/service-name"`
	} `json:"labels"`
	Annotations struct {
		// Set on the pods of an OpenShift DeploymentConfig, whose direct owner is a
		// ReplicationController with a new name in every rollout.
		DeploymentConfig string `json:"openshift.io/deployment-config.name"`
	} `json:"annotations"`
}

// Owner is one owner reference.
type Owner struct {
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	UID        string `json:"uid"`
	Controller bool   `json:"controller"`
}

// Pod is the part of a pod the collector needs.
type Pod struct {
	Metadata Metadata `json:"metadata"`
	Spec     struct {
		InitContainers []Container `json:"initContainers"`
		Containers     []Container `json:"containers"`
		HostNetwork    bool        `json:"hostNetwork"`
		NodeName       string      `json:"nodeName"`
	} `json:"spec"`
	Status struct {
		Phase                      string            `json:"phase"`
		Reason                     string            `json:"reason"`
		QOSClass                   string            `json:"qosClass"`
		StartTime                  string            `json:"startTime"`
		Conditions                 []Condition       `json:"conditions"`
		EphemeralContainerStatuses []ContainerStatus `json:"ephemeralContainerStatuses"`
		InitContainerStatuses      []ContainerStatus `json:"initContainerStatuses"`
		ContainerStatuses          []ContainerStatus `json:"containerStatuses"`
		PodIPs                     []struct {
			IP string `json:"ip"`
		} `json:"podIPs"`
	} `json:"status"`
}

// Container is one container's name, limits and requests.
type Container struct {
	Name      string `json:"name"`
	Resources struct {
		Requests struct {
			Memory string `json:"memory"`
			CPU    string `json:"cpu"`
		} `json:"requests"`
		Limits struct {
			Memory string `json:"memory"`
			CPU    string `json:"cpu"`
		} `json:"limits"`
	} `json:"resources"`
}

// Condition is one pod condition, such as Ready, without its message.
type Condition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Reason string `json:"reason"`
}

// ContainerState is one of the three states of a container. Messages are not decoded.
type ContainerState struct {
	Running *struct {
		StartedAt string `json:"startedAt"`
	} `json:"running"`
	Waiting *struct {
		Reason string `json:"reason"`
	} `json:"waiting"`
	Terminated *struct {
		Reason   string `json:"reason"`
		ExitCode int64  `json:"exitCode"`
	} `json:"terminated"`
}

// ContainerStatus is one container's state and restart history.
type ContainerStatus struct {
	Name         string         `json:"name"`
	Image        string         `json:"image"`
	Ready        bool           `json:"ready"`
	RestartCount int64          `json:"restartCount"`
	State        ContainerState `json:"state"`
	LastState    struct {
		Terminated struct {
			Reason     string `json:"reason"`
			ExitCode   int64  `json:"exitCode"`
			FinishedAt string `json:"finishedAt"`
		} `json:"terminated"`
	} `json:"lastState"`
}

// Event is a core/v1 Event about a pod.
type Event struct {
	Metadata       Metadata `json:"metadata"`
	InvolvedObject struct {
		Kind      string `json:"kind"`
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
	} `json:"involvedObject"`
	Reason         string `json:"reason"`
	Message        string `json:"message"`
	Count          int64  `json:"count"`
	FirstTimestamp string `json:"firstTimestamp"`
	LastTimestamp  string `json:"lastTimestamp"`
	EventTime      string `json:"eventTime"`
}

type controller struct {
	Metadata Metadata `json:"metadata"`
}

type podMetrics struct {
	Metadata   Metadata `json:"metadata"`
	Timestamp  string   `json:"timestamp"`
	Window     string   `json:"window"`
	Containers []struct {
		Name  string `json:"name"`
		Usage struct {
			Memory string `json:"memory"`
			CPU    string `json:"cpu"`
		} `json:"usage"`
	} `json:"containers"`
}

// ContainerKey identifies a container across namespaces.
type ContainerKey struct {
	Namespace, Pod, Container string
}

// Usage is what metrics-server reports for one container. Timestamp is the end of the window the
// CPU rate was measured over; both are zero when metrics-server did not give a valid one.
type Usage struct {
	MemoryBytes   float64
	CPUMillicores float64
	PodUID        string
	Timestamp     time.Time
	Window        time.Duration
}

// maxTimeText bounds a time read from the cluster before it is parsed.
const maxTimeText = 64

// ParseTime reads an RFC 3339 time from the cluster. Empty, malformed, too long or pre-1970 text is
// reported as not ok.
func ParseTime(raw string) (time.Time, bool) {
	if raw == "" || len(raw) > maxTimeText {
		return time.Time{}, false
	}
	moment, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || moment.Year() < 1970 || moment.Year() > 9999 {
		return time.Time{}, false
	}
	return moment.UTC(), true
}

// parseWindow reads the metrics-server window, such as "15s" or "15.123s", up to one hour.
func parseWindow(raw string) time.Duration {
	if raw == "" || len(raw) > 32 {
		return 0
	}
	window, err := time.ParseDuration(raw)
	if err != nil || window <= 0 || window > time.Hour {
		return 0
	}
	return window
}

// Controllers are the ReplicaSets and Jobs of one cycle, by uid.
type Controllers map[string]Metadata

// Workload follows owner references to the Deployment, StatefulSet, DaemonSet or CronJob above a
// pod. Without one it is the last owner known, or the pod itself.
func (controllers Controllers) Workload(pod Metadata) string {
	_, name := controllers.Owner(pod)
	return name
}

// Owner is Workload with the kind of the object. The kind of a pod without owner is Pod. An owner
// in another namespace is not followed: owner references never cross namespaces.
func (controllers Controllers) Owner(pod Metadata) (kind, name string) {
	if pod.Annotations.DeploymentConfig != "" {
		return "DeploymentConfig", pod.Annotations.DeploymentConfig
	}
	current, currentKind := pod, "Pod"
	for range 4 {
		if len(current.OwnerReferences) == 0 {
			break
		}
		index := slices.IndexFunc(current.OwnerReferences, func(owner Owner) bool { return owner.Controller })
		owner := current.OwnerReferences[max(0, index)]
		next, known := controllers[owner.UID]
		if !known || next.Namespace != current.Namespace || (owner.Kind != "ReplicaSet" && owner.Kind != "Job") {
			return owner.Kind, owner.Name
		}
		current, currentKind = next, owner.Kind
	}
	return currentKind, current.Name
}
