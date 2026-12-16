package kube

import "slices"

// Only the fields the collector uses are decoded, so annotations and environment variables are
// skipped as they are read and never held in memory.

// Metadata is the part of ObjectMeta the collector needs.
type Metadata struct {
	Name            string  `json:"name"`
	Namespace       string  `json:"namespace"`
	UID             string  `json:"uid"`
	OwnerReferences []Owner `json:"ownerReferences"`
	Annotations     struct {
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

// Pod is the pod state the collector reports.
type Pod struct {
	Metadata Metadata `json:"metadata"`
	Spec     struct {
		Containers  []Container `json:"containers"`
		HostNetwork bool        `json:"hostNetwork"`
		NodeName    string      `json:"nodeName"`
	} `json:"spec"`
	Status struct {
		Phase             string            `json:"phase"`
		Conditions        []Condition       `json:"conditions"`
		ContainerStatuses []ContainerStatus `json:"containerStatuses"`
		PodIPs            []struct {
			IP string `json:"ip"`
		} `json:"podIPs"`
	} `json:"status"`
}

// Container is one container's name and limits.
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

// Condition is one pod condition, such as Ready.
type Condition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
}

// ContainerStatus is one container's restart history.
type ContainerStatus struct {
	Name         string `json:"name"`
	Image        string `json:"image"`
	RestartCount int64  `json:"restartCount"`
	LastState    struct {
		Terminated struct {
			Reason string `json:"reason"`
		} `json:"terminated"`
	} `json:"lastState"`
}

// Event is a core/v1 event.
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
	LastTimestamp  string `json:"lastTimestamp"`
	EventTime      string `json:"eventTime"`
	FirstTimestamp string `json:"firstTimestamp"`
}

type controller struct {
	Metadata Metadata `json:"metadata"`
}

type podMetrics struct {
	Metadata   Metadata `json:"metadata"`
	Containers []struct {
		Name  string `json:"name"`
		Usage struct {
			Memory string `json:"memory"`
			CPU    string `json:"cpu"`
		} `json:"usage"`
	} `json:"containers"`
}

// ContainerKey identifies a container in the cluster. The namespace is part of it: the same
// StatefulSet pod name (db-0) is common in more than one namespace.
type ContainerKey struct {
	Namespace, Pod, Container string
}

// Usage is what metrics-server reports for one container.
type Usage struct {
	MemoryBytes   float64
	CPUMillicores float64
}

// Controllers are the ReplicaSets and Jobs of one cycle, by uid.
type Controllers map[string]Metadata

// Workload follows owner references to the Deployment, StatefulSet, DaemonSet or CronJob above a
// pod. Without one it is the last owner known, or the pod itself.
func (controllers Controllers) Workload(pod Metadata) string {
	_, name := controllers.Owner(pod)
	return name
}

// Owner is Workload with the kind of the object. The kind of a pod without owner is Pod.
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
		if !known || (owner.Kind != "ReplicaSet" && owner.Kind != "Job") {
			return owner.Kind, owner.Name
		}
		current, currentKind = next, owner.Kind
	}
	return currentKind, current.Name
}
