package collector

import (
	"math"
	"net/netip"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// A metrics-server window may still refer to a previous pod with the same name.
func matchingUsage(measurements map[kube.ContainerKey]kube.Usage, key kube.ContainerKey, uid string) (kube.Usage, bool) {
	used, present := measurements[key]
	if uid != "" && used.PodUID != "" && uid != used.PodUID {
		return kube.Usage{}, false
	}
	return used, present
}

type containerStatuses struct {
	values []kube.ContainerStatus
	byName map[string]int
}

// Small pods need only a short scan. Larger pods share one index for state and CPU history.
func indexStatuses(values []kube.ContainerStatus) containerStatuses {
	statuses := containerStatuses{values: values}
	if len(values) > 8 {
		statuses.byName = make(map[string]int, len(values))
		// Keep the first match, just like the scan below.
		for i := len(values) - 1; i >= 0; i-- {
			statuses.byName[values[i].Name] = i
		}
	}
	return statuses
}

func (statuses containerStatuses) lookup(name string) (kube.ContainerStatus, bool) {
	if statuses.byName != nil {
		if index, ok := statuses.byName[name]; ok {
			return statuses.values[index], true
		}
	} else {
		for i := range statuses.values {
			if statuses.values[i].Name == name {
				return statuses.values[i], true
			}
		}
	}
	return kube.ContainerStatus{}, false
}

// observe turns pods into statuses and container samples. A pod or container the envelope would
// refuse is left out and counted, so one hostile or odd object never costs the whole cycle.
//
// Without metrics-server there are no samples (never a fake 0 bytes): the central evaluation then
// reports metrics_unavailable. With it, a container that has no usage yet is sent with 0, because
// its restarts and last termination reason still matter: a crash-looping container has no usage.
func observe(
	cluster string, state kube.Snapshot, now time.Time, keepMeasured bool,
) (samples, measured []telemetry.MetricSample, statuses []telemetry.PodStatus, skipped int) {
	// Size both sample slices for the common app-plus-sidecar case. Unrelated
	// metrics-server entries must not cause large reservations for a small inventory.
	if capacity := min(len(state.Usage), 2*len(state.Pods)); capacity > 0 {
		samples = make([]telemetry.MetricSample, 0, capacity)
		if keepMeasured {
			measured = make([]telemetry.MetricSample, 0, capacity)
		}
	}
	for _, pod := range state.Pods {
		identity := identityOf(cluster, pod, state.Owners)
		if !identity.Valid() {
			skipped++
			continue
		}
		kind, _ := state.Owners.Owner(pod.Metadata)
		statuses = append(statuses, telemetry.PodStatus{
			Identity: identity, Phase: phase(pod.Status.Phase), Ready: ready(pod),
		})
		if !state.MetricsIn[identity.Namespace] {
			continue
		}
		history := indexStatuses(pod.Status.ContainerStatuses)
		for _, container := range pod.Spec.Containers {
			if !telemetry.ValidName(container.Name) {
				skipped++
				continue
			}
			key := kube.ContainerKey{
				Namespace: identity.Namespace, Pod: identity.Pod, Container: container.Name,
			}
			used, present := matchingUsage(state.Usage, key, pod.Metadata.UID)
			status, _ := history.lookup(container.Name)
			limits := container.Resources.Limits
			sample := telemetry.MetricSample{
				Timestamp:             now,
				Identity:              identity,
				WorkloadKind:          kind,
				Container:             container.Name,
				MemoryBytes:           wholeBytes(used.MemoryBytes),
				MemoryLimitBytes:      memoryLimit(limits.Memory),
				CPUMillicores:         min(used.CPUMillicores, telemetry.MaxMillicores),
				CPULimitMillicores:    cpuLimit(limits.CPU),
				MemoryRequestBytes:    memoryLimit(container.Resources.Requests.Memory),
				CPURequestMillicores:  cpuLimit(container.Resources.Requests.CPU),
				Phase:                 phase(pod.Status.Phase),
				Restarts:              min(max(status.RestartCount, 0), telemetry.MaxRestarts),
				LastTerminationReason: terminationReason(status.LastState.Terminated.Reason),
				Node:                  pod.Spec.NodeName,
				Image:                 status.Image,
			}
			samples = append(samples, sample)
			// Legacy exports need only measured samples. Decide while the pod UID is available.
			if keepMeasured && present {
				measured = append(measured, sample)
			}
		}
	}
	return samples, measured, statuses, skipped
}

// inventoryOf keeps finished containers for logs. Finished pods and host network pods
// cannot identify a trace sender by address.
func inventoryOf(cluster string, state kube.Snapshot) []inventory.Pod {
	result := make([]inventory.Pod, 0, len(state.Pods))
	for _, pod := range state.Pods {
		kind, workload := state.Owners.Owner(pod.Metadata)
		finished := pod.Status.Phase == "Succeeded" || pod.Status.Phase == "Failed"
		if !identityOf(cluster, pod, state.Owners).Valid() {
			continue
		}
		item := inventory.Pod{
			Namespace: pod.Metadata.Namespace, Name: pod.Metadata.Name, UID: pod.Metadata.UID,
			Workload: workload, WorkloadKind: kind,
		}
		for _, statuses := range [][]kube.ContainerStatus{
			pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses, pod.Status.EphemeralContainerStatuses,
		} {
			for _, status := range statuses {
				if telemetry.ValidName(status.Name) && status.State.Waiting == nil {
					item.Containers = append(item.Containers, inventory.Container{
						Name: status.Name, Restarts: status.RestartCount,
						Terminated: finished || status.State.Terminated != nil,
					})
				}
			}
		}
		if !finished && !pod.Spec.HostNetwork {
			for _, entry := range pod.Status.PodIPs {
				if address, err := netip.ParseAddr(entry.IP); err == nil {
					item.Addresses = append(item.Addresses, address.Unmap())
				}
			}
		}
		result = append(result, item)
	}
	return result
}

func identityOf(cluster string, pod kube.Pod, owners kube.Controllers) telemetry.PodIdentity {
	return telemetry.PodIdentity{
		Cluster:   cluster,
		Namespace: pod.Metadata.Namespace,
		Workload:  owners.Workload(pod.Metadata),
		Pod:       pod.Metadata.Name,
	}
}

func ready(pod kube.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == "Ready" && condition.Status == "True" {
			return true
		}
	}
	return false
}

func phase(raw string) string {
	if cleaned := telemetry.SanitizeLabel(raw, telemetry.MaxPhase); cleaned != "" {
		return cleaned
	}
	return "Unknown"
}

// wholeBytes saturates: converting a float64 above the int64 range is undefined.
func wholeBytes(value float64) int64 {
	if value >= math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(value)
}

// memoryLimit is nil without a limit. Kubernetes treats a limit of 0 as no limit.
func memoryLimit(raw string) *int64 {
	value, err := kube.ParseQuantity(raw)
	if err != nil || value < 1 {
		return nil
	}
	return new(wholeBytes(value))
}

func cpuLimit(raw string) *float64 {
	value, err := kube.ParseQuantity(raw)
	if err != nil || value <= 0 {
		return nil
	}
	return new(min(value*1000, telemetry.MaxMillicores))
}

func terminationReason(raw string) *string {
	cleaned := telemetry.SanitizeLabel(raw, telemetry.MaxReason)
	if cleaned == "" {
		return nil
	}
	return &cleaned
}
