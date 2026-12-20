package collector

import (
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/metricpoint"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// maxPoints bounds the points of one cycle: about 25 MiB at the worst.
const maxPoints = 100_000

// The words a label may take from the cluster. Anything else is Other, so a hostile reason can
// neither leave the cluster nor add series.
var (
	podPhases       = []string{"Pending", "Running", "Succeeded", "Failed", "Unknown"}
	podReasons      = []string{"Evicted", "NodeAffinity", "NodeLost", "Shutdown", "UnexpectedAdmissionError"}
	qosClasses      = []string{"BestEffort", "Burstable", "Guaranteed"}
	conditionValues = []string{"true", "false", "unknown"}
	waitingReasons  = []string{
		"ContainerCreating", "CrashLoopBackOff", "CreateContainerConfigError", "CreateContainerError",
		"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "PodInitializing", "Other",
	}
	terminatedReasons = []string{
		"Completed", "ContainerCannotRun", "DeadlineExceeded", "Error", "Evicted", "OOMKilled", "Other",
	}
	deploymentConditions = []string{"Available", "Progressing", "ReplicaFailure"}
	autoscalerConditions = []string{"AbleToScale", "ScalingActive", "ScalingLimited"}
	jobConditions        = []string{"Complete", "Failed", "Suspended"}
	claimPhases          = []string{"Pending", "Bound", "Lost"}
	serviceTypes         = []string{"ClusterIP", "NodePort", "LoadBalancer", "ExternalName"}
	ownerKinds           = []string{
		"ReplicaSet", "StatefulSet", "DaemonSet", "Job", "CronJob", "Deployment", "ReplicationController",
		"DeploymentConfig", "Node",
	}
	quotaResource = regexp.MustCompile(`^[a-z0-9]([a-z0-9./-]{0,61}[a-z0-9])?$`)
)

const maxQuotaResources = 32

// word is raw when it is in vocabulary, and Other otherwise.
func word(raw string, vocabulary []string) string {
	if slices.Contains(vocabulary, raw) {
		return raw
	}
	return "Other"
}

func conditionValue(raw string) string {
	switch raw {
	case "True":
		return "true"
	case "False":
		return "false"
	}
	return "unknown"
}

func boolean(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

// points builds the state and usage points of one cycle, within maxPoints.
type points struct {
	result  []metricpoint.Point
	dropped int
	at      time.Time
}

func label(name, value string) metricpoint.Label { return metricpoint.Label{Name: name, Value: value} }

func (builder *points) add(point metricpoint.Point) {
	if len(builder.result) >= maxPoints || math.IsNaN(point.Value) || math.IsInf(point.Value, 0) {
		builder.dropped++
		return
	}
	builder.result = append(builder.result, point)
}

func (builder *points) gauge(name string, labels []metricpoint.Label, value float64, extra ...metricpoint.Label) {
	builder.add(metricpoint.Point{Name: name, Kind: metricpoint.Gauge, Labels: append(slices.Clip(labels), extra...),
		Value: value, Time: builder.at})
}

func (builder *points) counter(name string, labels []metricpoint.Label, value float64, start time.Time) {
	builder.add(metricpoint.Point{Name: name, Kind: metricpoint.Counter, Labels: slices.Clip(labels),
		Value: value, Time: builder.at, Start: start})
}

// oneHot writes one series per word of vocabulary, 1 for current and 0 for the others, as
// kube-state-metrics does.
func (builder *points) oneHot(name string, labels []metricpoint.Label, labelName string, vocabulary []string, current string) {
	for _, value := range vocabulary {
		builder.gauge(name, labels, boolean(value == current), label(labelName, value))
	}
}

// timestamp writes a time from the cluster in Unix seconds, or nothing when it is not a valid time.
func (builder *points) timestamp(name string, labels []metricpoint.Label, raw string) {
	if moment, ok := kube.ParseTime(raw); ok {
		builder.gauge(name, labels, float64(moment.Unix()))
	}
}

// statePoints turns the snapshot into the kube-state-metrics families, which need no
// metrics-server, and the usage families of the containers metrics-server measured.
func statePoints(cluster string, state kube.Snapshot, now time.Time, cpu *cpuEstimator) ([]metricpoint.Point, int, int) {
	builder := &points{at: now}
	missing := 0
	for _, pod := range state.Pods {
		missing += builder.pod(cluster, pod, state, cpu)
	}
	cpu.forgetUnseen()
	for index := range state.States {
		builder.object(cluster, &state.States[index])
	}
	return builder.result, builder.dropped, missing
}

// pod writes the families of one pod and returns how many of its containers have no usage in a
// namespace that metrics-server answered for.
func (builder *points) pod(cluster string, pod kube.Pod, state kube.Snapshot, cpu *cpuEstimator) int {
	metadata := pod.Metadata
	if state.SkipPodState && !state.MetricsIn[metadata.Namespace] {
		return 0
	}
	if !telemetry.ValidName(metadata.Namespace) || !telemetry.ValidName(metadata.Name) {
		return 0
	}
	labels := []metricpoint.Label{label("cluster", cluster), label("namespace", metadata.Namespace),
		label("pod", metadata.Name)}
	if telemetry.ValidName(metadata.UID) {
		labels = append(labels, label("uid", metadata.UID))
	}
	kind, workload := state.Owners.Owner(metadata)
	// The series of a pod name the application it belongs to, as the collector's log and trace
	// resources do (service.name is the workload): Alloy users find them by service_name.
	if telemetry.ValidName(workload) {
		labels = append(labels, label("service_name", workload), label("workload", workload),
			label("workload_type", strings.ToLower(word(kind, append(ownerKinds, "Pod")))))
	}
	statuses := indexStatuses(pod.Status.ContainerStatuses)
	if !state.SkipPodState {
		builder.podState(labels, pod, kind, workload, statuses)
	}
	return builder.usage(labels, pod, state, cpu, statuses)
}

func (builder *points) podState(labels []metricpoint.Label, pod kube.Pod, kind, workload string, statuses containerStatuses) {
	metadata := pod.Metadata
	info := []metricpoint.Label{label("created_by_kind", word(kind, append(ownerKinds, "Pod")))}
	if telemetry.ValidName(workload) {
		info = append(info, label("created_by_name", workload))
	}
	if telemetry.ValidName(pod.Spec.NodeName) {
		info = append(info, label("node", pod.Spec.NodeName))
	}
	info = append(info, label("host_network", strconv.FormatBool(pod.Spec.HostNetwork)))
	builder.gauge("kube_pod_info", labels, 1, info...)
	for _, owner := range metadata.OwnerReferences {
		if telemetry.ValidName(owner.Name) {
			builder.gauge("kube_pod_owner", labels, 1, label("owner_kind", word(owner.Kind, ownerKinds)),
				label("owner_name", owner.Name), label("owner_is_controller", strconv.FormatBool(owner.Controller)))
		}
	}
	created, _ := kube.ParseTime(metadata.CreationTimestamp)
	builder.timestamp("kube_pod_created", labels, metadata.CreationTimestamp)
	builder.timestamp("kube_pod_start_time", labels, pod.Status.StartTime)
	builder.timestamp("kube_pod_deletion_timestamp", labels, metadata.DeletionTimestamp)
	builder.oneHot("kube_pod_status_phase", labels, "phase", podPhases, word(pod.Status.Phase, podPhases))
	if pod.Status.Reason != "" {
		builder.oneHot("kube_pod_status_reason", labels, "reason", podReasons, pod.Status.Reason)
	}
	if pod.Status.QOSClass != "" {
		builder.oneHot("kube_pod_status_qos_class", labels, "qos_class", qosClasses, pod.Status.QOSClass)
	}
	for _, condition := range pod.Status.Conditions {
		switch condition.Type {
		case "Ready":
			builder.oneHot("kube_pod_status_ready", labels, "condition", conditionValues, conditionValue(condition.Status))
		case "PodScheduled":
			builder.oneHot("kube_pod_status_scheduled", labels, "condition", conditionValues, conditionValue(condition.Status))
			if condition.Status == "False" && condition.Reason == "Unschedulable" {
				builder.gauge("kube_pod_status_unschedulable", labels, 1)
			}
		}
	}
	builder.containers("kube_pod_init_container", labels, pod.Spec.InitContainers, indexStatuses(pod.Status.InitContainerStatuses), created)
	builder.containers("kube_pod_container", labels, pod.Spec.Containers, statuses, created)
}

// containers writes the families of the containers, or of the init containers, of one pod.
func (builder *points) containers(
	prefix string, podLabels []metricpoint.Label, containers []kube.Container, statuses containerStatuses, created time.Time,
) {
	for _, container := range containers {
		if !telemetry.ValidName(container.Name) {
			continue
		}
		labels := append(slices.Clip(podLabels), label("container", container.Name))
		requests, limits := container.Resources.Requests, container.Resources.Limits
		if prefix == "kube_pod_container" {
			builder.resource("kube_pod_container_resource_requests", labels, requests.CPU, requests.Memory)
			builder.resource("kube_pod_container_resource_limits", labels, limits.CPU, limits.Memory)
		}
		status, ok := statuses.lookup(container.Name)
		if !ok {
			continue // not started yet: Kubernetes has nothing to say about it
		}
		info := []metricpoint.Label{}
		if image := telemetry.SanitizeLabel(status.Image, 512); image != "" {
			info = append(info, label("image", image))
		}
		builder.gauge(prefix+"_info", labels, 1, info...)
		builder.gauge(prefix+"_status_ready", labels, boolean(status.Ready))
		builder.gauge(prefix+"_status_running", labels, boolean(status.State.Running != nil))
		builder.gauge(prefix+"_status_waiting", labels, boolean(status.State.Waiting != nil))
		builder.gauge(prefix+"_status_terminated", labels, boolean(status.State.Terminated != nil))
		builder.counter(prefix+"_status_restarts_total", labels, float64(max(status.RestartCount, 0)), created)
		if waiting := status.State.Waiting; waiting != nil && waiting.Reason != "" {
			builder.gauge(prefix+"_status_waiting_reason", labels, 1, label("reason", word(waiting.Reason, waitingReasons)))
		}
		if terminated := status.State.Terminated; terminated != nil && terminated.Reason != "" {
			builder.gauge(prefix+"_status_terminated_reason", labels, 1, label("reason", word(terminated.Reason, terminatedReasons)))
		}
		if running := status.State.Running; running != nil && prefix == "kube_pod_container" {
			builder.timestamp("kube_pod_container_state_started", labels, running.StartedAt)
		}
		if last := status.LastState.Terminated; last.Reason != "" && prefix == "kube_pod_container" {
			builder.gauge("kube_pod_container_status_last_terminated_reason", labels, 1,
				label("reason", word(last.Reason, terminatedReasons)))
			builder.gauge("kube_pod_container_status_last_terminated_exitcode", labels, float64(last.ExitCode))
			builder.timestamp("kube_pod_container_status_last_terminated_timestamp", labels, last.FinishedAt)
		}
	}
}

// resource writes the CPU and memory of a request or limit. A missing or malformed quantity is
// left out.
func (builder *points) resource(name string, labels []metricpoint.Label, cpu, memory string) {
	if value, err := kube.ParseQuantity(cpu); err == nil && cpu != "" {
		builder.gauge(name, labels, value, label("resource", "cpu"), label("unit", "core"))
	}
	if value, err := kube.ParseQuantity(memory); err == nil && memory != "" {
		builder.gauge(name, labels, value, label("resource", "memory"), label("unit", "byte"))
	}
}

// usage writes what metrics-server measured. A container it has no measurement for gets no point:
// never a 0 that would look like an idle container.
func (builder *points) usage(podLabels []metricpoint.Label, pod kube.Pod, state kube.Snapshot, cpu *cpuEstimator, statuses containerStatuses) int {
	if !state.MetricsIn[pod.Metadata.Namespace] {
		return 0
	}
	missing := 0
	for _, container := range pod.Spec.Containers {
		if !telemetry.ValidName(container.Name) {
			continue
		}
		used, present := matchingUsage(state.Usage, kube.ContainerKey{
			Namespace: pod.Metadata.Namespace, Pod: pod.Metadata.Name, Container: container.Name,
		}, pod.Metadata.UID)
		if !present {
			if pod.Status.Phase == "Running" {
				missing++
			}
			continue
		}
		at := builder.at
		if !used.Timestamp.IsZero() && !used.Timestamp.After(builder.at.Add(maxFuture)) {
			at = used.Timestamp
		}
		labels := append(slices.Clip(podLabels), label("container", container.Name))
		builder.add(metricpoint.Point{Name: "container_memory_working_set_bytes", Labels: labels,
			Value: used.MemoryBytes, Time: at})
		builder.add(metricpoint.Point{Name: "log_sentinel_container_cpu_usage_cores", Labels: labels,
			Value: used.CPUMillicores / 1000, Time: at})
		status, _ := statuses.lookup(container.Name)
		uid := used.PodUID
		if uid == "" {
			uid = pod.Metadata.UID
		}
		total := cpu.update(cpuKey{uid, pod.Metadata.Namespace, pod.Metadata.Name, container.Name, status.RestartCount}, used, at)
		builder.add(metricpoint.Point{Name: "container_cpu_usage_seconds_total", Kind: metricpoint.Counter,
			Labels: append(labels, label("estimated", "true")), Value: total.seconds, Time: at, Start: total.start})
	}
	return missing
}

// object writes the families of one workload or other kept resource.
func (builder *points) object(cluster string, object *kube.StateObject) {
	metadata := object.Metadata
	if !telemetry.ValidName(metadata.Namespace) || !telemetry.ValidName(metadata.Name) {
		return
	}
	labels := []metricpoint.Label{label("cluster", cluster), label("namespace", metadata.Namespace)}
	status := &object.Status
	generation := func(prefix string) {
		builder.gauge(prefix+"_metadata_generation", labels, float64(metadata.Generation))
		builder.gauge(prefix+"_status_observed_generation", labels, float64(status.ObservedGeneration))
	}
	switch object.Kind {
	case "deployments":
		labels = append(labels, label("deployment", metadata.Name))
		builder.gauge("kube_deployment_spec_replicas", labels, float64(object.DesiredReplicas()))
		builder.gauge("kube_deployment_status_replicas", labels, float64(status.Replicas))
		builder.gauge("kube_deployment_status_replicas_available", labels, float64(status.AvailableReplicas))
		builder.gauge("kube_deployment_status_replicas_ready", labels, float64(status.ReadyReplicas))
		builder.gauge("kube_deployment_status_replicas_updated", labels, float64(status.UpdatedReplicas))
		builder.gauge("kube_deployment_status_replicas_unavailable", labels, float64(status.UnavailableReplicas))
		generation("kube_deployment")
		builder.conditions("kube_deployment_status_condition", labels, status.Conditions, deploymentConditions)
	case "statefulsets":
		labels = append(labels, label("statefulset", metadata.Name))
		builder.gauge("kube_statefulset_replicas", labels, float64(object.DesiredReplicas()))
		builder.gauge("kube_statefulset_status_replicas", labels, float64(status.Replicas))
		builder.gauge("kube_statefulset_status_replicas_ready", labels, float64(status.ReadyReplicas))
		builder.gauge("kube_statefulset_status_replicas_available", labels, float64(status.AvailableReplicas))
		builder.gauge("kube_statefulset_status_replicas_current", labels, float64(status.CurrentReplicas))
		builder.gauge("kube_statefulset_status_replicas_updated", labels, float64(status.UpdatedReplicas))
		generation("kube_statefulset")
	case "daemonsets":
		labels = append(labels, label("daemonset", metadata.Name))
		builder.gauge("kube_daemonset_status_desired_number_scheduled", labels, float64(status.DesiredNumberScheduled))
		builder.gauge("kube_daemonset_status_current_number_scheduled", labels, float64(status.CurrentNumberScheduled))
		builder.gauge("kube_daemonset_status_updated_number_scheduled", labels, float64(status.UpdatedNumberScheduled))
		builder.gauge("kube_daemonset_status_number_ready", labels, float64(status.NumberReady))
		builder.gauge("kube_daemonset_status_number_available", labels, float64(status.NumberAvailable))
		builder.gauge("kube_daemonset_status_number_unavailable", labels, float64(status.NumberUnavailable))
		builder.gauge("kube_daemonset_status_number_misscheduled", labels, float64(status.NumberMisscheduled))
		generation("kube_daemonset")
	case "replicasets":
		labels = append(labels, label("replicaset", metadata.Name))
		builder.gauge("kube_replicaset_spec_replicas", labels, float64(object.DesiredReplicas()))
		builder.gauge("kube_replicaset_status_replicas", labels, float64(status.Replicas))
		builder.gauge("kube_replicaset_status_ready_replicas", labels, float64(status.ReadyReplicas))
		builder.owners("kube_replicaset_owner", labels, metadata.OwnerReferences)
	case "jobs":
		labels = append(labels, label("job_name", metadata.Name))
		builder.gauge("kube_job_status_active", labels, float64(status.Active))
		builder.gauge("kube_job_status_succeeded", labels, float64(status.Succeeded))
		builder.gauge("kube_job_status_failed", labels, float64(status.Failed))
		builder.timestamp("kube_job_status_start_time", labels, status.StartTime)
		builder.timestamp("kube_job_status_completion_time", labels, status.CompletionTime)
		builder.conditions("kube_job_status_condition", labels, status.Conditions, jobConditions)
		builder.owners("kube_job_owner", labels, metadata.OwnerReferences)
	case "cronjobs":
		labels = append(labels, label("cronjob", metadata.Name))
		builder.gauge("kube_cronjob_status_active", labels, float64(status.Active))
		builder.gauge("kube_cronjob_spec_suspend", labels, boolean(object.Spec.Suspend != nil && *object.Spec.Suspend))
		builder.timestamp("kube_cronjob_status_last_schedule_time", labels, status.LastScheduleTime)
		builder.timestamp("kube_cronjob_status_last_successful_time", labels, status.LastSuccessfulTime)
	case "horizontalpodautoscalers":
		labels = append(labels, label("horizontalpodautoscaler", metadata.Name))
		minimum := int64(1)
		if object.Spec.MinReplicas != nil {
			minimum = *object.Spec.MinReplicas
		}
		builder.gauge("kube_horizontalpodautoscaler_spec_min_replicas", labels, float64(minimum))
		builder.gauge("kube_horizontalpodautoscaler_spec_max_replicas", labels, float64(object.Spec.MaxReplicas))
		builder.gauge("kube_horizontalpodautoscaler_status_current_replicas", labels, float64(status.CurrentReplicas))
		builder.gauge("kube_horizontalpodautoscaler_status_desired_replicas", labels, float64(status.DesiredReplicas))
		builder.conditions("kube_horizontalpodautoscaler_status_condition", labels, status.Conditions, autoscalerConditions)
	case "poddisruptionbudgets":
		labels = append(labels, label("poddisruptionbudget", metadata.Name))
		builder.gauge("kube_poddisruptionbudget_status_current_healthy", labels, float64(status.CurrentHealthy))
		builder.gauge("kube_poddisruptionbudget_status_desired_healthy", labels, float64(status.DesiredHealthy))
		builder.gauge("kube_poddisruptionbudget_status_pod_disruptions_allowed", labels, float64(status.DisruptionsAllowed))
		builder.gauge("kube_poddisruptionbudget_status_expected_pods", labels, float64(status.ExpectedPods))
	case "persistentvolumeclaims":
		labels = append(labels, label("persistentvolumeclaim", metadata.Name))
		builder.oneHot("kube_persistentvolumeclaim_status_phase", labels, "phase", claimPhases, status.Phase)
		if value, err := kube.ParseQuantity(object.Spec.Resources.Requests.Storage); err == nil {
			builder.gauge("kube_persistentvolumeclaim_resource_requests_storage_bytes", labels, value)
		}
	case "services":
		labels = append(labels, label("service", metadata.Name))
		builder.gauge("kube_service_info", labels, 1)
		builder.gauge("kube_service_spec_type", labels, 1, label("type", word(object.Spec.Type, serviceTypes)))
	case "endpointslices":
		if !telemetry.ValidName(metadata.Labels.ServiceName) {
			return
		}
		labels = append(labels, label("endpoint", metadata.Labels.ServiceName), label("endpointslice", metadata.Name))
		ready := 0
		for _, endpoint := range object.Endpoints {
			if endpoint.Conditions.Ready == nil || *endpoint.Conditions.Ready {
				ready++
			}
		}
		builder.gauge("kube_endpoint_address_available", labels, float64(ready))
		builder.gauge("kube_endpoint_address_not_ready", labels, float64(len(object.Endpoints)-ready))
	case "resourcequotas":
		labels = append(labels, label("resourcequota", metadata.Name))
		builder.quota(labels, "hard", status.Hard)
		builder.quota(labels, "used", status.Used)
	case "deploymentconfigs":
		labels = append(labels, label("deploymentconfig", metadata.Name))
		builder.gauge("openshift_deploymentconfig_spec_replicas", labels, float64(object.DesiredReplicas()))
		builder.gauge("openshift_deploymentconfig_status_replicas_available", labels, float64(status.AvailableReplicas))
		builder.gauge("openshift_deploymentconfig_status_replicas_ready", labels, float64(status.ReadyReplicas))
		builder.gauge("openshift_deploymentconfig_status_replicas_updated", labels, float64(status.UpdatedReplicas))
		builder.gauge("openshift_deploymentconfig_status_replicas_unavailable", labels, float64(status.UnavailableReplicas))
	}
}

// conditions writes the known conditions one-hot over true, false and unknown.
func (builder *points) conditions(name string, labels []metricpoint.Label, conditions []kube.StateCondition, known []string) {
	for _, condition := range conditions {
		if slices.Contains(known, condition.Type) {
			builder.oneHot(name, append(slices.Clip(labels), label("condition", condition.Type)), "status",
				conditionValues, conditionValue(condition.Status))
		}
	}
}

func (builder *points) owners(name string, labels []metricpoint.Label, owners []kube.Owner) {
	for _, owner := range owners {
		if telemetry.ValidName(owner.Name) {
			builder.gauge(name, labels, 1, label("owner_kind", word(owner.Kind, ownerKinds)),
				label("owner_name", owner.Name), label("owner_is_controller", strconv.FormatBool(owner.Controller)))
		}
	}
}

// quota writes the quantities of a ResourceQuota whose resource names look like resource names,
// in name order, at most maxQuotaResources of them.
func (builder *points) quota(labels []metricpoint.Label, kind string, values map[string]string) {
	names := make([]string, 0, len(values))
	for name := range values {
		if quotaResource.MatchString(name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names[:min(len(names), maxQuotaResources)] {
		if value, err := kube.ParseQuantity(values[name]); err == nil {
			builder.gauge("kube_resourcequota", labels, value, label("resource", name), label("type", kind))
		}
	}
}

// maxCPUGap is the longest time between two measurements that one rate may stand for.
const maxCPUGap = 10 * time.Minute

// cpuKey identifies one run of a container: a recreated pod has another uid, a restart another
// count, so neither inherits the history of the last.
type cpuKey struct {
	uid, namespace, pod, container string
	restarts                       int64
}

type cpuTotal struct {
	seconds float64
	start   time.Time
	at      time.Time
	seen    bool
}

// cpuEstimator turns the CPU rate of metrics-server into a counter like the one of cAdvisor, by
// adding rate x time between two measurement windows. A window seen before is not added twice. It
// keeps the containers of the last cycle only. It is an estimate, and is labelled so.
type cpuEstimator struct{ totals map[cpuKey]*cpuTotal }

func newCPUEstimator() *cpuEstimator { return &cpuEstimator{totals: map[cpuKey]*cpuTotal{}} }

func (estimator *cpuEstimator) update(key cpuKey, used kube.Usage, at time.Time) cpuTotal {
	total, known := estimator.totals[key]
	var elapsed time.Duration
	if known {
		elapsed = at.Sub(total.at)
	}
	if known && elapsed <= 0 { // the same window again, or the clock went back
		total.seen = true
		return *total
	}
	if !known || elapsed > maxCPUGap {
		start := at
		if used.Window > 0 {
			start = at.Add(-used.Window)
		}
		total = &cpuTotal{start: start, at: at, seconds: used.CPUMillicores / 1000 * at.Sub(start).Seconds()}
		estimator.totals[key] = total
		total.seen = true
		return *total
	}
	if sum := total.seconds + used.CPUMillicores/1000*elapsed.Seconds(); !math.IsInf(sum, 0) {
		total.seconds = sum
	}
	total.at, total.seen = at, true
	return *total
}

// forgetUnseen drops the containers the last cycle did not measure.
func (estimator *cpuEstimator) forgetUnseen() {
	for key, total := range estimator.totals {
		if !total.seen {
			delete(estimator.totals, key)
			continue
		}
		total.seen = false
	}
}
