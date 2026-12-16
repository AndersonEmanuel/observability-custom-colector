package collector

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	// settlingTime is how long a new resource may take to get a volume, an address or endpoints.
	settlingTime = 5 * time.Minute

	maxListedNames = 5
	nearLimit      = 90 // percent of a quota

	volumeNearLimit = 85 // percent of the space or of the inodes
	volumeFull      = 95

	renewalGrace = 24 * time.Hour

	stateHealthy  = "healthy"
	stateUnknown  = "unknown"
	stateDegraded = "degraded"
	stateCritical = "critical"
)

// ResourceReader is the Kubernetes API as the resource reader needs it.
type ResourceReader interface {
	ReadResources(cycleContext context.Context, kinds []string) (*kube.Resources, error)
}

// ResourceWatch reads the resources apart from the metrics cycle, which takes each reading once.
type ResourceWatch struct {
	cluster  string
	kinds    []string
	reader   ResourceReader
	log      *slog.Logger
	now      func() time.Time
	latest   atomic.Pointer[[]telemetry.ResourceStatus]
	failures []kube.ReadFailure
}

// NewResourceWatch reads the given kinds with reader, which nothing else may use.
func NewResourceWatch(cluster string, kinds []string, reader ResourceReader, log *slog.Logger) *ResourceWatch {
	return &ResourceWatch{
		cluster: cluster, kinds: kinds, reader: reader, log: log,
		now: func() time.Time { return time.Now().UTC() },
	}
}

// Run reads every interval until cycleContext is done.
func (resourceWatch *ResourceWatch) Run(cycleContext context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		resourceWatch.read(cycleContext)
		select {
		case <-cycleContext.Done():
			return
		case <-ticker.C:
		}
	}
}

func (resourceWatch *ResourceWatch) read(cycleContext context.Context) {
	state, err := resourceWatch.reader.ReadResources(cycleContext, resourceWatch.kinds)
	if err != nil { // only when cycleContext is done
		return
	}
	statuses := evaluateResources(resourceWatch.cluster, state, resourceWatch.now())
	resourceWatch.latest.Store(&statuses)
	resourceWatch.log.Info("cluster resources", "resources", len(statuses), "failed", len(state.Failures), "skipped", state.Skipped)
	resourceWatch.reportFailures(state.Failures)
}

// take returns the last reading, or nothing when it was already taken.
func (resourceWatch *ResourceWatch) take() []telemetry.ResourceStatus {
	if statuses := resourceWatch.latest.Swap(nil); statuses != nil {
		return *statuses
	}
	return nil
}

// reportFailures names what could not be read, once per change. The names are the kinds and the
// namespaces of the settings, not text from the cluster.
func (resourceWatch *ResourceWatch) reportFailures(failures []kube.ReadFailure) {
	if slices.Equal(failures, resourceWatch.failures) {
		return
	}
	resourceWatch.failures = failures
	if len(failures) == 0 {
		resourceWatch.log.Info("every chosen resource can be read")
		return
	}
	var shown []string
	for _, failure := range failures[:min(len(failures), maxNamesLogged)] {
		shown = append(shown, failure.Namespace+"/"+failure.Kind+":"+failure.Reason)
	}
	resourceWatch.log.Warn("resources left out", "count", len(failures), "resources", strings.Join(shown, ","))
}

// verdict collects what is wrong with one resource. The state is the worst of its reasons.
type verdict struct {
	state   string
	reasons []string
	details map[string]string
}

func (verdict *verdict) add(reason, state string) {
	order := []string{stateHealthy, stateUnknown, stateDegraded, stateCritical}
	if slices.Index(order, state) > slices.Index(order, verdict.state) {
		verdict.state = state
	}
	if !slices.Contains(verdict.reasons, reason) {
		verdict.reasons = append(verdict.reasons, reason)
	}
}

// set keeps a detail as one clean, masked and short line. An empty one is left out.
func (verdict *verdict) set(name, value string) {
	value = telemetry.SanitizeLabel(telemetry.SanitizeText(value, telemetry.MaxResourceDetail), telemetry.MaxResourceDetail)
	if value != "" {
		verdict.details[name] = value
	}
}

// at leaves out a time that is not known.
func (verdict *verdict) at(name string, value time.Time) {
	if !value.IsZero() {
		verdict.set(name, value.UTC().Format(time.RFC3339))
	}
}

func (verdict *verdict) count(name string, value int64) {
	verdict.set(name, strconv.FormatInt(value, 10))
}

// names keeps the first names and how many are not shown.
func (verdict *verdict) names(name string, values []string) {
	shown := values[:min(len(values), maxListedNames)]
	const room = telemetry.MaxResourceDetail - len(" (+99999)")
	for len(shown) > 1 && len(strings.Join(shown, ", ")) > room {
		shown = shown[:len(shown)-1]
	}
	text := telemetry.SanitizeLabel(strings.Join(shown, ", "), room)
	if hidden := len(values) - len(shown); hidden > 0 {
		text += " (+" + strconv.Itoa(hidden) + ")"
	}
	verdict.set(name, text)
}

type evaluation struct {
	cluster  string
	now      time.Time
	state    *kube.Resources
	statuses []telemetry.ResourceStatus
}

// evaluateResources gives every resource a state, with reasons from a closed list.
func evaluateResources(cluster string, state *kube.Resources, now time.Time) []telemetry.ResourceStatus {
	evaluationState := &evaluation{cluster: cluster, now: now, state: state}
	for _, claim := range state.Claims {
		evaluationState.report("persistentvolumeclaims", claim.ResourceMeta, func(verdict *verdict) { evaluationState.claim(verdict, claim) })
	}
	for _, ingress := range state.Ingresses {
		evaluationState.report("ingresses", ingress.ResourceMeta, func(verdict *verdict) { evaluationState.ingress(verdict, ingress) })
	}
	for _, route := range state.Routes {
		evaluationState.report("routes", route.ResourceMeta, func(verdict *verdict) { evaluationState.route(verdict, route) })
	}
	if state.ReportServices {
		for _, key := range sortedKeys(state.Services) {
			service := state.Services[key]
			evaluationState.report("services", service.ResourceMeta, func(verdict *verdict) { evaluationState.service(verdict, service) })
		}
	}
	for _, workload := range state.Workloads {
		evaluationState.report(workload.Kind, workload.ResourceMeta, func(verdict *verdict) { evaluateWorkload(verdict, workload) })
	}
	for _, autoscaler := range state.Autoscalers {
		evaluationState.report("horizontalpodautoscalers", autoscaler.ResourceMeta, func(verdict *verdict) { evaluateAutoscaler(verdict, autoscaler) })
	}
	for _, job := range state.CronJobs {
		evaluationState.report("cronjobs", job.ResourceMeta, func(verdict *verdict) { evaluationState.cronJob(verdict, job) })
	}
	for _, quota := range state.Quotas {
		evaluationState.report("resourcequotas", quota.ResourceMeta, func(verdict *verdict) { evaluateQuota(verdict, quota) })
	}
	for _, job := range state.Jobs {
		evaluationState.report("jobs", job.ResourceMeta, func(verdict *verdict) { evaluateJob(verdict, job) })
	}
	for _, budget := range state.Budgets {
		evaluationState.report("poddisruptionbudgets", budget.ResourceMeta, func(verdict *verdict) { evaluateBudget(verdict, budget) })
	}
	for _, key := range sortedKeys(state.LastBuilds) {
		// One for each BuildConfig: the list would grow with every build.
		evaluationState.report("builds", kube.ResourceMeta{Namespace: key.Namespace, Name: key.Name}, func(verdict *verdict) {
			evaluateBuild(verdict, state.LastBuilds[key])
		})
	}
	for _, stream := range state.ImageStreams {
		evaluationState.report("imagestreams", stream.ResourceMeta, func(verdict *verdict) { evaluateImageStream(verdict, stream) })
	}
	for _, certificate := range state.Certificates {
		evaluationState.report("certificates", certificate.ResourceMeta, func(verdict *verdict) { evaluationState.certificate(verdict, certificate) })
	}
	for _, route := range state.HTTPRoutes {
		evaluationState.report("httproutes", route.ResourceMeta, func(verdict *verdict) { evaluateHTTPRoute(verdict, route) })
	}
	return evaluationState.statuses
}

func sortedKeys[V any](objects map[kube.ObjectKey]V) []kube.ObjectKey {
	return slices.SortedFunc(maps.Keys(objects), func(firstKey, secondKey kube.ObjectKey) int {
		return cmp.Or(cmp.Compare(firstKey.Namespace, secondKey.Namespace), cmp.Compare(firstKey.Name, secondKey.Name))
	})
}

func (evaluation *evaluation) report(kind string, meta kube.ResourceMeta, evaluate func(*verdict)) {
	verdict := &verdict{state: stateHealthy, reasons: []string{}, details: map[string]string{}}
	evaluate(verdict)
	status := telemetry.ResourceStatus{
		Cluster: evaluation.cluster, Namespace: meta.Namespace, Name: meta.Name, Kind: kind, ObservedAt: evaluation.now,
		State: verdict.state, Reasons: verdict.reasons, Details: verdict.details,
	}
	if year := meta.CreationTimestamp.Year(); year > 1970 && year < 9999 {
		created := meta.CreationTimestamp.UTC()
		status.CreatedAt = &created
	}
	evaluation.statuses = append(evaluation.statuses, status)
}

func (evaluation *evaluation) settled(meta kube.ResourceMeta) bool {
	return evaluation.now.Sub(meta.CreationTimestamp) >= settlingTime
}

func (evaluation *evaluation) claim(verdict *verdict, claim kube.Claim) {
	switch {
	case claim.Status.Phase == "Lost":
		verdict.add("pvc_lost", stateCritical)
	case claim.Status.Phase == "Pending" && evaluation.settled(claim.ResourceMeta):
		verdict.add("pvc_pending", stateDegraded)
	}
	if hasCondition(claim.Status.Conditions, "Resizing", "True") ||
		hasCondition(claim.Status.Conditions, "FileSystemResizePending", "True") {
		verdict.add("resize_pending", stateDegraded)
	}
	verdict.set("phase", claim.Status.Phase)
	verdict.set("capacity", claim.Status.Capacity.Storage)
	verdict.set("requested", claim.Spec.Resources.Requests.Storage)
	verdict.set("storage_class", claim.Spec.StorageClass)
	verdict.names("access_modes", claim.Spec.AccessModes)
	if usage, ok := evaluation.state.VolumeUsage[kube.ObjectKey{Namespace: claim.Namespace, Name: claim.Name}]; ok {
		evaluateUsage(verdict, usage)
	}
}

func evaluateUsage(v *verdict, usage kube.VolumeUsage) {
	switch highest := max(usage.Space, usage.Inodes); {
	case highest >= volumeFull:
		v.add("volume_full", stateCritical)
	case highest >= volumeNearLimit:
		v.add("volume_near_limit", stateDegraded)
	}
	for name, percent := range map[string]float64{"used_percent": usage.Space, "inodes_used_percent": usage.Inodes} {
		if percent >= 0 {
			v.count(name, int64(percent)) // rounded down, so that it never shows a limit not reached
		}
	}
}
func (evaluation *evaluation) ingress(verdict *verdict, ingress kube.Ingress) {
	var hosts, addresses []string
	for _, rule := range ingress.Spec.Rules {
		if rule.Host != "" && !slices.Contains(hosts, rule.Host) {
			hosts = append(hosts, rule.Host)
		}
	}
	for _, balancer := range ingress.Status.LoadBalancer.Ingress {
		if address := cmp.Or(balancer.Hostname, balancer.IP); address != "" {
			addresses = append(addresses, address)
		}
	}
	if len(addresses) == 0 && evaluation.settled(ingress.ResourceMeta) {
		verdict.add("no_address", stateDegraded)
	}
	evaluation.backends(verdict, ingress.ResourceMeta, ingress.Backends())
	verdict.set("class", ingress.Spec.Class)
	verdict.names("hosts", hosts)
	verdict.names("address", addresses)
	if ingress.Spec.TLS {
		verdict.set("tls", "true")
	}
}

func (evaluation *evaluation) route(verdict *verdict, route kube.Route) {
	admitted, refused := false, false
	for _, router := range route.Status.Ingress {
		admitted = admitted || hasCondition(router.Conditions, "Admitted", "True")
		refused = refused || hasCondition(router.Conditions, "Admitted", "False")
	}
	if refused && !admitted {
		verdict.add("route_not_admitted", stateCritical)
	}
	evaluation.backends(verdict, route.ResourceMeta, route.Backends())
	verdict.set("hosts", route.Spec.Host)
	verdict.set("tls", route.Spec.TLS.Termination)
}

// backends checks each Service on its own: one that works must not hide one that does not.
func (evaluation *evaluation) backends(verdict *verdict, meta kube.ResourceMeta, names []string) {
	verdict.names("backends", names)
	for _, name := range names {
		service, found := evaluation.state.Services[kube.ObjectKey{Namespace: meta.Namespace, Name: name}]
		switch {
		case !found && evaluation.state.ServicesIn[meta.Namespace]:
			verdict.add("backend_missing", stateCritical)
		case !found:
			verdict.add("not_readable", stateUnknown)
		case !service.NeedsEndpoints() || evaluation.readyEndpoints(service) > 0:
		case !evaluation.state.EndpointsIn[meta.Namespace]:
			verdict.add("not_readable", stateUnknown)
		case evaluation.settled(meta) && evaluation.settled(service.ResourceMeta):
			verdict.add("backend_unavailable", stateCritical)
		}
	}
}

func (evaluation *evaluation) readyEndpoints(service kube.Service) int {
	return evaluation.state.ReadyEndpoints[kube.ObjectKey{Namespace: service.Namespace, Name: service.Name}]
}

func (evaluation *evaluation) service(verdict *verdict, service kube.Service) {
	if service.NeedsEndpoints() {
		ready := evaluation.readyEndpoints(service)
		switch {
		case ready == 0 && !evaluation.state.EndpointsIn[service.Namespace]:
			verdict.add("not_readable", stateUnknown)
		case ready == 0 && evaluation.settled(service.ResourceMeta):
			verdict.add("no_ready_endpoints", stateDegraded)
		}
		if evaluation.state.EndpointsIn[service.Namespace] {
			verdict.count("ready_endpoints", int64(ready))
		}
	}
	var ports []string
	for _, port := range service.Spec.Ports {
		ports = append(ports, strconv.FormatInt(port.Port, 10)+"/"+cmp.Or(port.Protocol, "TCP"))
	}
	verdict.set("type", cmp.Or(service.Spec.Type, "ClusterIP"))
	verdict.names("ports", ports)
}

func evaluateWorkload(v *verdict, workload kube.Workload) {
	desired, available := workload.Replicas()
	switch {
	case available >= desired:
	case available == 0:
		v.add("replicas_unavailable", stateCritical)
	default:
		v.add("replicas_unavailable", stateDegraded)
	}
	if (workload.Kind == "deployments" || workload.Kind == "deploymentconfigs") &&
		hasCondition(workload.Status.Conditions, "Progressing", "False") {
		v.add("rollout_stuck", stateDegraded)
	}
	v.count("desired", desired)
	v.count("available", available)
}

func evaluateAutoscaler(v *verdict, autoscaler kube.Autoscaler) {
	low, high, current := int64(1), autoscaler.Spec.MaxReplicas, autoscaler.Status.CurrentReplicas
	if autoscaler.Spec.MinReplicas != nil {
		low = *autoscaler.Spec.MinReplicas
	}
	if high > low && current >= high {
		v.add("at_max_replicas", stateDegraded)
	}
	for _, condition := range autoscaler.Status.Conditions {
		// ScalingDisabled: somebody scaled the workload to zero on purpose.
		if condition.Type == "ScalingActive" && condition.Status == "False" && condition.Reason != "ScalingDisabled" {
			v.add("scaling_inactive", stateDegraded)
		}
	}
	v.count("min_replicas", low)
	v.count("max_replicas", high)
	v.count("current_replicas", current)
}

func (evaluation *evaluation) cronJob(verdict *verdict, job kube.CronJob) {
	scheduled, succeeded := job.Status.LastScheduleTime, job.Status.LastSuccessfulTime
	// A run that has just started may not be in the list of active ones yet.
	if !job.Spec.Suspend && !bool(job.Status.Active) && !scheduled.IsZero() &&
		evaluation.now.Sub(scheduled) > settlingTime && scheduled.Sub(succeeded) > settlingTime {
		verdict.add("last_run_failed", stateDegraded)
	}
	verdict.set("schedule", job.Spec.Schedule)
	verdict.set("suspended", strconv.FormatBool(job.Spec.Suspend))
	verdict.at("last_schedule", scheduled)
	verdict.at("last_success", succeeded)
}

func evaluateQuota(v *verdict, quota kube.Quota) {
	highest, resource := -1.0, ""
	for _, name := range slices.Sorted(maps.Keys(quota.Status.Hard)) {
		hard, err := kube.ParseQuantity(quota.Status.Hard[name])
		used, usedErr := kube.ParseQuantity(cmp.Or(quota.Status.Used[name], "0"))
		if err != nil || usedErr != nil || hard <= 0 { // a hard limit of zero forbids the resource
			continue
		}
		if percent := used / hard * 100; percent > highest {
			highest, resource = percent, name
		}
	}
	switch {
	case highest >= 100:
		v.add("quota_exhausted", stateCritical)
	case highest >= nearLimit:
		v.add("quota_near_limit", stateDegraded)
	}
	if resource != "" {
		v.set("highest_usage", strconv.FormatFloat(highest, 'f', 0, 64)+"% "+resource)
	}
}

func evaluateJob(v *verdict, job kube.Job) {
	for _, result := range []string{"Failed", "Complete"} {
		if hasCondition(job.Status.Conditions, result, "True") {
			v.set("last_result", result)
		}
	}
	if hasCondition(job.Status.Conditions, "Failed", "True") {
		v.add("job_failed", stateDegraded)
	}
	v.at("finished_at", job.Status.CompletionTime)
}

func evaluateBudget(v *verdict, budget kube.DisruptionBudget) {
	if budget.Status.CurrentHealthy < budget.Status.DesiredHealthy {
		v.add("below_minimum_healthy", stateDegraded)
	}
	v.count("current_healthy", budget.Status.CurrentHealthy)
	v.count("desired_healthy", budget.Status.DesiredHealthy)
	v.count("disruptions_allowed", budget.Status.DisruptionsAllowed)
}

func evaluateBuild(v *verdict, build kube.Build) {
	if build.Status.Phase == "Failed" || build.Status.Phase == "Error" {
		v.add("build_failed", stateDegraded)
	}
	v.set("last_result", build.Status.Phase)
	v.at("finished_at", build.Status.FinishedAt)
}

func evaluateImageStream(v *verdict, stream kube.ImageStream) {
	var failed []string
	for _, tag := range stream.Status.Tags {
		if hasCondition(tag.Conditions, "ImportSuccess", "False") {
			failed = append(failed, tag.Tag)
		}
	}
	if len(failed) > 0 {
		v.add("import_failed", stateDegraded)
	}
	v.names("failed_tags", failed)
}

func (evaluation *evaluation) certificate(verdict *verdict, certificate kube.Certificate) {
	expires, renews := certificate.Status.NotAfter, certificate.Status.RenewalTime
	if !expires.IsZero() && !evaluation.now.Before(expires) {
		verdict.add("certificate_expired", stateCritical)
	}
	if hasCondition(certificate.Status.Conditions, "Ready", "False") && evaluation.settled(certificate.ResourceMeta) {
		verdict.add("certificate_not_ready", stateCritical)
	}
	if !renews.IsZero() && evaluation.now.Sub(renews) > renewalGrace {
		verdict.add("renewal_overdue", stateDegraded)
	}
	verdict.at("expires_at", expires)
	verdict.at("renews_at", renews)
	verdict.names("hosts", certificate.Spec.DNSNames)
}

// An HTTPRoute is admitted when one of its gateways accepts it.
func evaluateHTTPRoute(v *verdict, route kube.HTTPRoute) {
	accepted, refused := false, false
	for _, parent := range route.Status.Parents {
		accepted = accepted || hasCondition(parent.Conditions, "Accepted", "True")
		refused = refused || hasCondition(parent.Conditions, "Accepted", "False")
		if hasCondition(parent.Conditions, "ResolvedRefs", "False") {
			v.add("references_unresolved", stateCritical)
		}
	}
	if !accepted && refused {
		v.add("route_not_admitted", stateCritical)
	}
	v.names("hosts", route.Spec.Hostnames)
}

func hasCondition(conditions []kube.StateCondition, kind, status string) bool {
	return slices.ContainsFunc(conditions, func(condition kube.StateCondition) bool {
		return condition.Type == kind && condition.Status == status
	})
}
