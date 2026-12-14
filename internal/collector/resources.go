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
	ReadResources(ctx context.Context, kinds []string) (*kube.Resources, error)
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

// Run reads every interval until ctx is done.
func (w *ResourceWatch) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		w.read(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *ResourceWatch) read(ctx context.Context) {
	state, err := w.reader.ReadResources(ctx, w.kinds)
	if err != nil { // only when ctx is done
		return
	}
	statuses := evaluateResources(w.cluster, state, w.now())
	w.latest.Store(&statuses)
	w.log.Info("cluster resources", "resources", len(statuses), "failed", len(state.Failures), "skipped", state.Skipped)
	w.reportFailures(state.Failures)
}

// take returns the last reading, or nothing when it was already taken.
func (w *ResourceWatch) take() []telemetry.ResourceStatus {
	if statuses := w.latest.Swap(nil); statuses != nil {
		return *statuses
	}
	return nil
}

// reportFailures names what could not be read, once per change. The names are the kinds and the
// namespaces of the settings, not text from the cluster.
func (w *ResourceWatch) reportFailures(failures []kube.ReadFailure) {
	if slices.Equal(failures, w.failures) {
		return
	}
	w.failures = failures
	if len(failures) == 0 {
		w.log.Info("every chosen resource can be read")
		return
	}
	var shown []string
	for _, failure := range failures[:min(len(failures), maxNamesLogged)] {
		shown = append(shown, failure.Namespace+"/"+failure.Kind+":"+failure.Reason)
	}
	w.log.Warn("resources left out", "count", len(failures), "resources", strings.Join(shown, ","))
}

// verdict collects what is wrong with one resource. The state is the worst of its reasons.
type verdict struct {
	state   string
	reasons []string
	details map[string]string
}

func (v *verdict) add(reason, state string) {
	order := []string{stateHealthy, stateUnknown, stateDegraded, stateCritical}
	if slices.Index(order, state) > slices.Index(order, v.state) {
		v.state = state
	}
	if !slices.Contains(v.reasons, reason) {
		v.reasons = append(v.reasons, reason)
	}
}

// set keeps a detail as one clean, masked and short line. An empty one is left out.
func (v *verdict) set(name, value string) {
	value = telemetry.SanitizeLabel(telemetry.SanitizeText(value, telemetry.MaxResourceDetail), telemetry.MaxResourceDetail)
	if value != "" {
		v.details[name] = value
	}
}

// at leaves out a time that is not known.
func (v *verdict) at(name string, value time.Time) {
	if !value.IsZero() {
		v.set(name, value.UTC().Format(time.RFC3339))
	}
}

func (v *verdict) count(name string, value int64) { v.set(name, strconv.FormatInt(value, 10)) }

// names keeps the first names and how many are not shown.
func (v *verdict) names(name string, values []string) {
	shown := values[:min(len(values), maxListedNames)]
	const room = telemetry.MaxResourceDetail - len(" (+99999)")
	for len(shown) > 1 && len(strings.Join(shown, ", ")) > room {
		shown = shown[:len(shown)-1]
	}
	text := telemetry.SanitizeLabel(strings.Join(shown, ", "), room)
	if hidden := len(values) - len(shown); hidden > 0 {
		text += " (+" + strconv.Itoa(hidden) + ")"
	}
	v.set(name, text)
}

type evaluation struct {
	cluster  string
	now      time.Time
	state    *kube.Resources
	statuses []telemetry.ResourceStatus
}

// evaluateResources gives every resource a state, with reasons from a closed list.
func evaluateResources(cluster string, state *kube.Resources, now time.Time) []telemetry.ResourceStatus {
	e := &evaluation{cluster: cluster, now: now, state: state}
	for _, claim := range state.Claims {
		e.report("persistentvolumeclaims", claim.ResourceMeta, func(v *verdict) { e.claim(v, claim) })
	}
	for _, ingress := range state.Ingresses {
		e.report("ingresses", ingress.ResourceMeta, func(v *verdict) { e.ingress(v, ingress) })
	}
	for _, route := range state.Routes {
		e.report("routes", route.ResourceMeta, func(v *verdict) { e.route(v, route) })
	}
	if state.ReportServices {
		for _, key := range sortedKeys(state.Services) {
			service := state.Services[key]
			e.report("services", service.ResourceMeta, func(v *verdict) { e.service(v, service) })
		}
	}
	for _, workload := range state.Workloads {
		e.report(workload.Kind, workload.ResourceMeta, func(v *verdict) { evaluateWorkload(v, workload) })
	}
	for _, autoscaler := range state.Autoscalers {
		e.report("horizontalpodautoscalers", autoscaler.ResourceMeta, func(v *verdict) { evaluateAutoscaler(v, autoscaler) })
	}
	for _, job := range state.CronJobs {
		e.report("cronjobs", job.ResourceMeta, func(v *verdict) { e.cronJob(v, job) })
	}
	for _, quota := range state.Quotas {
		e.report("resourcequotas", quota.ResourceMeta, func(v *verdict) { evaluateQuota(v, quota) })
	}
	for _, job := range state.Jobs {
		e.report("jobs", job.ResourceMeta, func(v *verdict) { evaluateJob(v, job) })
	}
	for _, budget := range state.Budgets {
		e.report("poddisruptionbudgets", budget.ResourceMeta, func(v *verdict) { evaluateBudget(v, budget) })
	}
	for _, key := range sortedKeys(state.LastBuilds) {
		// One for each BuildConfig: the list would grow with every build.
		e.report("builds", kube.ResourceMeta{Namespace: key.Namespace, Name: key.Name}, func(v *verdict) {
			evaluateBuild(v, state.LastBuilds[key])
		})
	}
	for _, stream := range state.ImageStreams {
		e.report("imagestreams", stream.ResourceMeta, func(v *verdict) { evaluateImageStream(v, stream) })
	}
	for _, certificate := range state.Certificates {
		e.report("certificates", certificate.ResourceMeta, func(v *verdict) { e.certificate(v, certificate) })
	}
	for _, route := range state.HTTPRoutes {
		e.report("httproutes", route.ResourceMeta, func(v *verdict) { evaluateHTTPRoute(v, route) })
	}
	return e.statuses
}

func sortedKeys[V any](objects map[kube.ObjectKey]V) []kube.ObjectKey {
	return slices.SortedFunc(maps.Keys(objects), func(a, b kube.ObjectKey) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
}

func (e *evaluation) report(kind string, meta kube.ResourceMeta, evaluate func(*verdict)) {
	v := &verdict{state: stateHealthy, reasons: []string{}, details: map[string]string{}}
	evaluate(v)
	status := telemetry.ResourceStatus{
		Cluster: e.cluster, Namespace: meta.Namespace, Name: meta.Name, Kind: kind, ObservedAt: e.now,
		State: v.state, Reasons: v.reasons, Details: v.details,
	}
	if year := meta.CreationTimestamp.Year(); year > 1970 && year < 9999 {
		created := meta.CreationTimestamp.UTC()
		status.CreatedAt = &created
	}
	e.statuses = append(e.statuses, status)
}

func (e *evaluation) settled(meta kube.ResourceMeta) bool {
	return e.now.Sub(meta.CreationTimestamp) >= settlingTime
}

func (e *evaluation) claim(v *verdict, claim kube.Claim) {
	switch {
	case claim.Status.Phase == "Lost":
		v.add("pvc_lost", stateCritical)
	case claim.Status.Phase == "Pending" && e.settled(claim.ResourceMeta):
		v.add("pvc_pending", stateDegraded)
	}
	if hasCondition(claim.Status.Conditions, "Resizing", "True") ||
		hasCondition(claim.Status.Conditions, "FileSystemResizePending", "True") {
		v.add("resize_pending", stateDegraded)
	}
	v.set("phase", claim.Status.Phase)
	v.set("capacity", claim.Status.Capacity.Storage)
	v.set("requested", claim.Spec.Resources.Requests.Storage)
	v.set("storage_class", claim.Spec.StorageClass)
	v.names("access_modes", claim.Spec.AccessModes)
	if usage, ok := e.state.VolumeUsage[kube.ObjectKey{Namespace: claim.Namespace, Name: claim.Name}]; ok {
		evaluateUsage(v, usage)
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
func (e *evaluation) ingress(v *verdict, ingress kube.Ingress) {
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
	if len(addresses) == 0 && e.settled(ingress.ResourceMeta) {
		v.add("no_address", stateDegraded)
	}
	e.backends(v, ingress.ResourceMeta, ingress.Backends())
	v.set("class", ingress.Spec.Class)
	v.names("hosts", hosts)
	v.names("address", addresses)
	if ingress.Spec.TLS {
		v.set("tls", "true")
	}
}

func (e *evaluation) route(v *verdict, route kube.Route) {
	admitted, refused := false, false
	for _, router := range route.Status.Ingress {
		admitted = admitted || hasCondition(router.Conditions, "Admitted", "True")
		refused = refused || hasCondition(router.Conditions, "Admitted", "False")
	}
	if refused && !admitted {
		v.add("route_not_admitted", stateCritical)
	}
	e.backends(v, route.ResourceMeta, route.Backends())
	v.set("hosts", route.Spec.Host)
	v.set("tls", route.Spec.TLS.Termination)
}

// backends checks each Service on its own: one that works must not hide one that does not.
func (e *evaluation) backends(v *verdict, meta kube.ResourceMeta, names []string) {
	v.names("backends", names)
	for _, name := range names {
		service, found := e.state.Services[kube.ObjectKey{Namespace: meta.Namespace, Name: name}]
		switch {
		case !found && e.state.ServicesIn[meta.Namespace]:
			v.add("backend_missing", stateCritical)
		case !found:
			v.add("not_readable", stateUnknown)
		case !service.NeedsEndpoints() || e.readyEndpoints(service) > 0:
		case !e.state.EndpointsIn[meta.Namespace]:
			v.add("not_readable", stateUnknown)
		case e.settled(meta) && e.settled(service.ResourceMeta):
			v.add("backend_unavailable", stateCritical)
		}
	}
}

func (e *evaluation) readyEndpoints(service kube.Service) int {
	return e.state.ReadyEndpoints[kube.ObjectKey{Namespace: service.Namespace, Name: service.Name}]
}

func (e *evaluation) service(v *verdict, service kube.Service) {
	if service.NeedsEndpoints() {
		ready := e.readyEndpoints(service)
		switch {
		case ready == 0 && !e.state.EndpointsIn[service.Namespace]:
			v.add("not_readable", stateUnknown)
		case ready == 0 && e.settled(service.ResourceMeta):
			v.add("no_ready_endpoints", stateDegraded)
		}
		if e.state.EndpointsIn[service.Namespace] {
			v.count("ready_endpoints", int64(ready))
		}
	}
	var ports []string
	for _, port := range service.Spec.Ports {
		ports = append(ports, strconv.FormatInt(port.Port, 10)+"/"+cmp.Or(port.Protocol, "TCP"))
	}
	v.set("type", cmp.Or(service.Spec.Type, "ClusterIP"))
	v.names("ports", ports)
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

func (e *evaluation) cronJob(v *verdict, job kube.CronJob) {
	scheduled, succeeded := job.Status.LastScheduleTime, job.Status.LastSuccessfulTime
	// A run that has just started may not be in the list of active ones yet.
	if !job.Spec.Suspend && !bool(job.Status.Active) && !scheduled.IsZero() &&
		e.now.Sub(scheduled) > settlingTime && scheduled.Sub(succeeded) > settlingTime {
		v.add("last_run_failed", stateDegraded)
	}
	v.set("schedule", job.Spec.Schedule)
	v.set("suspended", strconv.FormatBool(job.Spec.Suspend))
	v.at("last_schedule", scheduled)
	v.at("last_success", succeeded)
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

func (e *evaluation) certificate(v *verdict, certificate kube.Certificate) {
	expires, renews := certificate.Status.NotAfter, certificate.Status.RenewalTime
	if !expires.IsZero() && !e.now.Before(expires) {
		v.add("certificate_expired", stateCritical)
	}
	if hasCondition(certificate.Status.Conditions, "Ready", "False") && e.settled(certificate.ResourceMeta) {
		v.add("certificate_not_ready", stateCritical)
	}
	if !renews.IsZero() && e.now.Sub(renews) > renewalGrace {
		v.add("renewal_overdue", stateDegraded)
	}
	v.at("expires_at", expires)
	v.at("renews_at", renews)
	v.names("hosts", certificate.Spec.DNSNames)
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
	return slices.ContainsFunc(conditions, func(c kube.StateCondition) bool {
		return c.Type == kind && c.Status == status
	})
}
