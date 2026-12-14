package kube

import (
	"bytes"
	"context"
	"errors"
	"net/url"
	"slices"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// The types below hold only what the state of a resource needs. A Route carries a private key in
// spec.tls.key, and others carry environment, annotations and messages: there is no field for them,
// so they are skipped as they are read.

// ResourceMeta identifies a resource and tells its age.
type ResourceMeta struct {
	Name              string    `json:"name"`
	Namespace         string    `json:"namespace"`
	CreationTimestamp time.Time `json:"creationTimestamp"`
	OwnerReferences   []Owner   `json:"ownerReferences"`
}

// StateCondition is one condition of a resource, without its message.
type StateCondition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Reason string `json:"reason"` // only compared, never sent
}

// present tells whether a field has content, and forgets the content.
type present bool

// UnmarshalJSON implements json.Unmarshaler.
func (p *present) UnmarshalJSON(raw []byte) error {
	compact := bytes.Join(bytes.Fields(raw), nil)
	*p = present(!slices.Contains([]string{"null", "{}", "[]", `""`, "false"}, string(compact)))
	return nil
}

// Claim is a PersistentVolumeClaim.
type Claim struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		StorageClass string   `json:"storageClassName"`
		AccessModes  []string `json:"accessModes"`
		Resources    struct {
			Requests struct {
				Storage string `json:"storage"`
			} `json:"requests"`
		} `json:"resources"`
	} `json:"spec"`
	Status struct {
		Phase    string `json:"phase"`
		Capacity struct {
			Storage string `json:"storage"`
		} `json:"capacity"`
		Conditions []StateCondition `json:"conditions"`
	} `json:"status"`
}

type ingressBackend struct {
	Service struct {
		Name string `json:"name"`
	} `json:"service"`
}

// Ingress is a networking.k8s.io Ingress.
type Ingress struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		Class          string         `json:"ingressClassName"`
		DefaultBackend ingressBackend `json:"defaultBackend"`
		TLS            present        `json:"tls"`
		Rules          []struct {
			Host string `json:"host"`
			HTTP struct {
				Paths []struct {
					Backend ingressBackend `json:"backend"`
				} `json:"paths"`
			} `json:"http"`
		} `json:"rules"`
	} `json:"spec"`
	Status struct {
		LoadBalancer struct {
			Ingress []struct {
				IP       string `json:"ip"`
				Hostname string `json:"hostname"`
			} `json:"ingress"`
		} `json:"loadBalancer"`
	} `json:"status"`
}

// Backends are the Services the ingress names, each once. Backends of another kind are left out.
func (i Ingress) Backends() []string {
	names := []string{i.Spec.DefaultBackend.Service.Name}
	for _, rule := range i.Spec.Rules {
		for _, path := range rule.HTTP.Paths {
			names = append(names, path.Backend.Service.Name)
		}
	}
	return distinct(names)
}

type routeBackend struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// Route is an OpenShift Route.
type Route struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		Host              string         `json:"host"`
		To                routeBackend   `json:"to"`
		AlternateBackends []routeBackend `json:"alternateBackends"`
		TLS               struct {
			Termination string `json:"termination"`
		} `json:"tls"`
	} `json:"spec"`
	Status struct {
		Ingress []struct { // one for each router
			Conditions []StateCondition `json:"conditions"`
		} `json:"ingress"`
	} `json:"status"`
}

// Backends are the Services the route names, each once.
func (r Route) Backends() []string {
	var names []string
	for _, backend := range append([]routeBackend{r.Spec.To}, r.Spec.AlternateBackends...) {
		if backend.Kind == "" || backend.Kind == "Service" {
			names = append(names, backend.Name)
		}
	}
	return distinct(names)
}

// Service is a core/v1 Service.
type Service struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		Type     string  `json:"type"`
		Selector present `json:"selector"`
		Ports    []struct {
			Port     int64  `json:"port"`
			Protocol string `json:"protocol"`
		} `json:"ports"`
	} `json:"spec"`
}

// NeedsEndpoints is false for a Service that Kubernetes does not connect to pods by itself.
func (s Service) NeedsEndpoints() bool {
	return bool(s.Spec.Selector) && s.Spec.Type != "ExternalName"
}

// Workload is a Deployment, StatefulSet, DaemonSet or OpenShift DeploymentConfig.
type Workload struct {
	ResourceMeta `json:"metadata"`
	Kind         string `json:"-"` // the name of the resource, such as deployments
	Spec         struct {
		Replicas *int64 `json:"replicas"`
	} `json:"spec"`
	Status struct {
		AvailableReplicas      int64            `json:"availableReplicas"`
		NumberAvailable        int64            `json:"numberAvailable"`
		DesiredNumberScheduled int64            `json:"desiredNumberScheduled"`
		Conditions             []StateCondition `json:"conditions"`
	} `json:"status"`
}

// Replicas returns how many pods are wanted and available.
func (w Workload) Replicas() (desired, available int64) {
	if w.Kind == "daemonsets" {
		return w.Status.DesiredNumberScheduled, w.Status.NumberAvailable
	}
	if w.Spec.Replicas == nil {
		return 1, w.Status.AvailableReplicas
	}
	return *w.Spec.Replicas, w.Status.AvailableReplicas
}

// Autoscaler is a HorizontalPodAutoscaler.
type Autoscaler struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		MinReplicas *int64 `json:"minReplicas"`
		MaxReplicas int64  `json:"maxReplicas"`
	} `json:"spec"`
	Status struct {
		CurrentReplicas int64            `json:"currentReplicas"`
		Conditions      []StateCondition `json:"conditions"`
	} `json:"status"`
}

// CronJob is a batch/v1 CronJob.
type CronJob struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		Schedule string `json:"schedule"`
		Suspend  bool   `json:"suspend"`
	} `json:"spec"`
	Status struct {
		Active             present   `json:"active"`
		LastScheduleTime   time.Time `json:"lastScheduleTime"`
		LastSuccessfulTime time.Time `json:"lastSuccessfulTime"`
	} `json:"status"`
}

// Quota is a ResourceQuota.
type Quota struct {
	ResourceMeta `json:"metadata"`
	Status       struct {
		Hard map[string]string `json:"hard"`
		Used map[string]string `json:"used"`
	} `json:"status"`
}

// Job is a batch/v1 Job that no CronJob created.
type Job struct {
	ResourceMeta `json:"metadata"`
	Status       struct {
		CompletionTime time.Time        `json:"completionTime"` // only of a successful one
		Conditions     []StateCondition `json:"conditions"`
	} `json:"status"`
}

// DisruptionBudget is a PodDisruptionBudget.
type DisruptionBudget struct {
	ResourceMeta `json:"metadata"`
	Status       struct {
		CurrentHealthy     int64 `json:"currentHealthy"`
		DesiredHealthy     int64 `json:"desiredHealthy"`
		DisruptionsAllowed int64 `json:"disruptionsAllowed"`
	} `json:"status"`
}

// Build is one run of an OpenShift BuildConfig.
type Build struct {
	ResourceMeta `json:"metadata"`
	Status       struct {
		Phase      string    `json:"phase"`
		FinishedAt time.Time `json:"completionTimestamp"`
	} `json:"status"`
}

// config is the BuildConfig that made the build, or empty.
func (b Build) config() string {
	for _, owner := range b.OwnerReferences {
		if owner.Kind == "BuildConfig" && telemetry.ValidName(owner.Name) {
			return owner.Name
		}
	}
	return ""
}

// after puts the builds of one BuildConfig in order. The name decides between equal times.
func (b Build) after(other Build) bool {
	if order := b.Status.FinishedAt.Compare(other.Status.FinishedAt); order != 0 {
		return order > 0
	}
	return b.Name > other.Name
}

// ImageStream is an OpenShift ImageStream.
type ImageStream struct {
	ResourceMeta `json:"metadata"`
	Status       struct {
		Tags []struct {
			Tag        string           `json:"tag"`
			Conditions []StateCondition `json:"conditions"`
		} `json:"tags"`
	} `json:"status"`
}

// Certificate is a cert-manager Certificate. The Secret it names is not read.
type Certificate struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		DNSNames []string `json:"dnsNames"`
	} `json:"spec"`
	Status struct {
		NotAfter    time.Time        `json:"notAfter"`
		RenewalTime time.Time        `json:"renewalTime"`
		Conditions  []StateCondition `json:"conditions"`
	} `json:"status"`
}

// HTTPRoute is a Gateway API HTTPRoute.
type HTTPRoute struct {
	ResourceMeta `json:"metadata"`
	Spec         struct {
		Hostnames []string `json:"hostnames"`
	} `json:"spec"`
	Status struct {
		Parents []struct { // one for each gateway
			Conditions []StateCondition `json:"conditions"`
		} `json:"parents"`
	} `json:"status"`
}
type endpointSlice struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
		Labels    struct {
			Service string `json:"kubernetes.io/service-name"`
		} `json:"labels"`
	} `json:"metadata"`
	Endpoints []struct {
		Conditions struct {
			Ready *bool `json:"ready"` // absent means ready
		} `json:"conditions"`
	} `json:"endpoints"`
}

// ObjectKey identifies an object of one kind in the cluster.
type ObjectKey struct{ Namespace, Name string }

// ReadFailure is a kind that could not be read in one namespace.
type ReadFailure struct{ Kind, Namespace, Reason string }

// Resources is the state of the chosen kinds at one moment.
type Resources struct {
	Claims       []Claim
	Ingresses    []Ingress
	Routes       []Route
	Services     map[ObjectKey]Service
	Workloads    []Workload
	Autoscalers  []Autoscaler
	CronJobs     []CronJob
	Quotas       []Quota
	Jobs         []Job
	Budgets      []DisruptionBudget
	ImageStreams []ImageStream
	Certificates []Certificate
	HTTPRoutes   []HTTPRoute
	// LastBuilds holds the newest finished build of each BuildConfig, under the name of the config.
	LastBuilds map[ObjectKey]Build
	// VolumeUsage is empty without a source for it.
	VolumeUsage map[ObjectKey]VolumeUsage
	// ReportServices is false when the Services were read only for the ingresses and routes.
	ReportServices bool
	// ReadyEndpoints counts the ready addresses of each Service.
	ReadyEndpoints map[ObjectKey]int
	// ServicesIn and EndpointsIn hold the namespaces read completely. Elsewhere a Service that is
	// not here may exist, and one without endpoints may have them.
	ServicesIn, EndpointsIn map[string]bool
	Failures                []ReadFailure
	// Skipped counts the objects left out: malformed, or past the item cap.
	Skipped int
}

// ReadResources lists the given kinds, named as in the Kubernetes API, in every namespace. What
// cannot be read is left out and named in Failures. It fails only when ctx is done. Like Read, it
// is not safe for concurrent use: give it a Client of its own.
func (c *Client) ReadResources(ctx context.Context, kinds []string) (*Resources, error) {
	r := &resourceReader{ctx: ctx, client: c, state: &Resources{
		Services: map[ObjectKey]Service{}, ReadyEndpoints: map[ObjectKey]int{}, VolumeUsage: map[ObjectKey]VolumeUsage{},
		LastBuilds: map[ObjectKey]Build{},
		ServicesIn: map[string]bool{}, EndpointsIn: map[string]bool{},
		ReportServices: slices.Contains(kinds, "services"),
	}}
	c.skipped = 0
	for _, kind := range kinds {
		r.read(kind)
	}
	if c.volumeUsage != nil {
		c.volumeUsage.read(ctx, r.state)
	}
	if r.state.ReportServices || slices.Contains(kinds, "ingresses") || slices.Contains(kinds, "routes") {
		r.readServices()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.state.Skipped = c.skipped
	return r.state, nil
}

type resourceReader struct {
	ctx    context.Context
	client *Client
	state  *Resources
	items  int // of every kind together
}

func (r *resourceReader) read(kind string) {
	state := r.state
	switch kind {
	case "persistentvolumeclaims":
		each(r, "/api/v1", kind, func(o *Claim) { state.Claims = append(state.Claims, *o) })
	case "ingresses":
		each(r, "/apis/networking.k8s.io/v1", kind, func(o *Ingress) { state.Ingresses = append(state.Ingresses, *o) })
	case "routes":
		each(r, "/apis/route.openshift.io/v1", kind, func(o *Route) { state.Routes = append(state.Routes, *o) })
	case "deployments", "statefulsets", "daemonsets":
		each(r, "/apis/apps/v1", kind, func(o *Workload) {
			o.Kind = kind
			state.Workloads = append(state.Workloads, *o)
		})
	case "horizontalpodautoscalers":
		each(r, "/apis/autoscaling/v2", kind, func(o *Autoscaler) { state.Autoscalers = append(state.Autoscalers, *o) })
	case "cronjobs":
		each(r, "/apis/batch/v1", kind, func(o *CronJob) { state.CronJobs = append(state.CronJobs, *o) })
	case "resourcequotas":
		each(r, "/api/v1", kind, func(o *Quota) { state.Quotas = append(state.Quotas, *o) })
	case "deploymentconfigs":
		each(r, "/apis/apps.openshift.io/v1", kind, func(o *Workload) {
			o.Kind = kind
			state.Workloads = append(state.Workloads, *o)
		})
	case "jobs":
		each(r, "/apis/batch/v1", kind, func(o *Job) {
			// The state of the CronJob already tells about its jobs.
			if !slices.ContainsFunc(o.OwnerReferences, func(owner Owner) bool { return owner.Kind == "CronJob" }) {
				state.Jobs = append(state.Jobs, *o)
			}
		})
	case "poddisruptionbudgets":
		each(r, "/apis/policy/v1", kind, func(o *DisruptionBudget) { state.Budgets = append(state.Budgets, *o) })
	case "builds":
		each(r, "/apis/build.openshift.io/v1", kind, func(o *Build) {
			key := ObjectKey{o.Namespace, o.config()}
			last, known := state.LastBuilds[key]
			if key.Name != "" && !o.Status.FinishedAt.IsZero() && (!known || o.after(last)) {
				state.LastBuilds[key] = *o
			}
		})
	case "imagestreams":
		each(r, "/apis/image.openshift.io/v1", kind, func(o *ImageStream) { state.ImageStreams = append(state.ImageStreams, *o) })
	case "certificates":
		each(r, "/apis/cert-manager.io/v1", kind, func(o *Certificate) { state.Certificates = append(state.Certificates, *o) })
	case "httproutes":
		each(r, "/apis/gateway.networking.k8s.io/v1", kind, func(o *HTTPRoute) { state.HTTPRoutes = append(state.HTTPRoutes, *o) })
	}
}

func (r *resourceReader) readServices() {
	state := r.state
	state.ServicesIn = each(r, "/api/v1", "services", func(o *Service) {
		state.Services[ObjectKey{o.Namespace, o.Name}] = *o
	})
	state.EndpointsIn = each(r, "/apis/discovery.k8s.io/v1", "endpointslices", func(o *endpointSlice) {
		for _, endpoint := range o.Endpoints {
			if endpoint.Conditions.Ready == nil || *endpoint.Conditions.Ready {
				state.ReadyEndpoints[ObjectKey{o.Metadata.Namespace, o.Metadata.Labels.Service}]++
			}
		}
	})
}

type identified interface {
	identity() (namespace, name string)
}

func (m *ResourceMeta) identity() (namespace, name string) { return m.Namespace, m.Name }
func (e *endpointSlice) identity() (namespace, name string) {
	return e.Metadata.Namespace, e.Metadata.Name
}

// each calls keep for every valid object of one kind, up to the item cap, and returns the
// namespaces where nothing was missed. A namespace that fails does not stop the others.
func each[T any, P interface {
	*T
	identified
}](r *resourceReader, base, kind string, keep func(P)) map[string]bool {
	complete := map[string]bool{}
	for _, namespace := range r.client.namespaces {
		if r.ctx.Err() != nil {
			return complete
		}
		skipped := r.client.skipped
		path := base + "/namespaces/" + url.PathEscape(namespace) + "/" + kind
		err := listNamespace(r.ctx, r.client, kind, path, func(object *T) {
			in, name := P(object).identity()
			if !telemetry.ValidName(name) || in != namespace || r.items >= r.client.maxItems {
				r.client.skipped++
				return
			}
			r.items++
			keep(object)
		})
		if failure, ok := errors.AsType[*Error](err); ok {
			if failure.Reason != "http_404" { // 404: the cluster does not have this API
				r.state.Failures = append(r.state.Failures, ReadFailure{kind, namespace, failure.Reason})
			}
			continue
		}
		complete[namespace] = err == nil && skipped == r.client.skipped
	}
	return complete
}

func distinct(names []string) []string {
	var result []string
	for _, name := range names {
		if name != "" && !slices.Contains(result, name) {
			result = append(result, name)
		}
	}
	return result
}
