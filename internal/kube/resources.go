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
func (presentValue *present) UnmarshalJSON(raw []byte) error {
	compact := bytes.Join(bytes.Fields(raw), nil)
	*presentValue = present(!slices.Contains([]string{"null", "{}", "[]", `""`, "false"}, string(compact)))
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
func (ingress Ingress) Backends() []string {
	names := []string{ingress.Spec.DefaultBackend.Service.Name}
	for _, rule := range ingress.Spec.Rules {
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
func (route Route) Backends() []string {
	var names []string
	for _, backend := range append([]routeBackend{route.Spec.To}, route.Spec.AlternateBackends...) {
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
func (service Service) NeedsEndpoints() bool {
	return bool(service.Spec.Selector) && service.Spec.Type != "ExternalName"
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
func (workload Workload) Replicas() (desired, available int64) {
	if workload.Kind == "daemonsets" {
		return workload.Status.DesiredNumberScheduled, workload.Status.NumberAvailable
	}
	if workload.Spec.Replicas == nil {
		return 1, workload.Status.AvailableReplicas
	}
	return *workload.Spec.Replicas, workload.Status.AvailableReplicas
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
func (build Build) config() string {
	for _, owner := range build.OwnerReferences {
		if owner.Kind == "BuildConfig" && telemetry.ValidName(owner.Name) {
			return owner.Name
		}
	}
	return ""
}

// after puts the builds of one BuildConfig in order. The name decides between equal times.
func (build Build) after(other Build) bool {
	if order := build.Status.FinishedAt.Compare(other.Status.FinishedAt); order != 0 {
		return order > 0
	}
	return build.Name > other.Name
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
// cannot be read is left out and named in Failures. It fails only when cycleContext is done. Like Read, it
// is not safe for concurrent use: give it a Client of its own.
func (client *Client) ReadResources(cycleContext context.Context, kinds []string) (*Resources, error) {
	resourceReader := &resourceReader{cycleContext: cycleContext, client: client, state: &Resources{
		Services: map[ObjectKey]Service{}, ReadyEndpoints: map[ObjectKey]int{}, VolumeUsage: map[ObjectKey]VolumeUsage{},
		LastBuilds: map[ObjectKey]Build{},
		ServicesIn: map[string]bool{}, EndpointsIn: map[string]bool{},
		ReportServices: slices.Contains(kinds, "services"),
	}}
	client.skipped = 0
	for _, kind := range kinds {
		resourceReader.read(kind)
	}
	if client.volumeUsage != nil {
		client.volumeUsage.read(cycleContext, resourceReader.state)
	}
	if resourceReader.state.ReportServices || slices.Contains(kinds, "ingresses") || slices.Contains(kinds, "routes") {
		resourceReader.readServices()
	}
	if err := cycleContext.Err(); err != nil {
		return nil, err
	}
	resourceReader.state.Skipped = client.skipped
	return resourceReader.state, nil
}

type resourceReader struct {
	cycleContext context.Context
	client       *Client
	state        *Resources
	items        int // of every kind together
}

func (resourceReader *resourceReader) read(kind string) {
	state := resourceReader.state
	switch kind {
	case "persistentvolumeclaims":
		each(resourceReader, "/api/v1", kind, func(claim *Claim) { state.Claims = append(state.Claims, *claim) })
	case "ingresses":
		each(resourceReader, "/apis/networking.k8s.io/v1", kind, func(ingress *Ingress) { state.Ingresses = append(state.Ingresses, *ingress) })
	case "routes":
		each(resourceReader, "/apis/route.openshift.io/v1", kind, func(route *Route) { state.Routes = append(state.Routes, *route) })
	case "deployments", "statefulsets", "daemonsets":
		each(resourceReader, "/apis/apps/v1", kind, func(workload *Workload) {
			workload.Kind = kind
			state.Workloads = append(state.Workloads, *workload)
		})
	case "horizontalpodautoscalers":
		each(resourceReader, "/apis/autoscaling/v2", kind, func(autoscaler *Autoscaler) { state.Autoscalers = append(state.Autoscalers, *autoscaler) })
	case "cronjobs":
		each(resourceReader, "/apis/batch/v1", kind, func(job *CronJob) { state.CronJobs = append(state.CronJobs, *job) })
	case "resourcequotas":
		each(resourceReader, "/api/v1", kind, func(quota *Quota) { state.Quotas = append(state.Quotas, *quota) })
	case "deploymentconfigs":
		each(resourceReader, "/apis/apps.openshift.io/v1", kind, func(workload *Workload) {
			workload.Kind = kind
			state.Workloads = append(state.Workloads, *workload)
		})
	case "jobs":
		each(resourceReader, "/apis/batch/v1", kind, func(job *Job) {
			// The state of the CronJob already tells about its jobs.
			if !slices.ContainsFunc(job.OwnerReferences, func(owner Owner) bool { return owner.Kind == "CronJob" }) {
				state.Jobs = append(state.Jobs, *job)
			}
		})
	case "poddisruptionbudgets":
		each(resourceReader, "/apis/policy/v1", kind, func(budget *DisruptionBudget) { state.Budgets = append(state.Budgets, *budget) })
	case "builds":
		each(resourceReader, "/apis/build.openshift.io/v1", kind, func(build *Build) {
			key := ObjectKey{build.Namespace, build.config()}
			last, known := state.LastBuilds[key]
			if key.Name != "" && !build.Status.FinishedAt.IsZero() && (!known || build.after(last)) {
				state.LastBuilds[key] = *build
			}
		})
	case "imagestreams":
		each(resourceReader, "/apis/image.openshift.io/v1", kind, func(stream *ImageStream) { state.ImageStreams = append(state.ImageStreams, *stream) })
	case "certificates":
		each(resourceReader, "/apis/cert-manager.io/v1", kind, func(certificate *Certificate) { state.Certificates = append(state.Certificates, *certificate) })
	case "httproutes":
		each(resourceReader, "/apis/gateway.networking.k8s.io/v1", kind, func(route *HTTPRoute) { state.HTTPRoutes = append(state.HTTPRoutes, *route) })
	}
}

func (resourceReader *resourceReader) readServices() {
	state := resourceReader.state
	state.ServicesIn = each(resourceReader, "/api/v1", "services", func(service *Service) {
		state.Services[ObjectKey{service.Namespace, service.Name}] = *service
	})
	state.EndpointsIn = each(resourceReader, "/apis/discovery.k8s.io/v1", "endpointslices", func(endpointSlice *endpointSlice) {
		for _, endpoint := range endpointSlice.Endpoints {
			if endpoint.Conditions.Ready == nil || *endpoint.Conditions.Ready {
				state.ReadyEndpoints[ObjectKey{endpointSlice.Metadata.Namespace, endpointSlice.Metadata.Labels.Service}]++
			}
		}
	})
}

type identified interface {
	identity() (namespace, name string)
}

func (resourceMeta *ResourceMeta) identity() (namespace, name string) {
	return resourceMeta.Namespace, resourceMeta.Name
}
func (endpointSlice *endpointSlice) identity() (namespace, name string) {
	return endpointSlice.Metadata.Namespace, endpointSlice.Metadata.Name
}

// each calls keep for every valid object of one kind, up to the item cap, and returns the
// namespaces where nothing was missed. A namespace that fails does not stop the others.
func each[T any, P interface {
	*T
	identified
}](resourceReader *resourceReader, base, kind string, keep func(P)) map[string]bool {
	complete := map[string]bool{}
	for _, namespace := range resourceReader.client.namespaces {
		if resourceReader.cycleContext.Err() != nil {
			return complete
		}
		var staged []*T
		skipped := resourceReader.client.skipped
		path := base + "/namespaces/" + url.PathEscape(namespace) + "/" + kind
		_, err := listNamespace(resourceReader.cycleContext, resourceReader.client, kind, path, nil, func(object *T) {
			in, name := P(object).identity()
			if !telemetry.ValidName(name) || in != namespace || resourceReader.items+len(staged) >= resourceReader.client.maxItems {
				resourceReader.client.skipped++
				return
			}
			staged = append(staged, object)
		}, &resourceReader.client.skipped)
		if failure, ok := errors.AsType[*Error](err); ok {
			if failure.Reason != "http_404" { // 404: the cluster does not have this API
				resourceReader.state.Failures = append(resourceReader.state.Failures, ReadFailure{kind, namespace, failure.Reason})
			}
			continue
		}
		if err == nil {
			for _, object := range staged {
				keep(object)
			}
			resourceReader.items += len(staged)
			complete[namespace] = skipped == resourceReader.client.skipped
		}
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
