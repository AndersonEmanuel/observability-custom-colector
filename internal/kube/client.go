// Package kube reads the few Kubernetes resources the collector needs, over plain HTTP. It has no
// method that writes, and none for Secrets or ConfigMaps. Pod logs are read only for the namespaces
// given to AllowLogs.
package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	pageSize       = 250
	maxPages       = 1_000
	maxPageBytes   = 64 << 20 // streamed, one object at a time; never held whole
	maxCABytes     = 1 << 20
	requestTimeout = 30 * time.Second
)

// Error is a failed read. Resource and Reason are fixed words or an HTTP status, so it can be
// logged: it never carries a URL, an object name or response text.
type Error struct {
	Resource string
	Reason   string
}

func (failure *Error) Error() string { return "kubernetes " + failure.Resource + ": " + failure.Reason }

// forbidden is the answer to a ServiceAccount without permission in the namespace.
const forbidden = "http_403"

// Client lists resources in the allowed namespaces only. Read is not safe for concurrent use; Logs
// is, also together with Read.
type Client struct {
	baseURL        string
	tokenPath      string
	namespaces     []string
	logNamespaces  []string
	metricsEnabled bool
	maxItems       int
	http           *http.Client
	skipped        int
	volumeUsage    *usageReader // nil when not asked for
}

// Snapshot is the state of the readable namespaces at one moment.
type Snapshot struct {
	Pods   []Pod
	Owners Controllers
	Events []Event
	Usage  map[ContainerKey]Usage
	// MetricsIn holds the namespaces metrics-server answered for. Elsewhere usage is unknown,
	// which is not the same as zero.
	MetricsIn map[string]bool
	Workloads []Workload
	// Forbidden are the configured namespaces left out because the ServiceAccount may not list
	// their pods or the owners of those pods.
	Forbidden []string
	// Skipped counts the objects left out: malformed, or past the item cap.
	Skipped int
}

type workloadMetricObject struct {
	Metadata Metadata `json:"metadata"`
	Spec     struct {
		Replicas *int64 `json:"replicas"`
	} `json:"spec"`
	Status struct {
		AvailableReplicas int64 `json:"availableReplicas"`
	} `json:"status"`
}

// NewClient checks that the service-account files are usable.
func NewClient(baseURL, tokenPath, caPath string, namespaces []string, maxItems int) (*Client, error) {
	if _, err := config.ReadSecret(tokenPath); err != nil {
		return nil, fmt.Errorf("COLLECTOR_KUBERNETES_TOKEN_FILE: %w", err)
	}
	pool, err := LoadCA(caPath)
	if err != nil {
		return nil, fmt.Errorf("COLLECTOR_KUBERNETES_CA_FILE: %w", err)
	}
	transport := &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 10 * time.Second,
		ForceAttemptHTTP2:   true,
	}
	return &Client{
		baseURL:        baseURL,
		tokenPath:      tokenPath,
		namespaces:     namespaces,
		maxItems:       maxItems,
		metricsEnabled: true,
		http: &http.Client{
			Transport: transport,
			Timeout:   requestTimeout,
			// A redirect could carry the service-account token elsewhere.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// AllowMetrics controls whether Read asks metrics-server for container usage.
func (client *Client) AllowMetrics(enabled bool) { client.metricsEnabled = enabled }

// LoadCA reads a PEM bundle of certificate authorities.
func LoadCA(path string) (*x509.CertPool, error) {
	file, err := os.Open(path) // #nosec G304 -- the path is operator configuration
	if err != nil {
		return nil, errors.New("CA file cannot be opened")
	}
	defer func() { _ = file.Close() }()
	raw, err := io.ReadAll(io.LimitReader(file, maxCABytes))
	if err != nil {
		return nil, errors.New("CA file cannot be read")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, errors.New("CA file holds no PEM certificate")
	}
	return pool, nil
}

// Read lists the pods, owners, events and usage of every namespace the ServiceAccount can read. It
// fails when the credential is refused, when no namespace is readable, or when the API is down.
func (client *Client) Read(cycleContext context.Context) (Snapshot, error) {
	client.skipped = 0
	pods, denied, err := list(cycleContext, client, "/api/v1", "pods", client.namespaces,
		func(pod *Pod) *Metadata { return &pod.Metadata })
	if err != nil {
		return Snapshot{}, err
	}
	owners, moreDenied, err := client.controllers(cycleContext, without(client.namespaces, denied))
	if err != nil {
		return Snapshot{}, err
	}
	denied = append(denied, moreDenied...)
	if len(moreDenied) > 0 { // without its owners a pod would be reported as a service of its own
		pods = slices.DeleteFunc(pods, func(pod Pod) bool {
			return slices.Contains(moreDenied, pod.Metadata.Namespace)
		})
	}
	readable := without(client.namespaces, denied)
	if len(readable) == 0 {
		return Snapshot{}, &Error{"pods", forbidden}
	}
	var usage map[ContainerKey]Usage
	var metricsIn map[string]bool
	if client.metricsEnabled {
		usage, metricsIn, err = client.metrics(cycleContext, readable)
		if err != nil {
			return Snapshot{}, err
		}
	}
	workloads := make([]Workload, 0)
	for _, kind := range []string{"deployments", "statefulsets"} {
		items, _, readError := list(cycleContext, client, "/apis/apps/v1", kind, readable,
			func(workload *workloadMetricObject) *Metadata { return &workload.Metadata })
		if readError != nil {
			return Snapshot{}, readError
		}
		for _, item := range items {
			desired := int64(1)
			if item.Spec.Replicas != nil {
				desired = *item.Spec.Replicas
			}
			workloads = append(workloads, Workload{ResourceMeta: ResourceMeta{Name: item.Metadata.Name, Namespace: item.Metadata.Namespace}, Kind: kind,
				Spec: struct {
					Replicas *int64 `json:"replicas"`
				}{Replicas: &desired}, Status: struct {
					AvailableReplicas      int64            `json:"availableReplicas"`
					NumberAvailable        int64            `json:"numberAvailable"`
					DesiredNumberScheduled int64            `json:"desiredNumberScheduled"`
					Conditions             []StateCondition `json:"conditions"`
				}{AvailableReplicas: item.Status.AvailableReplicas}})
		}
	}
	events, _, err := list(cycleContext, client, "/api/v1", "events", readable,
		func(event *Event) *Metadata { return &event.Metadata })
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Pods: pods, Owners: owners, Events: events, Usage: usage, MetricsIn: metricsIn, Workloads: workloads,
		Forbidden: denied, Skipped: client.skipped,
	}, nil
}

// controllers indexes the ReplicaSets and Jobs by uid.
func (client *Client) controllers(cycleContext context.Context, namespaces []string) (Controllers, []string, error) {
	result := Controllers{}
	var denied []string
	for _, source := range []struct{ base, resource string }{
		{"/apis/apps/v1", "replicasets"}, {"/apis/batch/v1", "jobs"},
	} {
		items, refused, err := list(cycleContext, client, source.base, source.resource, without(namespaces, denied),
			func(o *controller) *Metadata { return &o.Metadata })
		if err != nil {
			return nil, nil, err
		}
		denied = append(denied, refused...)
		for _, item := range items {
			result[item.Metadata.UID] = item.Metadata
		}
	}
	return result, denied, nil
}

// metrics reads metrics-server, and returns the namespaces it answered for: none when the cluster
// has no metrics-server, or it is down.
func (client *Client) metrics(
	cycleContext context.Context, namespaces []string,
) (map[ContainerKey]Usage, map[string]bool, error) {
	pods, denied, err := list(cycleContext, client, "/apis/metrics.k8s.io/v1beta1", "pods", namespaces,
		func(p *podMetrics) *Metadata { return &p.Metadata })
	if failure, ok := errors.AsType[*Error](err); ok {
		switch failure.Reason {
		case "http_404", "http_405", "http_500", "http_503":
			return nil, nil, nil
		}
	}
	if err != nil {
		return nil, nil, err
	}
	answered := make(map[string]bool, len(namespaces))
	for _, namespace := range without(namespaces, denied) {
		answered[namespace] = true
	}
	usage := make(map[ContainerKey]Usage, len(pods))
	for _, pod := range pods {
		for _, container := range pod.Containers {
			memory, memoryErr := ParseQuantity(container.Usage.Memory)
			cpu, cpuErr := ParseQuantity(container.Usage.CPU)
			if memoryErr != nil || cpuErr != nil { // one malformed quantity skips this container only
				client.skipped++
				continue
			}
			key := ContainerKey{pod.Metadata.Namespace, pod.Metadata.Name, container.Name}
			usage[key] = Usage{MemoryBytes: memory, CPUMillicores: cpu * 1000}
		}
	}
	return usage, answered, nil
}

func without(namespaces, removed []string) []string {
	return slices.DeleteFunc(slices.Clone(namespaces), func(name string) bool {
		return slices.Contains(removed, name)
	})
}

// list reads every page of one resource, namespace by namespace, up to maxItems objects. The
// namespaces that answer 403 are returned in denied.
func list[T any](
	cycleContext context.Context, client *Client, base, resource string, namespaces []string, meta func(*T) *Metadata,
) (items []T, denied []string, err error) {
	for _, namespace := range namespaces {
		keep := func(item *T) {
			metadata := meta(item)
			if !telemetry.ValidName(metadata.Name) || metadata.Namespace != namespace || len(items) >= client.maxItems {
				client.skipped++
				return
			}
			items = append(items, *item)
		}
		path := base + "/namespaces/" + url.PathEscape(namespace) + "/" + resource
		err := listNamespace(cycleContext, client, resource, path, keep)
		if failure, ok := errors.AsType[*Error](err); ok && failure.Reason == forbidden {
			denied = append(denied, namespace)
			continue
		}
		if err != nil {
			return nil, nil, err
		}
	}
	return items, denied, nil
}

func listNamespace[T any](cycleContext context.Context, client *Client, resource, path string, keep func(*T)) error {
	token := ""
	for page := 0; page == 0 || token != ""; page++ {
		if page == maxPages {
			return &Error{resource, "too_many_pages"}
		}
		query := url.Values{"limit": {strconv.Itoa(pageSize)}}
		if token != "" {
			query.Set("continue", token)
		}
		body, err := client.get(cycleContext, resource, path+"?"+query.Encode(), "application/json")
		if err != nil {
			return err
		}
		token, err = decodeList(io.LimitReader(body, maxPageBytes), keep, &client.skipped)
		_ = body.Close()
		if err != nil {
			return &Error{resource, failureReason(err)}
		}
	}
	return nil
}
func (client *Client) get(requestContext context.Context, resource, path, accept string) (io.ReadCloser, error) {
	// Read on every request: the kubelet rotates the service-account token while the pod runs.
	token, err := config.ReadSecret(client.tokenPath)
	if err != nil {
		return nil, &Error{resource, "token_unreadable"}
	}
	request, err := http.NewRequestWithContext(requestContext, http.MethodGet, client.baseURL+path, nil)
	if err != nil {
		return nil, &Error{resource, "invalid_request"}
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", accept)
	response, err := client.http.Do(request)
	if err != nil {
		return nil, &Error{resource, failureReason(err)}
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		return nil, &Error{resource, "http_" + strconv.Itoa(response.StatusCode)}
	}
	return response.Body, nil
}

func failureReason(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return "certificate_refused"
	}
	if network, ok := errors.AsType[net.Error](err); ok {
		if network.Timeout() {
			return "timeout"
		}
		return "unreachable"
	}
	return "invalid_response"
}
