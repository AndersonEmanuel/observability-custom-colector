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
	"maps"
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
	// headerTimeout bounds the wait for the answer to a streaming request, such as a watch. The
	// stream itself is bounded by its own context.
	headerTimeout = 30 * time.Second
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

// unauthorized is the answer to a token the API server does not accept.
const unauthorized = "http_401"

// Client lists resources in the allowed namespaces only. Read and ReadResources are not safe for
// concurrent use; Logs, ReadUsage and the requests of a Discovery are, also together with them.
type Client struct {
	baseURL        string
	tokenPath      string
	namespaces     []string
	logNamespaces  []string
	metricsEnabled bool
	maxItems       int
	http           *http.Client
	// stream has no overall timeout: watches and followed logs last minutes. Each request has a
	// context with a deadline instead.
	stream      *http.Client
	skipped     int
	volumeUsage *usageReader // nil when not asked for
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
	// States are the other objects discovery keeps for the state metrics, such as Jobs and HPAs.
	States []StateObject
	// SkipPodState keeps pods for identity and usage when pod state families are excluded.
	SkipPodState bool
	// Forbidden are the configured namespaces left out because the ServiceAccount may not list
	// their pods or the owners of those pods.
	Forbidden []string
	// FreshUntil holds, for each namespace whose pods are known, until when they stay
	// authoritative. Past that moment the pods of the namespace must not identify an address.
	// Empty when the snapshot was read in one go by Read.
	FreshUntil map[string]time.Time
	// Complete is false when a namespace or resource was left out, capped or failed.
	Complete bool
	// Skipped counts the objects left out: malformed, or past the item cap.
	Skipped int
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
		Proxy:                 http.ProxyFromEnvironment,
		TLSClientConfig:       &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: headerTimeout,
		ForceAttemptHTTP2:     true,
	}
	// A redirect could carry the service-account token elsewhere.
	refuseRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{
		baseURL:        baseURL,
		tokenPath:      tokenPath,
		namespaces:     namespaces,
		maxItems:       maxItems,
		metricsEnabled: true,
		http:           &http.Client{Transport: transport, Timeout: requestTimeout, CheckRedirect: refuseRedirect},
		stream:         &http.Client{Transport: transport, CheckRedirect: refuseRedirect},
	}, nil
}

// AllowMetrics controls whether Read asks metrics-server for container usage.
func (client *Client) AllowMetrics(enabled bool) { client.metricsEnabled = enabled }

// Namespaces are the configured namespaces, in the order of the settings.
func (client *Client) Namespaces() []string { return slices.Clone(client.namespaces) }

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

// Read lists the pods, owners, events and usage of every namespace the ServiceAccount can read, in
// one go. It fails when the credential is refused, when no namespace is readable, or when the API
// is down. A Discovery keeps the same state up to date with watches instead.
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
	var states []StateObject
	if client.metricsEnabled {
		usage, metricsIn, err = client.metrics(cycleContext, readable)
		if err != nil {
			return Snapshot{}, err
		}
		for _, kind := range []string{"deployments", "statefulsets"} {
			items, _, readError := list(cycleContext, client, "/apis/apps/v1", kind, readable,
				func(object *StateObject) *Metadata { return &object.Metadata })
			if readError != nil {
				return Snapshot{}, readError
			}
			for _, item := range items {
				item.Kind = kind
				states = append(states, item)
			}
		}
	}
	events, _, err := list(cycleContext, client, "/api/v1", "events", readable,
		func(event *Event) *Metadata { return &event.Metadata })
	if err != nil {
		return Snapshot{}, err
	}
	return Snapshot{
		Pods: pods, Owners: owners, Events: events, Usage: usage, MetricsIn: metricsIn, States: states,
		Forbidden: denied, Skipped: client.skipped, Complete: len(denied) == 0,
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

// metrics reads metrics-server for Read.
func (client *Client) metrics(
	cycleContext context.Context, namespaces []string,
) (map[ContainerKey]Usage, map[string]bool, error) {
	result, err := client.ReadUsage(cycleContext, namespaces)
	client.skipped += result.Skipped
	return result.Usage, result.Answered, err
}

// UsageResult is what metrics-server answered.
type UsageResult struct {
	Usage map[ContainerKey]Usage
	// Answered holds the namespaces metrics-server answered for completely.
	Answered map[string]bool
	// Unavailable counts the namespaces it did not answer for, other than forbidden ones.
	Unavailable int
	// Skipped counts the containers left out: malformed quantities or names, or past the cap.
	Skipped int
}

// ReadUsage reads metrics-server, namespace by namespace. A namespace that fails is left out of
// Answered and does not cost the others; a cluster without metrics-server answers for none. Only
// a refused credential or the end of usageContext is an error: then the namespaces answered so far
// are returned with it, and those not asked are counted in Unavailable. A namespace counts against
// the item cap only once its list is complete. It is safe for concurrent use.
func (client *Client) ReadUsage(usageContext context.Context, namespaces []string) (UsageResult, error) {
	result := UsageResult{Usage: map[ContainerKey]Usage{}, Answered: map[string]bool{}}
	// Allow sidecars without letting one pod expand the usage map without limit.
	measurementLimit := min(4*client.maxItems, 100_000)
	items := 0
	for index, namespace := range namespaces {
		if usageContext.Err() != nil {
			result.Unavailable += len(namespaces) - index
			return result, &Error{"pods.metrics", failureReason(usageContext.Err())}
		}
		staged := map[ContainerKey]Usage{}
		stagedItems, skipped := 0, 0
		path := "/apis/metrics.k8s.io/v1beta1/namespaces/" + url.PathEscape(namespace) + "/pods"
		_, err := listNamespace(usageContext, client, "pods.metrics", path, nil, func(pod *podMetrics) {
			if !telemetry.ValidName(pod.Metadata.Name) || pod.Metadata.Namespace != namespace ||
				items+stagedItems >= client.maxItems {
				skipped++
				return
			}
			stagedItems++
			timestamp, _ := ParseTime(pod.Timestamp)
			window := parseWindow(pod.Window)
			for index, container := range pod.Containers {
				if len(result.Usage)+len(staged) >= measurementLimit {
					skipped += len(pod.Containers) - index
					break
				}
				memory, memoryErr := ParseQuantity(container.Usage.Memory)
				cpu, cpuErr := ParseQuantity(container.Usage.CPU)
				if memoryErr != nil || cpuErr != nil || !telemetry.ValidName(container.Name) {
					skipped++ // one malformed quantity skips this container only
					continue
				}
				staged[ContainerKey{namespace, pod.Metadata.Name, container.Name}] = Usage{
					MemoryBytes: memory, CPUMillicores: cpu * 1000,
					PodUID: boundedText(pod.Metadata.UID, maxUID), Timestamp: timestamp, Window: window,
				}
			}
		}, &skipped)
		result.Skipped += skipped
		if err != nil && usageContext.Err() != nil {
			result.Unavailable += len(namespaces) - index
			return result, &Error{"pods.metrics", failureReason(usageContext.Err())}
		}
		if failure, ok := errors.AsType[*Error](err); ok {
			switch failure.Reason {
			case "http_404", "http_405": // no metrics-server: asking the next namespace would not help
				return UsageResult{Usage: map[ContainerKey]Usage{}, Answered: map[string]bool{},
					Unavailable: len(namespaces)}, nil
			case unauthorized, "canceled", "token_unreadable":
				return result, err
			case forbidden:
				continue
			}
			result.Unavailable++
			continue
		}
		if err != nil {
			return result, err
		}
		items += stagedItems
		result.Answered[namespace] = true
		maps.Copy(result.Usage, staged)
	}
	return result, nil
}

const maxUID = 128

// boundedText is raw, or empty when it is longer than limit.
func boundedText(raw string, limit int) string {
	if len(raw) > limit {
		return ""
	}
	return raw
}

func without(namespaces, removed []string) []string {
	return slices.DeleteFunc(slices.Clone(namespaces), func(name string) bool {
		return slices.Contains(removed, name)
	})
}

// list reads every page of one resource, namespace by namespace, up to maxItems objects. The
// namespaces that answer 403 are returned in denied, without the objects of their earlier pages.
func list[T any](
	cycleContext context.Context, client *Client, base, resource string, namespaces []string, meta func(*T) *Metadata,
) (items []T, denied []string, err error) {
	for _, namespace := range namespaces {
		start := len(items)
		keep := func(item *T) {
			metadata := meta(item)
			if !telemetry.ValidName(metadata.Name) || metadata.Namespace != namespace || len(items) >= client.maxItems {
				client.skipped++
				return
			}
			items = append(items, *item)
		}
		path := base + "/namespaces/" + url.PathEscape(namespace) + "/" + resource
		_, err := listNamespace(cycleContext, client, resource, path, nil, keep, &client.skipped)
		if failure, ok := errors.AsType[*Error](err); ok && failure.Reason == forbidden {
			items = items[:start]
			denied = append(denied, namespace)
			continue
		}
		if err != nil {
			return nil, nil, err
		}
	}
	return items, denied, nil
}

// listNamespace reads every page of one list and returns the resource version of the list. Every
// page must belong to the same version: a list that changed between pages is an error.
func listNamespace[T any](
	cycleContext context.Context, client *Client, resource, path string, query url.Values, keep func(*T), skipped *int,
) (string, error) {
	values := url.Values{}
	for name, value := range query {
		values[name] = value
	}
	values.Set("limit", strconv.Itoa(pageSize))
	version := ""
	for page := 0; ; page++ {
		if page == maxPages {
			return "", &Error{resource, "too_many_pages"}
		}
		body, err := client.get(cycleContext, resource, path+"?"+values.Encode(), "application/json")
		if err != nil {
			return "", err
		}
		metadata, err := decodeList(io.LimitReader(body, maxPageBytes), keep, skipped)
		_ = body.Close()
		if err != nil {
			return "", &Error{resource, failureReason(err)}
		}
		if page > 0 && metadata.ResourceVersion != version {
			return "", &Error{resource, "invalid_response"}
		}
		version = metadata.ResourceVersion
		if metadata.Continue == "" {
			return version, nil
		}
		values.Set("continue", metadata.Continue)
	}
}

func (client *Client) get(requestContext context.Context, resource, path, accept string) (io.ReadCloser, error) {
	return client.send(requestContext, client.http, resource, path, accept)
}

// getStream is get without the overall timeout of one request, for watches and followed logs.
// requestContext must have a deadline.
func (client *Client) getStream(requestContext context.Context, resource, path, accept string) (io.ReadCloser, error) {
	return client.send(requestContext, client.stream, resource, path, accept)
}

func (client *Client) send(
	requestContext context.Context, httpClient *http.Client, resource, path, accept string,
) (io.ReadCloser, error) {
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
	response, err := httpClient.Do(request)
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
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if failure, ok := errors.AsType[*Error](err); ok {
		return failure.Reason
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
