package kube

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math/rand/v2"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// The API group of every resource a Discovery can keep.
var resourceBases = map[string]string{
	"pods": "/api/v1", "events": "/api/v1", "services": "/api/v1", "persistentvolumeclaims": "/api/v1",
	"resourcequotas": "/api/v1", "replicasets": "/apis/apps/v1", "deployments": "/apis/apps/v1",
	"statefulsets": "/apis/apps/v1", "daemonsets": "/apis/apps/v1", "jobs": "/apis/batch/v1",
	"cronjobs": "/apis/batch/v1", "horizontalpodautoscalers": "/apis/autoscaling/v2",
	"poddisruptionbudgets": "/apis/policy/v1", "endpointslices": "/apis/discovery.k8s.io/v1",
	"deploymentconfigs": "/apis/apps.openshift.io/v1",
}

const (
	// listTimeout bounds every page of one list together.
	listTimeout = 2 * time.Minute
	// objectOverhead is charged for each cached object on top of its projection: map entry and key.
	objectOverhead = 128
	firstBackoff   = time.Second
	maxBackoff     = 30 * time.Second
	// A watch that lasts this long, or brings an event, resets the backoff.
	healthyWatch = 30 * time.Second
	// A capacity drop alone must not cause an immediate loop of list requests.
	capacityRelistInterval = 30 * time.Second
	// Urgent requests share a snapshot when they arrive within this gap after a publication.
	urgentPublicationInterval = 250 * time.Millisecond
)

type cachedObject struct {
	value any // *Pod, *Event or *StateObject; never changed once cached
	size  int
}

// source is one resource in one namespace. Its fields after path are guarded by Discovery.mutex.
type source struct {
	namespace, kind, path string
	watched               bool
	objects               map[string]cachedObject
	bytes                 int
	version               string
	// authoritativeAt is the last moment the cache was known to match the cluster: the end of a
	// list, a watch event or bookmark, or the clean end of a watch that lasted healthyWatch.
	authoritativeAt time.Time
	listedAt        time.Time
	streaming       bool
	synced          bool
	denied          bool
	retryAt         time.Time // next probe after a missing optional API
	truncated       bool
	smallestSkipped int // projected bytes needed to recover a capacity drop
	failed          bool
	prematureEnds   int // short watches in a row that ended cleanly without an event
}

// kindBudget shares the object cap of one resource among the namespaces: each has a fair share
// for itself, and may use what the others leave free.
type kindBudget struct {
	share    int
	count    int
	reserved int // the shares not yet used, summed over the namespaces
}

func (budget *kindBudget) unused(count int) int { return max(0, budget.share-count) }

// allows says whether a namespace holding count objects, other objects than these, may hold one
// more.
func (budget *kindBudget) allows(count, othersCount, othersReserved, limit int) bool {
	return othersCount+count < limit && (count < budget.share || othersCount+count+othersReserved < limit)
}

// The three sources needed to resolve a namespace's workload identities.
type identitySources struct {
	pods, replicaSets, jobs *source
}

// Discovery keeps the pods and the other kept resources of the configured namespaces up to date,
// like the informers of discovery.kubernetes: one paginated list, then a watch from its resource
// version, resumed after a disconnection and listed again after 410 Gone. Each namespace and
// resource is an independent source: one that fails costs only itself. It is safe for concurrent
// use.
type Discovery struct {
	client       *Client
	options      config.Discovery
	pollInterval time.Duration
	// usageTimeout bounds one metrics-server read, over every namespace: the sampling interval.
	usageTimeout time.Duration
	registry     *selfmetrics.Registry
	now          func() time.Time
	sources      []*source
	identities   []identitySources
	listSlots    chan struct{}
	urgent       chan struct{}
	framedBytes  atomic.Int64 // bytes of watch events being read, over every stream

	mutex      sync.Mutex
	budgets    map[string]*kindBudget
	stateKinds map[string]bool
	cacheBytes int
	// pendingBytes is what the lists in progress add to cacheBytes once they are committed.
	pendingBytes int
	streams      int
	dirty        bool
	skipped      int
}

// NewDiscovery prepares the sources: pods, their owners (ReplicaSets and Jobs), events when
// withEvents is set, and the state kinds. Sources past options.MaxStreams, or all of them in poll
// mode, are listed every pollInterval instead of watched. Pods are watched first.
func NewDiscovery(
	client *Client, options config.Discovery, stateKinds []string, withEvents bool,
	pollInterval time.Duration, registry *selfmetrics.Registry,
) *Discovery {
	discovery := &Discovery{
		client: client, options: options, pollInterval: pollInterval, registry: registry,
		usageTimeout: pollInterval, now: time.Now, listSlots: make(chan struct{}, max(1, options.ListConcurrency)),
		urgent: make(chan struct{}, 1), budgets: map[string]*kindBudget{}, stateKinds: map[string]bool{},
	}
	discovery.identities = make([]identitySources, len(client.namespaces))
	kinds := []string{"pods", "replicasets", "jobs"}
	if withEvents {
		kinds = append(kinds, "events")
	}
	for _, kind := range stateKinds {
		discovery.stateKinds[kind] = true
		if !slices.Contains(kinds, kind) && resourceBases[kind] != "" {
			kinds = append(kinds, kind)
		}
	}
	namespaces := max(1, len(client.namespaces))
	for _, kind := range kinds {
		share := client.maxItems / namespaces
		discovery.budgets[kind] = &kindBudget{share: share, reserved: share * len(client.namespaces)}
		for index, namespace := range client.namespaces {
			watched := options.Mode == config.DiscoveryWatch && len(discovery.sources) < options.MaxStreams
			input := &source{
				namespace: namespace, kind: kind, watched: watched, objects: map[string]cachedObject{},
				path: resourceBases[kind] + "/namespaces/" + url.PathEscape(namespace) + "/" + kind,
			}
			discovery.sources = append(discovery.sources, input)
			switch kind {
			case "pods":
				discovery.identities[index].pods = input
			case "replicasets":
				discovery.identities[index].replicaSets = input
			case "jobs":
				discovery.identities[index].jobs = input
			}
		}
	}
	return discovery
}

func (discovery *Discovery) add(name string, amount int, labels ...selfmetrics.Label) {
	if discovery.registry != nil && amount > 0 {
		discovery.registry.Add(name, uint64(amount), labels...)
	}
}

func (discovery *Discovery) set(name string, value float64, labels ...selfmetrics.Label) {
	if discovery.registry != nil {
		discovery.registry.Set(name, value, labels...)
	}
}

func result(err error) selfmetrics.Label {
	if err != nil {
		return selfmetrics.Label{Name: "result", Value: "failure"}
	}
	return selfmetrics.Label{Name: "result", Value: "success"}
}

// query holds the selectors of a source. They apply to pods only: the owners of a pod do not have
// its labels, and a pod without its owners would be misnamed.
func (discovery *Discovery) query(input *source) url.Values {
	query := url.Values{}
	if input.kind == "pods" {
		if discovery.options.LabelSelector != "" {
			query.Set("labelSelector", discovery.options.LabelSelector)
		}
		if discovery.options.FieldSelector != "" {
			query.Set("fieldSelector", discovery.options.FieldSelector)
		}
	}
	return query
}

// decodeObject reads one object of the source's resource. It is not ok for an object of another
// namespace, an invalid name, fields of the wrong types, or an object past the item bounds, which
// is refused before any Go value is built from it.
func decodeObject(input *source, raw []byte) (string, cachedObject, bool) {
	if !withinItemBounds(raw) {
		return "", cachedObject{}, false
	}
	var value any
	var metadata *Metadata
	switch input.kind {
	case "pods":
		pod := &Pod{}
		value, metadata = pod, &pod.Metadata
	case "events":
		event := &Event{}
		value, metadata = event, &event.Metadata
	default:
		object := &StateObject{}
		value, metadata = object, &object.Metadata
		defer func() { object.Kind = input.kind }()
	}
	if json.Unmarshal(raw, value) != nil || !telemetry.ValidName(metadata.Name) ||
		metadata.Namespace != input.namespace || len(metadata.UID) > maxUID ||
		len(metadata.ResourceVersion) > maxResourceVersion {
		return "", cachedObject{}, false
	}
	// Charge the projection that is kept, not the object that was sent.
	projection, err := json.Marshal(value)
	if err != nil {
		return "", cachedObject{}, false
	}
	return metadata.Name, cachedObject{value: value, size: len(projection) + objectOverhead}, true
}

// list replaces the cache of one source with a complete list, or leaves it as it was.
func (discovery *Discovery) list(parent context.Context, input *source) error {
	select {
	case discovery.listSlots <- struct{}{}:
	case <-parent.Done():
		return parent.Err()
	}
	defer func() { <-discovery.listSlots }()
	listContext, cancel := context.WithTimeout(parent, listTimeout)
	defer cancel()
	discovery.mutex.Lock()
	budget := discovery.budgets[input.kind]
	othersCount := budget.count - len(input.objects)
	othersReserved := budget.reserved - budget.unused(len(input.objects))
	discovery.mutex.Unlock()
	staged := map[string]cachedObject{}
	size, malformed, capped := 0, 0, 0
	smallestSkipped := discovery.options.CacheBytes + 1
	// The bytes staged past the cached copy of this source are reserved as they are accepted, so
	// lists that run together, and watches meanwhile, never promise the same room twice.
	reserved := true
	defer func() {
		if reserved {
			discovery.mutex.Lock()
			discovery.release(input, size)
			discovery.mutex.Unlock()
		}
	}()
	version, err := listNamespace(listContext, discovery.client, input.kind, input.path, discovery.query(input),
		func(raw *json.RawMessage) {
			name, object, ok := decodeObject(input, *raw)
			if _, duplicate := staged[name]; !ok || duplicate {
				malformed++
				return
			}
			if !budget.allows(len(staged), othersCount, othersReserved, discovery.client.maxItems) ||
				!discovery.reserve(input, size, object.size) {
				smallestSkipped = min(smallestSkipped, object.size)
				capped++ // never read as a deletion: the object exists, there is no room for it
				return
			}
			staged[name] = object
			size += object.size
		}, &malformed)
	discovery.add("kubernetes_requests_total", 1, selfmetrics.Label{Name: "operation", Value: "list"}, result(err))
	discovery.add("kubernetes_objects_skipped_total", malformed, selfmetrics.Label{Name: "reason", Value: "malformed"})
	if err != nil {
		discovery.add("kubernetes_objects_skipped_total", capped, selfmetrics.Label{Name: "reason", Value: "capacity"})
		return err
	}
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	discovery.release(input, size)
	reserved = false
	// Other lists of the same kind may have committed since the admission above: check the
	// staged objects against the accounting as it is now, and leave out what no longer fits.
	capped += discovery.trim(input, staged, &size, &smallestSkipped)
	discovery.add("kubernetes_objects_skipped_total", capped, selfmetrics.Label{Name: "reason", Value: "capacity"})
	discovery.replace(input, staged, size)
	now := discovery.now()
	input.version, input.listedAt, input.authoritativeAt = version, now, now
	if !input.synced && (input.kind == "pods" || input.kind == "replicasets" || input.kind == "jobs") {
		// The first pods or owners of a namespace request an urgent publication.
		discovery.requestPublication()
	}
	input.synced, input.denied, input.failed, input.truncated = true, false, false, capped > 0
	input.retryAt = time.Time{}
	input.smallestSkipped = smallestSkipped
	input.prematureEnds = 0
	discovery.skipped += malformed + capped
	discovery.dirty = true
	return nil
}

// growth is how many bytes a list holding staged bytes adds to the cache when it replaces cached.
func growth(staged, cached int) int { return max(0, staged-cached) }

// reserve admits more bytes into the list of input, which has staged bytes so far, when the cache
// can still hold them once every list in progress is committed. It takes the mutex.
func (discovery *Discovery) reserve(input *source, staged, more int) bool {
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	before, after := growth(staged, input.bytes), growth(staged+more, input.bytes)
	if discovery.cacheBytes+discovery.pendingBytes-before+after > discovery.options.CacheBytes {
		return false
	}
	discovery.pendingBytes += after - before
	return true
}

// release gives back what the list of input, with staged bytes, reserved. The mutex is held, and
// input.bytes has not changed since the list started: no other worker changes this source.
func (discovery *Discovery) release(input *source, staged int) {
	discovery.pendingBytes -= growth(staged, input.bytes)
}

// trim removes from staged the objects that the object and byte caps no longer allow, as they are
// now, last names first, and returns how many it removed. The mutex is held.
func (discovery *Discovery) trim(input *source, staged map[string]cachedObject, size, smallestSkipped *int) int {
	budget := discovery.budgets[input.kind]
	othersCount := budget.count - len(input.objects)
	othersReserved := budget.reserved - budget.unused(len(input.objects))
	// The most objects allows accepts: its share, or what the others leave.
	remaining := discovery.client.maxItems - othersCount
	most := min(remaining, max(budget.share, remaining-othersReserved))
	freeBytes := discovery.options.CacheBytes - discovery.pendingBytes - (discovery.cacheBytes - input.bytes)
	if len(staged) <= most && *size <= freeBytes {
		return 0
	}
	names := slices.Sorted(maps.Keys(staged))
	removed := 0
	for index := len(names) - 1; index >= 0 && (len(staged) > most || *size > freeBytes); index-- {
		*smallestSkipped = min(*smallestSkipped, staged[names[index]].size)
		*size -= staged[names[index]].size
		delete(staged, names[index])
		removed++
	}
	return removed
}

// replace swaps the cached objects of a source and keeps the accounting. The mutex is held.
func (discovery *Discovery) replace(input *source, objects map[string]cachedObject, size int) {
	budget := discovery.budgets[input.kind]
	budget.count += len(objects) - len(input.objects)
	budget.reserved += budget.unused(len(objects)) - budget.unused(len(input.objects))
	discovery.cacheBytes += size - input.bytes
	input.objects, input.bytes = objects, size
}

// failure records why a source could not be listed or watched. A refused permission clears the
// cache of the source at once and requests urgent publication. Other failures keep the last state
// until it expires.
func (discovery *Discovery) failure(input *source, err error) {
	failure, ok := errors.AsType[*Error](err)
	if !ok {
		failure = &Error{input.kind, failureReason(err)}
	}
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	input.failed = true
	switch failure.Reason {
	case forbidden, unauthorized:
		discovery.replace(input, map[string]cachedObject{}, 0)
		input.version, input.synced, input.denied, input.authoritativeAt = "", false, true, time.Time{}
		discovery.dirty = true
		discovery.requestPublication()
	case "http_404":
		discovery.replace(input, map[string]cachedObject{}, 0)
		input.version, input.synced, input.denied, input.authoritativeAt = "", false, false, time.Time{}
		if input.kind == "deploymentconfigs" { // OpenShift only
			input.retryAt = discovery.now().Add(5 * time.Minute)
			input.synced, input.failed = true, false
		}
		discovery.dirty = true
	case "http_410":
		input.version = ""
		discovery.add("kubernetes_watch_expired_total", 1)
	case "canceled":
	default:
		input.version = "" // a malformed stream or a broken list: list again
	}
}

// wait sleeps for delay, with up to a fifth more at random so sources do not retry together.
func wait(parent context.Context, delay time.Duration) bool {
	delay += time.Duration(rand.Int64N(int64(delay)/5 + 1)) // #nosec G404 -- jitter, not a secret
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-parent.Done():
		return false
	case <-timer.C:
		return true
	}
}

// At watch reconnect, retry a truncated source only if a skipped object could fit.
// The minimum interval also bounds retries when a concurrent list takes that space.
func (discovery *Discovery) canRecover(input *source, now time.Time) bool {
	if !input.truncated || now.Sub(input.listedAt) < capacityRelistInterval ||
		discovery.cacheBytes+discovery.pendingBytes+input.smallestSkipped > discovery.options.CacheBytes {
		return false
	}
	budget := discovery.budgets[input.kind]
	count := len(input.objects)
	return budget.allows(count, budget.count-count, budget.reserved-budget.unused(count), discovery.client.maxItems)
}

// maintain lists a watched source, then watches it, until parent is done.
func (discovery *Discovery) maintain(parent context.Context, input *source) {
	backoff := firstBackoff
	for parent.Err() == nil {
		discovery.mutex.Lock()
		now := discovery.now()
		needsList := input.version == "" || discovery.canRecover(input, now) ||
			(discovery.options.Resync > 0 && now.Sub(input.listedAt) >= discovery.options.Resync)
		delay, relist := input.retryAt.Sub(now), !input.listedAt.IsZero()
		discovery.mutex.Unlock()
		if delay > 0 {
			if !wait(parent, delay) {
				return
			}
			continue
		}
		if needsList {
			if relist {
				discovery.add("kubernetes_watch_relists_total", 1)
			}
			if err := discovery.list(parent, input); err != nil {
				discovery.failure(input, err)
				if !wait(parent, backoff) {
					return
				}
				backoff = min(2*backoff, maxBackoff)
				continue
			}
			backoff = firstBackoff
			if discovery.versionOf(input) == "" {
				// A list without a resource version cannot be watched: poll this source.
				if !wait(parent, discovery.pollInterval) {
					return
				}
				continue
			}
		}
		started := discovery.now()
		events, err := discovery.watch(parent, input)
		if parent.Err() != nil {
			return
		}
		discovery.add("kubernetes_watch_reconnects_total", 1)
		if events > 0 || discovery.now().Sub(started) >= healthyWatch {
			backoff = firstBackoff
		}
		if err == nil && (events > 0 || discovery.now().Sub(started) >= healthyWatch) {
			continue // the server ended the watch at its timeout: resume at once
		}
		if err != nil {
			discovery.failure(input, err)
		}
		if !wait(parent, backoff) {
			return
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// poll lists every given source each pollInterval, one at a time.
func (discovery *Discovery) poll(parent context.Context, sources []*source) {
	for parent.Err() == nil {
		for _, input := range sources {
			discovery.mutex.Lock()
			absent := discovery.now().Before(input.retryAt)
			discovery.mutex.Unlock()
			if absent {
				continue
			}
			if err := discovery.list(parent, input); err != nil {
				discovery.failure(input, err)
			}
			if parent.Err() != nil {
				return
			}
		}
		if !wait(parent, discovery.pollInterval) {
			return
		}
	}
}

// requestPublication queues an urgent snapshot. The caller holds the discovery mutex so the
// publisher can consume the request with the cache changes it covers.
func (discovery *Discovery) requestPublication() {
	select {
	case discovery.urgent <- struct{}{}:
	default:
	}
}

// Run publishes on the update interval. Initial sync, permission revocation and new log streams
// also request a publication, with a minimum gap after the previous one. It refreshes idle
// inventories at half their maximum age and waits for every worker to stop before returning.
func (discovery *Discovery) Run(parent context.Context, publish func(Snapshot)) {
	var workers sync.WaitGroup
	defer workers.Wait()
	var polled []*source
	watched := 0
	for _, input := range discovery.sources {
		if input.watched {
			watched++
			workers.Go(func() { discovery.maintain(parent, input) })
		} else {
			polled = append(polled, input)
		}
	}
	discovery.set("kubernetes_discovery_sources", float64(watched), selfmetrics.Label{Name: "mode", Value: "watch"})
	discovery.set("kubernetes_discovery_sources", float64(len(polled)), selfmetrics.Label{Name: "mode", Value: "poll"})
	pollers := min(len(polled), cap(discovery.listSlots))
	for index := range pollers {
		var stripe []*source
		for position := index; position < len(polled); position += pollers {
			stripe = append(stripe, polled[position])
		}
		workers.Go(func() { discovery.poll(parent, stripe) })
	}
	ticker := time.NewTicker(discovery.options.UpdateInterval)
	defer ticker.Stop()
	urgentTimer := time.NewTimer(urgentPublicationInterval)
	urgentTimer.Stop()
	defer urgentTimer.Stop()
	var lastPublished time.Time
	for {
		select {
		case <-parent.Done():
			return
		case <-ticker.C:
		case <-discovery.urgent:
			if remaining := lastPublished.Add(urgentPublicationInterval).Sub(discovery.now()); remaining > 0 {
				urgentTimer.Reset(remaining)
				select {
				case <-parent.Done():
					return
				case <-ticker.C:
					urgentTimer.Stop()
				case <-urgentTimer.C:
				}
			}
		}
		if parent.Err() != nil {
			return
		}
		discovery.mutex.Lock()
		due := discovery.dirty || discovery.now().Sub(lastPublished) >= discovery.options.MaxAge/2
		discovery.mutex.Unlock()
		if due && publish != nil {
			state := discovery.snapshot(false)
			lastPublished = discovery.now()
			publish(state)
		}
	}
}

// Synced tells whether every pods, ReplicaSets and Jobs source has been listed completely at least
// once, or was refused.
func (discovery *Discovery) Synced() bool {
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	return discovery.synced()
}

func (discovery *Discovery) synced() bool {
	for _, sources := range discovery.identities {
		for _, input := range []*source{sources.pods, sources.replicaSets, sources.jobs} {
			if !input.synced && !input.denied {
				return false
			}
		}
	}
	return true
}

// Read returns the cached state with every kept resource, and the usage of the readable
// namespaces when usage is enabled. It fails when no namespace has fresh pods.
func (discovery *Discovery) Read(readContext context.Context) (Snapshot, error) {
	state := discovery.snapshot(true)
	if len(state.FreshUntil) == 0 {
		return Snapshot{}, &Error{"pods", "not_synced"}
	}
	if discovery.client.metricsEnabled && discovery.options.Usage {
		readable := make([]string, 0, len(state.FreshUntil))
		for _, namespace := range discovery.client.namespaces {
			if _, fresh := state.FreshUntil[namespace]; fresh {
				readable = append(readable, namespace)
			}
		}
		// metrics-server has one sampling interval at most: a slow one must not hold the cycle past
		// liveness. When that budget ends, the namespaces answered so far are kept and the others
		// have unknown usage; only the end of readContext itself fails the read.
		usageContext, cancel := context.WithTimeout(readContext, discovery.usageTimeout)
		defer cancel()
		usage, err := discovery.client.ReadUsage(usageContext, readable)
		if err != nil && (readContext.Err() != nil || usageContext.Err() == nil) {
			return Snapshot{}, err
		}
		state.Usage, state.MetricsIn, state.Skipped = usage.Usage, usage.Answered, state.Skipped+usage.Skipped
		discovery.set("namespaces_metrics_available", float64(len(usage.Answered)))
		discovery.set("namespaces_metrics_unavailable", float64(len(readable)-len(usage.Answered)))
	}
	return state, nil
}

// A namespace can identify a pod only while all three sources are authoritative.
// The caller holds the discovery mutex.
func (discovery *Discovery) eligibility(sources identitySources, now time.Time) (until time.Time, denied bool) {
	until = discovery.freshUntil(sources.pods, now)
	for _, owner := range []*source{sources.replicaSets, sources.jobs} {
		if deadline := discovery.freshUntil(owner, now); deadline.Before(until) {
			until = deadline
		}
	}
	return until, sources.pods.denied || sources.replicaSets.denied || sources.jobs.denied
}

func (discovery *Discovery) freshUntil(input *source, now time.Time) time.Time {
	if !input.synced || input.denied {
		return time.Time{}
	}
	if input.streaming {
		return now.Add(discovery.options.MaxAge)
	}
	return input.authoritativeAt.Add(discovery.options.MaxAge)
}

// snapshot copies the cache. Without full, it holds pods and owners only, for the inventory.
func (discovery *Discovery) snapshot(full bool) Snapshot {
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	now := discovery.now()
	if !full {
		// The snapshot covers every urgent request queued with the changes it copies.
		discovery.dirty = false
		select {
		case <-discovery.urgent:
		default:
		}
	}
	state := Snapshot{SkipPodState: !discovery.stateKinds["pods"], Owners: Controllers{}, Complete: true}
	if full { // the sampler reports what was skipped since its last read
		state.Skipped, discovery.skipped = discovery.skipped, 0
	}
	state.FreshUntil = make(map[string]time.Time, len(discovery.identities))
	for _, sources := range discovery.identities {
		namespace := sources.pods.namespace
		if until, denied := discovery.eligibility(sources, now); denied {
			state.Forbidden = append(state.Forbidden, namespace)
		} else if now.Before(until) {
			state.FreshUntil[namespace] = until
		}
	}
	objects, streaming := 0, 0
	for _, input := range discovery.sources {
		objects += len(input.objects)
		if input.streaming {
			streaming++
		}
		if !input.synced || input.denied || input.failed || input.truncated {
			state.Complete = false
		}
		if _, ok := state.FreshUntil[input.namespace]; !ok {
			continue
		}
		if !now.Before(discovery.freshUntil(input, now)) {
			continue
		}
		discovery.collect(&state, input, full)
	}
	discovery.set("kubernetes_cache_objects", float64(objects))
	discovery.set("kubernetes_cache_bytes", float64(discovery.cacheBytes))
	discovery.set("kubernetes_watch_streams", float64(streaming))
	discovery.set("kubernetes_forbidden_namespaces", float64(len(state.Forbidden)))
	discovery.set("namespaces_configured", float64(len(discovery.client.namespaces)))
	discovery.set("namespaces_readable", float64(len(state.FreshUntil)))
	discovery.set("kubernetes_discovery_synced", boolean(len(state.FreshUntil) == len(discovery.client.namespaces)))
	discovery.set("collection_complete", boolean(state.Complete))
	return state
}

func (discovery *Discovery) collect(state *Snapshot, input *source, full bool) {
	for _, object := range input.objects {
		switch value := object.value.(type) {
		case *Pod:
			state.Pods = append(state.Pods, *value)
		case *Event:
			if full {
				state.Events = append(state.Events, *value)
			}
		case *StateObject:
			if (input.kind == "replicasets" || input.kind == "jobs") && value.Metadata.UID != "" {
				state.Owners[value.Metadata.UID] = value.Metadata
			}
			if full && discovery.stateKinds[input.kind] {
				state.States = append(state.States, *value)
			}
		}
	}
}

func boolean(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

// Health tells whether discovery is serving fresh pods for every readable namespace, with a fixed
// reason when it is not.
func (discovery *Discovery) Health() (healthy bool, reason string) {
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	if !discovery.synced() {
		return false, "not_synced"
	}
	now := discovery.now()
	fresh, stale := 0, 0
	for _, sources := range discovery.identities {
		if until, denied := discovery.eligibility(sources, now); now.Before(until) {
			fresh++
		} else if !denied {
			stale++
		}
	}
	if fresh == 0 {
		return false, "stale"
	}
	if stale > 0 {
		return true, "partial"
	}
	return true, "ok"
}

// versionOf reads the resource version of a source.
func (discovery *Discovery) versionOf(input *source) string {
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	return input.version
}
