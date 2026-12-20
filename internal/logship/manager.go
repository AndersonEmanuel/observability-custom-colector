package logship

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	// maxTargets bounds the containers considered, whatever the inventory holds.
	maxTargets  = 10_000
	maxUIDBytes = 128
)

// target is one container whose log is read. It is immutable once made.
type target struct {
	id          string
	pod         inventory.Pod // without addresses and containers
	container   inventory.Container
	resource    otlp.Resource
	encodedSize int
}

// identity is the physical source: cluster, namespace, pod UID and container. A pod created again
// with the same name has another UID, so it gets a position of its own.
func identity(cluster string, pod inventory.Pod, container string) string {
	digest := sha256.Sum256([]byte(cluster + "\x00" + pod.Namespace + "\x00" + pod.UID + "\x00" + container))
	return hex.EncodeToString(digest[:])
}

func validUID(value string) bool {
	if value == "" || len(value) > maxUIDBytes {
		return false
	}
	for _, character := range value {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || character == '-') {
			return false
		}
	}
	return true
}

// running is a worker as the manager sees it.
type running struct {
	worker    *worker
	cancel    context.CancelFunc
	stopping  bool
	removedAt time.Time
}

type completion struct {
	id      string
	worker  *worker
	outcome outcome
}

// manager starts one worker per container, like Alloy's tailer manager, within
// COLLECTOR_LOGS_MAX_STREAMS. It never waits for delivery, so discovery goes on under
// backpressure. Only its own goroutine touches its maps.
type manager struct {
	shipper   *Shipper
	pipeline  *pipeline
	targets   map[string]*target
	order     []string
	active    map[string]*running
	live      map[string]position // the last position of a worker that ended in this process
	cooldown  map[string]time.Time
	forbidden map[string]bool
	served    map[string]time.Time
	completed chan completion
	warned    time.Time
	lastOpens uint64
	overflow  bool
}

func newManager(shipper *Shipper, pipeline *pipeline) *manager {
	return &manager{
		shipper: shipper, pipeline: pipeline, targets: map[string]*target{},
		active: map[string]*running{}, live: map[string]position{}, cooldown: map[string]time.Time{},
		forbidden: map[string]bool{}, served: map[string]time.Time{},
		// Every worker sends one completion, and at most maxStreams workers exist.
		completed: make(chan completion, shipper.settings.MaxStreams),
	}
}

// run reconciles until runContext ends, then waits for every worker to hand over what it read.
func (manager *manager) run(runContext context.Context) {
	refresh := time.NewTicker(manager.pipeline.timing.refresh)
	defer refresh.Stop()
	// A new pod is followed as soon as discovery publishes it, as Alloy does; the ticker still
	// retries cooldowns and forbidden streams.
	changed := manager.shipper.pods.Changed()
	manager.reconcile(runContext)
	for {
		select {
		case <-changed:
			changed = manager.shipper.pods.Changed()
			manager.reconcile(runContext)
		case <-runContext.Done():
			for len(manager.active) > 0 {
				manager.retire(<-manager.completed)
			}
			manager.report()
			return
		case done := <-manager.completed:
			manager.retire(done)
			manager.admit(runContext)
		case <-refresh.C:
			manager.reconcile(runContext)
		}
	}
}

// discover reads the inventory: the containers of the chosen namespaces that are not excluded and
// whose identity is valid and unique.
func (manager *manager) discover() {
	shipper := manager.shipper
	targets := map[string]*target{}
	order := make([]string, 0, len(manager.order))
	ambiguous := map[string]bool{}
	var completedIDs []string
	invalid, overflow := 0, 0
	for _, pod := range shipper.pods.Pods() {
		if !slices.Contains(shipper.namespaces, pod.Namespace) || excluded(pod.Name, shipper.excludePods) {
			continue
		}
		if !telemetry.ValidName(pod.Name) || !validUID(pod.UID) {
			invalid++
			continue
		}
		containers := pod.Containers
		pod.Containers, pod.Addresses = nil, nil
		for _, container := range containers {
			if excluded(container.Name, shipper.excludeContainers) {
				continue
			}
			if !telemetry.ValidName(container.Name) || container.Restarts < 0 || container.Restarts > telemetry.MaxRestarts {
				invalid++
				continue
			}
			id := identity(shipper.cluster, pod, container.Name)
			if targets[id] != nil || ambiguous[id] {
				ambiguous[id] = true
				delete(targets, id)
				invalid++
				continue
			}
			// Committed runs need only a position. They must not crowd live streams
			// out of the target limit while old Job pods remain in discovery.
			if container.Terminated && manager.active[id] == nil {
				if saved, known := shipper.store.get(id); known && saved.finished && saved.restarts == container.Restarts {
					if len(completedIDs) < maxPositions {
						completedIDs = append(completedIDs, id)
					}
					continue
				}
			}
			if len(order) >= maxTargets {
				overflow++
				continue
			}
			item := manager.targets[id]
			// A shared pointer identifies an unchanged worker revision.
			if item == nil || item.container != container || item.pod.Name != pod.Name ||
				item.pod.Workload != pod.Workload || item.pod.WorkloadKind != pod.WorkloadKind {
				item = manager.newTarget(id, pod, container)
			}
			targets[id] = item
			order = append(order, id)
		}
	}
	order = slices.DeleteFunc(order, func(id string) bool { return ambiguous[id] })
	manager.targets, manager.order = targets, order
	shipper.store.touch(completedIDs)
	if invalid > 0 {
		manager.pipeline.count("log_targets_invalid_total", uint64(invalid)) // #nosec G115 -- positive
	}
	manager.overflow = overflow > 0
	if overflow > 0 {
		manager.pipeline.count("log_targets_skipped_total", uint64(overflow)) // #nosec G115 -- positive
	}
}

func (manager *manager) newTarget(id string, pod inventory.Pod, container inventory.Container) *target {
	attributes := otlp.ResourceAttributes(manager.shipper.cluster, pod, pod.Workload, "/"+container.Name)
	attributes = append(attributes, otlp.String("k8s.container.name", container.Name), otlp.String("k8s.pod.uid", pod.UID))
	resource := otlp.Resource{Attributes: attributes}
	return &target{
		id: id, pod: pod, container: container, resource: resource, encodedSize: resourceSize(resource),
	}
}

func (manager *manager) reconcile(runContext context.Context) {
	manager.discover()
	now := time.Now()
	for id := range manager.live {
		if manager.targets[id] == nil {
			delete(manager.live, id)
		}
	}
	for id, until := range manager.cooldown {
		if manager.targets[id] == nil || !now.Before(until) {
			delete(manager.cooldown, id)
			delete(manager.forbidden, id)
		}
	}
	for id := range manager.served {
		if manager.targets[id] == nil {
			delete(manager.served, id)
		}
	}
	// A container that disappeared or changed (a restart, another workload) gets a new worker
	// once the old one has handed over its last record.
	for id, current := range manager.active {
		found := manager.targets[id]
		if found == nil && current.worker.open.Load() {
			// Drain only the existing response. Reopening by name could read a replacement pod.
			if current.removedAt.IsZero() {
				current.removedAt = now
				current.worker.removed.Store(true)
			}
			if now.Sub(current.removedAt) < manager.pipeline.timing.removalGrace {
				continue
			}
		}
		if found != current.worker.target {
			manager.stop(current)
		} else {
			current.removedAt = time.Time{}
			current.worker.removed.Store(false)
		}
	}
	manager.rotate(now)
	manager.admit(runContext)
	manager.shipper.store.touch(manager.order)
	manager.report()
}

func (manager *manager) stop(current *running) {
	if !current.stopping {
		current.stopping = true
		current.cancel()
	}
}

// finished also covers the interval between the worker handing off EOF and the
// batcher committing it. The next discovery omits committed runs.
func (manager *manager) finished(identifier string) bool {
	saved := manager.live[identifier]
	return saved.finished && saved.restarts == manager.targets[identifier].container.Restarts
}

func (manager *manager) ready(identifier string, now time.Time) bool {
	return manager.active[identifier] == nil && !manager.finished(identifier) && !now.Before(manager.cooldown[identifier])
}

func (manager *manager) waitingCount(now time.Time) int {
	count := 0
	for _, identifier := range manager.order {
		if manager.ready(identifier, now) {
			count++
		}
	}
	return count
}

// waiting lists the containers without a worker, never read or least recently read first.
func (manager *manager) waiting(now time.Time) []string {
	var result []string
	for _, id := range manager.order {
		if manager.ready(id, now) {
			result = append(result, id)
		}
	}
	slices.SortStableFunc(result, func(first, second string) int {
		return manager.served[first].Compare(manager.served[second])
	})
	return result
}

// rotate frees stream slots when containers wait for one. Alloy has no stream limit; here the
// oldest streams give their slot after a minimum time, so every container is read in turn.
func (manager *manager) rotate(now time.Time) {
	limit := manager.shipper.settings.MaxStreams
	waiting := manager.waitingCount(now)
	manager.pipeline.waiting.Store(waiting > 0 && len(manager.active) >= limit)
	if waiting == 0 || len(manager.active) < limit {
		return
	}
	var candidates []*running
	for _, current := range manager.active {
		opened := current.worker.firstOpen.Load()
		if opened != nil && !current.stopping && current.removedAt.IsZero() && now.Sub(*opened) >= manager.pipeline.timing.rotationSlice {
			candidates = append(candidates, current)
		}
	}
	slices.SortFunc(candidates, func(first, second *running) int {
		return first.worker.firstOpen.Load().Compare(*second.worker.firstOpen.Load())
	})
	for _, current := range candidates[:min(len(candidates), waiting, manager.shipper.settings.RequestBurst)] {
		manager.stop(current)
		manager.pipeline.count("log_streams_rotated_total", 1)
	}
	if now.Sub(manager.warned) >= time.Minute {
		manager.pipeline.log.Warn("log streams waiting for a slot", "count", waiting)
		manager.warned = now
	}
}

func (manager *manager) admit(runContext context.Context) {
	if runContext.Err() != nil {
		return
	}
	free := manager.shipper.settings.MaxStreams - len(manager.active)
	if free <= 0 {
		return
	}
	waiting := manager.waiting(time.Now())
	manager.pipeline.waiting.Store(len(waiting) > free)
	for _, id := range waiting[:min(free, len(waiting))] {
		manager.start(runContext, manager.targets[id])
	}
}

func (manager *manager) start(runContext context.Context, item *target) {
	at, known := manager.live[item.id]
	if !known {
		at, known = manager.shipper.store.get(item.id)
	}
	if !known {
		// Like Alloy: without a position, the whole log the kubelet has, or only what comes next
		// with COLLECTOR_LOGS_TAIL_FROM_END. A first read never asks for the previous run.
		at = position{restarts: item.container.Restarts}
		if manager.shipper.settings.TailFromEnd {
			at.last = time.Now().UTC()
		}
	}
	reader := &worker{pipeline: manager.pipeline, target: item, known: known, cursor: at, handed: at}
	workerContext, cancel := context.WithCancel(runContext)
	manager.active[item.id] = &running{worker: reader, cancel: cancel}
	go func() {
		result := reader.run(workerContext)
		cancel()
		manager.completed <- completion{id: item.id, worker: reader, outcome: result}
	}()
}

func (manager *manager) retire(done completion) {
	delete(manager.active, done.id)
	manager.live[done.id] = done.worker.handed
	now := time.Now()
	if done.worker.firstOpen.Load() != nil {
		manager.served[done.id] = now
	}
	switch done.outcome {
	case outcomeUnavailable:
		manager.cooldown[done.id] = now.Add(manager.pipeline.timing.goneWait)
	case outcomeForbidden:
		// Retried after a while, so that a repaired RoleBinding needs no restart.
		manager.cooldown[done.id] = now.Add(manager.pipeline.timing.forbiddenWait)
		manager.forbidden[done.id] = true
		manager.pipeline.count("log_stream_failures_total", 1, selfmetrics.Label{Name: "reason", Value: "forbidden"})
	case outcomeGone:
		manager.cooldown[done.id] = now.Add(manager.pipeline.timing.goneWait)
		manager.pipeline.count("log_stream_failures_total", 1, selfmetrics.Label{Name: "reason", Value: "not_found"})
	}
}

func (manager *manager) report() {
	open, lag := 0, int64(0)
	reconnecting := false
	for _, current := range manager.active {
		if current.worker.failures.Load() >= 3 && !current.worker.open.Load() {
			reconnecting = true
		}
		if current.worker.open.Load() {
			open++
			lag = max(lag, current.worker.lagSeconds.Load())
		}
	}
	pipeline := manager.pipeline
	waiting := manager.waitingCount(time.Now())
	if report := manager.shipper.reportHealth; report != nil {
		reason := "ok"
		switch {
		case len(manager.forbidden) > 0:
			reason = "forbidden"
		case reconnecting || len(manager.cooldown) > 0:
			reason = "reconnecting"
		case manager.overflow || waiting > 0 && len(manager.active) >= manager.shipper.settings.MaxStreams:
			reason = "stream_limit"
		}
		opens := pipeline.opens.Load()
		demand := waiting > 0 || len(manager.cooldown) > 0 || len(manager.active) > 0
		report(reason, demand && open == 0 && opens == manager.lastOpens)
		manager.lastOpens = opens
	}
	pipeline.gauge("log_targets_discovered", len(manager.order))
	pipeline.gauge("log_targets_waiting", waiting)
	pipeline.gauge("log_streams_open", open)
	pipeline.gauge("log_streams_forbidden", len(manager.forbidden))
	pipeline.gauge("log_source_lag_seconds", int(lag))
	pipeline.gauge("log_buffer_bytes", pipeline.budget.used())
	pipeline.gauge("log_buffer_records", len(pipeline.queue))
	pipeline.gauge("log_positions_entries", manager.shipper.store.size())
}
