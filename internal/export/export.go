// Package export sends cleaned collector data to optional OTLP/HTTP (and Loki push) destinations.
//
// Every destination has its own shards. A shard is an ordered queue, in memory or on disk, with one
// sending worker, as in Alloy's loki.write: a stream always goes to the same shard, so its batches
// arrive in order, and a retrying batch holds only its shard.
package export

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	signalLogs = iota
	signalTraces
	signalMetrics
)

const (
	defaultQueueMaxItems   = 4096
	maxBatchFragments      = 1024
	warningInterval        = 10 * time.Second
	minimumStorageBackoff  = 50 * time.Millisecond
	maximumStorageBackoff  = 30 * time.Second
	maximumRetainedBackoff = time.Minute
)

// ErrClosed is returned by SubmitLogs and SubmitTraces once Close has started.
var ErrClosed = errors.New("collector export is closed")

// Sink is the optional, best-effort fan-out accepted by the collector signal packages.
type Sink interface {
	OfferLogs(otlp.LogsRequest)
	OfferTraces(otlp.TracesRequest)
	OfferMetrics([]telemetry.MetricSample)
}

// WorkloadSink is implemented by exporters that support the optional workload metric families.
type WorkloadSink interface {
	OfferWorkloads([]telemetry.WorkloadMetric)
}

type metricBatchSink interface {
	OfferMetricsAndWorkloads([]telemetry.MetricSample, []telemetry.WorkloadMetric)
}

type selfMetricsSink interface {
	OfferSelfMetrics([]selfmetrics.Sample)
}

// destination is one configured endpoint of a signal.
type destination struct {
	signal, index  int
	configuration  config.Destination
	http           *http.Client
	headers        http.Header
	policy         retryPolicy
	loki           bool
	externalLabels []externalLabel
	shards         []*shard
	fragmentLimit  int           // the largest admitted fragment
	batchLimit     int           // the largest request a worker builds; 0 sends each fragment alone
	batchWait      time.Duration // how long a worker waits for a batch to fill
	metrics        *endpointMetrics
	lastWarning    atomic.Int64
}

func (target *destination) persistent() bool { return target.configuration.QueueDirectory != "" }

// Exporter owns the destinations of the three signals.
type Exporter struct {
	log          *slog.Logger
	registry     atomic.Pointer[selfmetrics.Registry]
	destinations [3][]*destination
	admission    sync.RWMutex  // admissions hold it shared; Close takes it to stop them
	done         chan struct{} // closed after the last worker and queue lock are gone
	stop         chan struct{} // closed when Close starts: waiting admissions give up
	drain        chan struct{} // closed when admission has stopped: workers send without waiting
	hard         context.Context
	cancelHard   context.CancelFunc
	workers      sync.WaitGroup
	closeOnce    sync.Once
	drainTimeout time.Duration
	capacityMu   sync.Mutex
	capacity     chan struct{} // closed and replaced whenever queue space is released
	cpuMu        sync.Mutex
	cpu          cpuCounter
	locks        []*queueLock
}

// New validates the settings, opens every queue and starts the workers.
func New(settings config.Export, log *slog.Logger) (*Exporter, error) {
	return NewWithSelfMetrics(settings, log, nil)
}

// NewWithSelfMetrics is New with the self-metrics registry attached before any worker starts, so
// that records replayed from disk at startup are counted.
func NewWithSelfMetrics(settings config.Export, log *slog.Logger, registry *selfmetrics.Registry) (*Exporter, error) {
	if log == nil {
		log = slog.Default()
	}
	hard, cancelHard := context.WithCancel(context.Background())
	exporter := &Exporter{log: log, stop: make(chan struct{}), done: make(chan struct{}), drain: make(chan struct{}), hard: hard,
		cancelHard: cancelHard, capacity: make(chan struct{})}
	exporter.registry.Store(registry)
	if err := exporter.build(settings); err != nil {
		cancelHard()
		exporter.releaseLocks()
		return nil, err
	}
	for _, targets := range exporter.destinations {
		for _, target := range targets {
			exporter.drainTimeout = max(exporter.drainTimeout, target.configuration.QueueDrainTimeout)
			exporter.setQueueMetric(target)
			for _, current := range target.shards {
				exporter.workers.Add(1)
				go exporter.work(current)
			}
		}
	}
	return exporter, nil
}

// build is the first phase of New: everything that can fail, before any goroutine starts.
func (exporter *Exporter) build(settings config.Export) error {
	// Without COLLECTOR_EXPORT_MEMORY_MAX_SIZE there is no envelope, as in Alloy: each queue keeps
	// its own bound.
	memoryLimit := settings.MemoryMaxSize
	envelope := 0
	roots := map[string]bool{}
	usedQueues := map[string]map[string]bool{}
	for signal, configured := range settings.Destinations {
		identities := map[string]bool{}
		for index, setting := range configured {
			if setting.AuthorizationPath != "" {
				if _, err := config.ReadSecret(setting.AuthorizationPath); err != nil {
					name := setting.AuthorizationSetting
					if name == "" {
						name = settingName(signal, index, "AUTHORIZATION_FILE")
					}
					return fmt.Errorf("%s cannot be read", name)
				}
			}
			target, err := newDestination(setting, settings.AllowExternal, signal, index)
			if err != nil {
				return err
			}
			envelope += target.memoryNeed()
			if target.persistent() {
				root := setting.QueueDirectory
				queueSetting := settingName(signal, index, "QUEUE_DIRECTORY")
				if !roots[root] {
					lock, lockError := acquireQueueLock(root)
					if lockError != nil {
						return lockError
					}
					exporter.locks = append(exporter.locks, lock)
					roots[root] = true
					usedQueues[root] = map[string]bool{}
					if err = checkQueueRoot(root, queueSetting); err != nil {
						return err
					}
				}
				identity := queueIdentity(signal, setting.Name, setting.URL, setting.Tenant)
				if identities[identity] {
					return fmt.Errorf("%s repeats the queue identity of another destination", settingName(signal, index, "NAME"))
				}
				identities[identity] = true
				usedQueues[root][identity] = true
				protocol := setting.Protocol
				if protocol == "" {
					protocol = "otlp_http"
				}
				manifest := queueManifest(signal, protocol, setting.Name, setting.URL, setting.Tenant, len(target.shards))
				queues, backlogs, corrupt, openError := openDestinationQueues(root, identity, manifest, len(target.shards), queueSetting)
				if openError != nil {
					return openError
				}
				target.metrics.corruptRecords += uint64(corrupt) // #nosec G115 -- a count
				for shardIndex, current := range target.shards {
					current.disk = queues[shardIndex]
					for _, item := range backlogs[shardIndex] {
						current.pending = append(current.pending, item)
						current.bytes += item.physical
						current.items++
					}
					target.metrics.recordsReplayed += uint64(len(backlogs[shardIndex]))
				}
				if corrupt > 0 {
					exporter.log.Warn("collector export queue removed damaged records", "signal", signalName(signal), "endpoint", index, "count", corrupt)
				}
			}
			exporter.destinations[signal] = append(exporter.destinations[signal], target)
		}
	}
	if memoryLimit > 0 && envelope > memoryLimit {
		return fmt.Errorf("COLLECTOR_EXPORT_MEMORY_MAX_SIZE must be at least %dMB for these export queues, senders and batch sizes", (envelope+(1<<20)-1)>>20)
	}
	for root, used := range usedQueues {
		if orphans := orphanQueues(root, used); orphans > 0 {
			exporter.log.Warn("collector export queue directory holds queues of destinations that are no longer configured", "count", orphans)
		}
	}
	return nil
}

func newDestination(setting config.Destination, allowExternal bool, signal, index int) (*destination, error) {
	if setting.Protocol == "loki_push" && signal != signalLogs {
		return nil, fmt.Errorf("%s supports loki_push for logs only", settingName(signal, index, "PROTOCOL"))
	}
	httpClient, headers, err := newHTTPClient(setting, allowExternal, signal, index)
	if err != nil {
		return nil, err
	}
	labels, err := readExternalLabels(setting.ExternalLabelsPath, signal, index)
	if err != nil {
		return nil, err
	}
	target := &destination{signal: signal, index: index, configuration: setting, http: httpClient, headers: headers,
		policy: newRetryPolicy(setting, signal), loki: setting.Protocol == "loki_push", externalLabels: labels,
		metrics: newEndpointMetrics()}
	senders := max(1, setting.Senders)
	capacity := setting.QueueMaxSize
	if capacity <= 0 {
		capacity = 10 << 20
		if signal != signalLogs {
			capacity = 4 << 20
		}
	}
	items := setting.QueueMaxItems
	if items <= 0 {
		items = defaultQueueMaxItems
	}
	shardCapacity, shardItems := capacity/senders, max(1, items/senders)
	target.fragmentLimit = min(shardCapacity-recordOverhead, maxDiskRecordBytes)
	if target.fragmentLimit < 1<<10 {
		return nil, fmt.Errorf("%s divided by the senders is too small", settingName(signal, index, "QUEUE_MAX_SIZE"))
	}
	if signal == signalLogs {
		batch := setting.BatchSize
		if batch <= 0 {
			batch = 1 << 20
		}
		if target.loki {
			// The request envelope counts toward BATCH_SIZE too.
			batch -= lokiEnvelopeSize
		}
		target.fragmentLimit = min(target.fragmentLimit, batch)
		target.batchLimit, target.batchWait = batch, setting.BatchWait
	}
	for number := range senders {
		target.shards = append(target.shards, &shard{owner: target, number: number, capacity: shardCapacity,
			maxItems: shardItems, notify: make(chan struct{}, 1)})
	}
	return target, nil
}

// memoryNeed is the most memory the destination can hold: its memory queue, or the batches that
// its workers read from disk, plus one compressed copy of every request being sent.
func (target *destination) memoryNeed() int {
	request := max(target.fragmentLimit, target.batchLimit)
	if target.loki {
		request += lokiEnvelopeSize
	}
	perWorker := request
	// Disk log workers can hold loaded fragments alongside the assembled request.
	if target.persistent() && target.batchLimit > 0 {
		perWorker += target.batchLimit
	}
	if target.configuration.Compression == "gzip" {
		perWorker += request
	}
	need := len(target.shards) * perWorker
	if !target.persistent() {
		need += len(target.shards) * target.shards[0].capacity
	}
	return need
}

// SetSelfMetrics connects the exporter to the collector's local registry.
func (exporter *Exporter) SetSelfMetrics(registry *selfmetrics.Registry) {
	exporter.registry.Store(registry)
	for _, targets := range exporter.destinations {
		for _, target := range targets {
			exporter.setQueueMetric(target)
		}
	}
}

// Close stops admission, lets the workers send what is queued for up to the drain timeout, then
// cancels the requests still running. Records of a disk queue that were not acknowledged stay on
// disk for the next start; what remains in memory is counted as dropped.
func (exporter *Exporter) Close() {
	exporter.closeOnce.Do(func() {
		timer := time.NewTimer(exporter.drainTimeout)
		defer timer.Stop()
		close(exporter.stop)
		if exporter.drainTimeout == 0 {
			exporter.cancelHard()
		}
		go exporter.finishClose()
		select {
		case <-exporter.done:
		case <-timer.C:
			exporter.cancelHard()
		}
	})
}

// finishClose is the sole cleanup goroutine. Filesystem calls may outlive the deadline.
// Keep ownership of the queues until all admissions and workers have actually stopped.
func (exporter *Exporter) finishClose() {
	defer close(exporter.done)
	exporter.admission.Lock()
	close(exporter.drain)
	exporter.admission.Unlock()
	exporter.workers.Wait()
	exporter.cancelHard()
	for _, targets := range exporter.destinations {
		for _, target := range targets {
			for _, current := range target.shards {
				current.abandon(exporter)
			}
			exporter.setQueueMetric(target)
			target.http.CloseIdleConnections()
		}
	}
	exporter.releaseLocks()
}

func (exporter *Exporter) releaseLocks() {
	for _, lock := range exporter.locks {
		lock.release()
	}
	exporter.locks = nil
}

// SubmitLogs admits logs to every log destination. It returns nil once each destination owns
// them (written and synced to disk when the destination has a disk queue), blocks while a queue
// is full (unless its QUEUE_BLOCK_ON_OVERFLOW is false: then that destination drops them and
// counts it), returns ctx.Err() when the context ends first and ErrClosed after Close. Records
// too large for any request are dropped and counted, not returned as an error.
func (exporter *Exporter) SubmitLogs(ctx context.Context, value otlp.LogsRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(exporter.destinations[signalLogs]) == 0 {
		return nil
	}
	groups := groupLogs(value)
	return exporter.admit(ctx, exporter.destinations[signalLogs], true, func(target *destination) ([]planned, int) { return target.logFragments(groups) })
}

// SubmitTraces is SubmitLogs for traces.
func (exporter *Exporter) SubmitTraces(ctx context.Context, value otlp.TracesRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return exporter.admitTraces(ctx, value, true)
}

// OfferLogs queues logs without waiting for space: a full queue drops them and counts it.
func (exporter *Exporter) OfferLogs(value otlp.LogsRequest) {
	if len(exporter.destinations[signalLogs]) == 0 {
		return
	}
	groups := groupLogs(value)
	_ = exporter.admit(context.Background(), exporter.destinations[signalLogs], false, func(target *destination) ([]planned, int) { return target.logFragments(groups) })
}

// OfferTraces queues traces without waiting for space: a full queue drops them and counts it.
func (exporter *Exporter) OfferTraces(value otlp.TracesRequest) {
	_ = exporter.admitTraces(context.Background(), value, false)
}

func (exporter *Exporter) admitTraces(ctx context.Context, value otlp.TracesRequest, blocking bool) error {
	targets := exporter.destinations[signalTraces]
	if len(targets) == 0 {
		return nil
	}
	return exporter.admit(ctx, targets, blocking, func(target *destination) ([]planned, int) {
		fragments, tooLarge, repaired := target.traceFragments(value)
		if registry := exporter.registry.Load(); registry != nil && target == targets[0] && repaired > 0 {
			registry.Add("trace_spans_repaired_total", uint64(repaired), selfmetrics.Label{Name: "reason", Value: "invalid_parent"})
		}
		return fragments, tooLarge
	})
}

// OfferMetrics queues metrics without waiting for space.
func (exporter *Exporter) OfferMetrics(value []telemetry.MetricSample) {
	exporter.OfferMetricsAndWorkloads(value, nil)
}

// OfferMetricsAndWorkloads keeps the series of a pod or workload together.
func (exporter *Exporter) OfferMetricsAndWorkloads(samples []telemetry.MetricSample, workloads []telemetry.WorkloadMetric) {
	if len(exporter.destinations[signalMetrics]) == 0 {
		return
	}
	// Counted here and not when the request is sent: a dropped request loses no CPU time.
	exporter.cpuMu.Lock()
	cpu := exporter.cpu.update(samples)
	exporter.cpuMu.Unlock()
	exporter.offerResources(samples, cpu, workloads)
}

// OfferWorkloads queues workload replica metrics for the metrics destination.
func (exporter *Exporter) OfferWorkloads(value []telemetry.WorkloadMetric) {
	if len(value) > 0 {
		exporter.offerResources(nil, nil, value)
	}
}

// metricTargets groups destinations that can share the same encoded requests.
func (exporter *Exporter) metricTargets() map[int][]*destination {
	groups := make(map[int][]*destination)
	for _, target := range exporter.destinations[signalMetrics] {
		count := len(target.shards)
		groups[count] = append(groups[count], target)
	}
	return groups
}

// offerMetricBody queues one request on the same sender at each compatible destination.
func (exporter *Exporter) offerMetricBody(targets []*destination, shardIndex int, body []byte, count int) {
	if len(body) == 0 {
		return
	}
	_ = exporter.admit(context.Background(), targets, false, func(target *destination) ([]planned, int) {
		if len(body) > target.fragmentLimit {
			return nil, count
		}
		return []planned{{shardIndex, &fragment{body: body, size: len(body), count: count, streams: 1}}}, 0
	})
}

// admit hands the fragments of one request to every destination of the signal.
func (exporter *Exporter) admit(ctx context.Context, targets []*destination, blocking bool, build func(*destination) ([]planned, int)) error {
	// Only shutdown takes the exclusive lock. A late call must not wait behind
	// an outstanding disk operation once Close has returned.
	closed := !exporter.admission.TryRLock()
	if !closed {
		defer exporter.admission.RUnlock()
	}
	select {
	case <-exporter.stop:
		closed = true
	default:
	}
	plans := make([][]planned, len(targets))
	for index, target := range targets {
		var tooLarge int
		plans[index], tooLarge = build(target)
		if closed {
			exporter.drop(target, reasonClosed, countOf(plans[index])+tooLarge, sizeOf(plans[index]), 0)
			continue
		}
		exporter.drop(target, reasonBatchTooLarge, tooLarge, 0, 0)
	}
	if closed {
		if blocking {
			return ErrClosed
		}
		return nil
	}
	for index, target := range targets {
		if target.persistent() {
			for _, item := range plans[index] {
				item.fragment.physical = item.fragment.size + recordOverhead
			}
		} else {
			for _, item := range plans[index] {
				item.fragment.physical = item.fragment.size
			}
		}
	}
	// Capacity reservation is atomic for fitting blocking destinations. Commits are
	// sequential, so cancellation or a storage error can still leave partial delivery.
	reserved := make([]bool, len(targets))
	if blocking {
		started := time.Now()
		var waiting []int
		for index, target := range targets {
			if target.configuration.QueueBlockOnOverflow && fits(target, plans[index]) {
				waiting = append(waiting, index)
			}
		}
		for len(waiting) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			wait := exporter.reserveAll(targets, plans, waiting)
			if wait == nil {
				for _, index := range waiting {
					reserved[index] = true
				}
				break
			}
			select {
			case <-ctx.Done():
				exporter.recordBlocked(targets, waiting, started)
				return ctx.Err()
			case <-exporter.stop:
				exporter.recordBlocked(targets, waiting, started)
				return ErrClosed
			case <-wait:
			}
		}
		exporter.recordBlocked(targets, waiting, started)
	}
	// handed counts, per destination, the fragments given to commit, which releases the
	// reservation of a fragment it cannot store. On an early return the reservations of every
	// fragment not yet handed over are released here, whichever destination they belong to.
	handed := make([]int, len(targets))
	defer func() {
		for index, target := range targets {
			if reserved[index] {
				for _, rest := range plans[index][handed[index]:] {
					target.shards[rest.shard].unreserve(exporter, rest.fragment)
				}
			}
		}
	}()
	for index, target := range targets {
		waitForSpace := blocking && target.configuration.QueueBlockOnOverflow
		for position, item := range plans[index] {
			current := target.shards[item.shard]
			if !reserved[index] {
				if err := exporter.reserveOne(ctx, current, item.fragment, waitForSpace); err != nil {
					if errors.Is(err, errQueueFull) {
						exporter.drop(target, reasonQueueFull, item.fragment.count, item.fragment.size, 0)
						continue
					}
					return err
				}
			}
			handed[index] = position + 1
			if err := exporter.commit(ctx, current, item.fragment, blocking); err != nil {
				if errors.Is(err, errStorage) {
					exporter.drop(target, reasonQueueWriteFailed, item.fragment.count, item.fragment.size, 0)
					continue
				}
				return err
			}
		}
	}
	return nil
}

var errQueueFull = errors.New("queue full")

func countOf(plans []planned) int {
	total := 0
	for _, item := range plans {
		total += item.fragment.count
	}
	return total
}

func sizeOf(plans []planned) int {
	total := 0
	for _, item := range plans {
		total += item.fragment.size
	}
	return total
}

// fits reports whether all fragments of a request can be in their shards at the same time.
func fits(target *destination, plans []planned) bool {
	bytes := make([]int, len(target.shards))
	items := make([]int, len(target.shards))
	for _, item := range plans {
		bytes[item.shard] += item.fragment.physical
		items[item.shard]++
	}
	for index, current := range target.shards {
		if bytes[index] > current.capacity || items[index] > current.maxItems {
			return false
		}
	}
	return true
}

// reserveAll returns nil on success or the notification to wait for on failure.
func (exporter *Exporter) reserveAll(targets []*destination, plans [][]planned, waiting []int) <-chan struct{} {
	// No other reservation may observe temporary charges that roll back silently.
	// Workers release the shard mutex before notifying capacity waiters.
	exporter.capacityMu.Lock()
	defer exporter.capacityMu.Unlock()
	for _, index := range waiting {
		for position, item := range plans[index] {
			if targets[index].shards[item.shard].reserve(item.fragment) {
				continue
			}
			// Roll back the visited prefix without allocating a second list of fragments.
			for _, previous := range waiting {
				prefix := plans[previous]
				if previous == index {
					prefix = prefix[:position]
				}
				for _, reserved := range prefix {
					targets[previous].shards[reserved.shard].unreserve(nil, reserved.fragment)
				}
				if previous == index {
					break
				}
			}
			return exporter.capacity
		}
	}
	return nil
}

func (exporter *Exporter) reserveOne(ctx context.Context, current *shard, item *fragment, wait bool) error {
	started := time.Now()
	defer func() {
		if waited := time.Since(started); waited > time.Millisecond {
			current.owner.metrics.blockedFor(waited)
		}
	}()
	for {
		exporter.capacityMu.Lock()
		changed := exporter.capacity
		reserved := current.reserve(item)
		exporter.capacityMu.Unlock()
		if reserved {
			return nil
		}
		if !wait || item.physical > current.capacity {
			return errQueueFull
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exporter.stop:
			return ErrClosed
		case <-changed:
		}
	}
}

func (exporter *Exporter) recordBlocked(targets []*destination, waiting []int, started time.Time) {
	if waited := time.Since(started); waited > time.Millisecond {
		for _, index := range waiting {
			targets[index].metrics.blockedFor(waited)
		}
	}
}

// commit stores a reserved fragment in its shard. A disk write that fails is retried with
// Alloy's WAL backoff (50ms to 30s) while a blocking caller waits; an offer drops it after one attempt.
// The admission time is taken here, after any wait for space or for the disk, so that the time a
// caller was blocked never counts toward WAL_MAX_SEGMENT_AGE or BATCH_WAIT.
func (exporter *Exporter) commit(ctx context.Context, current *shard, item *fragment, blocking bool) error {
	if err := ctx.Err(); err != nil {
		current.unreserve(exporter, item)
		return err
	}
	target := current.owner
	item.admitted = time.Now()
	if current.disk != nil {
		delay := minimumStorageBackoff
		for {
			item.admitted = time.Now()
			err := current.disk.append(item)
			if err == nil {
				target.metrics.add(&target.metrics.recordsWritten, 1)
				item.body = nil // the disk holds it now
				break
			}
			target.metrics.add(&target.metrics.writeFailures, 1)
			exporter.warn(target, "collector export queue write failed", 0, item.count, reasonQueueWriteFailed)
			if !blocking {
				current.unreserve(exporter, item)
				return errStorage
			}
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				current.unreserve(exporter, item)
				return ctx.Err()
			case <-exporter.stop:
				timer.Stop()
				current.unreserve(exporter, item)
				return ErrClosed
			case <-timer.C:
			}
			delay = min(delay*2, maximumStorageBackoff)
		}
	}
	current.push(item)
	exporter.setQueueMetric(target)
	return nil
}

func (exporter *Exporter) capacityReleased() {
	exporter.capacityMu.Lock()
	close(exporter.capacity)
	exporter.capacity = make(chan struct{})
	exporter.capacityMu.Unlock()
}

func (exporter *Exporter) draining() bool {
	select {
	case <-exporter.drain:
		return true
	default:
		return false
	}
}

func (exporter *Exporter) labels(target *destination) []selfmetrics.Label {
	return []selfmetrics.Label{{Name: "signal", Value: signalName(target.signal)}, {Name: "destination", Value: "export"}, {Name: "endpoint", Value: strconv.Itoa(target.index)}}
}

func (exporter *Exporter) setQueueMetric(target *destination) {
	registry := exporter.registry.Load()
	if registry == nil {
		return
	}
	queued := 0
	for _, current := range target.shards {
		current.mu.Lock()
		queued += len(current.pending) + len(current.inflight)
		current.mu.Unlock()
	}
	registry.Set("queue_items", float64(queued), exporter.labels(target)...)
}

// drop counts records that will not be delivered, in the delivery metrics and the self metrics.
func (exporter *Exporter) drop(target *destination, reason string, count, size, status int) {
	if count <= 0 {
		return
	}
	target.metrics.dropped(reason, count, size)
	if registry := exporter.registry.Load(); registry != nil {
		registry.Add("items_dropped_total", uint64(count), append(exporter.labels(target), selfmetrics.Label{Name: "reason", Value: selfMetricReason(reason)})...) // #nosec G115 -- positive
	}
	exporter.warn(target, "collector export dropped", status, count, reason)
}

// selfMetricReason maps a drop reason to the fixed vocabulary of the self-metrics registry.
func selfMetricReason(reason string) string {
	switch reason {
	case reasonQueueFull:
		return "queue_full"
	case reasonClosed:
		return "closed"
	case reasonShutdownTimeout:
		return "canceled"
	case reasonBatchTooLarge, reasonRateLimited, reasonIngesterError, reasonPartialRejection:
		return "rejected"
	}
	return "request_failed"
}

// warn logs at most once per interval and destination, with counts and fixed words only.
func (exporter *Exporter) warn(target *destination, message string, status, count int, reason string) {
	now := time.Now().UnixNano()
	last := target.lastWarning.Load()
	if now-last < int64(warningInterval) || !target.lastWarning.CompareAndSwap(last, now) {
		return
	}
	attributes := []any{"signal", signalName(target.signal), "endpoint", target.index, "count", count, "reason", reason}
	if status > 0 {
		attributes = append(attributes, "status", status)
	}
	exporter.log.Warn(message, attributes...)
}

func signalName(signal int) string {
	switch signal {
	case signalLogs:
		return "logs"
	case signalTraces:
		return "traces"
	}
	return "metrics"
}
