// Package collector samples the allowed namespaces every interval and delivers the batches.
package collector

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/metricpoint"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	maxNamesLogged = 20
	// maxPendingBatches bounds the batches waiting for the central sender to take them into its
	// buffer. Past it the oldest is dropped and counted.
	maxPendingBatches = 64
)

// Reader is the read side of the Kubernetes API.
type Reader interface {
	Read(context.Context) (kube.Snapshot, error)
}

// pointSink is an export that takes the state and usage metrics as points. The collector uses it
// when the export has it, and the cleaned samples and workloads otherwise.
type pointSink interface {
	OfferPoints([]metricpoint.Point)
}

// Loop owns one collector's state. Cycle is not safe for concurrent use; Publish and RunDelivery
// may run together with it.
type Loop struct {
	cluster          string
	reader           Reader
	transport        delivery.Transport
	builder          *telemetry.Builder
	buffer           *delivery.Buffer
	seen             *seenEvents
	pods             *inventory.Inventory
	forbidden        []string
	log              *slog.Logger
	now              func() time.Time
	exporter         export.Sink
	resources        *ResourceWatch
	standalone       bool
	metricsEnabled   bool
	stateEnabled     bool
	cpu              *cpuEstimator
	cycleCompleted   func(succeeded bool)
	selfMetrics      *selfmetrics.Registry
	publishedByWatch atomic.Bool
	// Separate delivery keeps compression and network waits off the sampling worker.
	pending *pendingQueue
}

// SetExporter adds the optional destination after samples have been cleaned.
func (loop *Loop) SetExporter(exporter export.Sink) {
	loop.exporter = exporter
}

// SetSelfMetrics connects the loop to the local metrics registry.
func (loop *Loop) SetSelfMetrics(registry *selfmetrics.Registry) { loop.selfMetrics = registry }

// NewLoop remembers at most maxSeenEvents forwarded events, and shares the pods of each cycle in pods.
// resources is nil when they are not collected.
func NewLoop(
	cluster string, reader Reader, transport delivery.Transport, builder *telemetry.Builder,
	buffer *delivery.Buffer, maxSeenEvents int, pods *inventory.Inventory, log *slog.Logger,
	resources *ResourceWatch,
) *Loop {
	return &Loop{
		cluster:        cluster,
		reader:         reader,
		transport:      transport,
		builder:        builder,
		buffer:         buffer,
		seen:           newSeenEvents(maxSeenEvents),
		pods:           pods,
		log:            log,
		now:            func() time.Time { return time.Now().UTC() },
		resources:      resources,
		standalone:     delivery.IsStandalone(transport),
		metricsEnabled: true,
		stateEnabled:   true,
		cpu:            newCPUEstimator(),
	}
}

// AllowMetrics controls whether this loop sends metric samples.
func (loop *Loop) AllowMetrics(enabled bool) { loop.metricsEnabled = enabled }

// AllowStateMetrics controls whether the object-state families are offered to an export that takes
// points. Usage is controlled by what the reader measures.
func (loop *Loop) AllowStateMetrics(enabled bool) { loop.stateEnabled = enabled }

// SetCycleCompleted installs the callback that health checks use. It runs after every finished cycle
// and says whether the cycle succeeded.
func (loop *Loop) SetCycleCompleted(callback func(succeeded bool)) { loop.cycleCompleted = callback }

// Publish shares the pods that discovery published with logs and traces, as soon as they change and
// whatever the sampling interval. Once it has been called, Cycle leaves the inventory to it.
func (loop *Loop) Publish(state kube.Snapshot) {
	loop.publishedByWatch.Store(true)
	loop.pods.SetFresh(inventoryOf(loop.cluster, state), state.FreshUntil)
}

// UsePublishedInventory tells Cycle that Publish keeps the inventory.
func (loop *Loop) UsePublishedInventory() { loop.publishedByWatch.Store(true) }

// Report counts what one cycle did. Only counts are logged: never names, messages or tokens.
type Report struct {
	Pods, Batches, Delivered, Buffered, Skipped, Forbidden int
	MetricsAvailable, MetricsEnabled                       bool
}

// Run collects every interval until cycleContext is done. A failed cycle is retried at the next interval.
func (loop *Loop) Run(cycleContext context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for cycleContext.Err() == nil {
		started := time.Now()
		report, err := loop.Cycle(cycleContext)
		if loop.selfMetrics != nil {
			loop.selfMetrics.Set("cycle_duration_seconds", time.Since(started).Seconds())
			loop.selfMetrics.Set("collection_duration_seconds", time.Since(started).Seconds())
			result := "success"
			if err != nil {
				result = "failure"
			}
			loop.selfMetrics.Add("cycles_total", 1, selfmetrics.Label{Name: "result", Value: result})
		}
		switch {
		case cycleContext.Err() != nil:
			return
		case err != nil: // kube.Error and the encoders' errors hold no cluster text
			loop.log.Warn("collector cycle failed", "error", err.Error())
			if loop.cycleCompleted != nil {
				loop.cycleCompleted(false)
			}
		default:
			if loop.cycleCompleted != nil {
				loop.cycleCompleted(true)
			}
			if loop.standalone {
				loop.log.Info("collector cycle", "pods", report.Pods, "skipped", report.Skipped,
					"forbidden_namespaces", report.Forbidden, "metrics", report.MetricsState())
			} else {
				loop.log.Info("collector cycle", "pods", report.Pods, "batches", report.Batches,
					"delivered", report.Delivered, "buffered", report.Buffered,
					"skipped", report.Skipped, "forbidden_namespaces", report.Forbidden, "metrics", report.MetricsState())
			}
		}
		select {
		case <-cycleContext.Done():
		case <-ticker.C:
		}
	}
}

// Cycle reads the cluster once and queues its batches. Without RunDelivery it also sends
// everything queued, oldest first; with it, the central sender does, and a slow central instance
// delays neither this cycle nor discovery.
func (loop *Loop) Cycle(cycleContext context.Context) (Report, error) {
	now := loop.now()
	state, err := loop.reader.Read(cycleContext)
	if err != nil {
		return Report{}, err
	}
	loop.reportForbidden(state.Forbidden)
	if !loop.publishedByWatch.Load() {
		loop.pods.SetFresh(inventoryOf(loop.cluster, state), state.FreshUntil)
	}
	_, takesPoints := loop.exporter.(pointSink)
	keepMeasured := loop.exporter != nil && loop.metricsEnabled && !takesPoints
	samples, measured, statuses, skipped := observe(loop.cluster, state, now, keepMeasured)
	if !loop.metricsEnabled {
		samples = nil
	}
	if loop.exporter != nil && loop.metricsEnabled {
		loop.offerMetrics(state, measured, len(samples)-len(measured), now)
	}
	report := Report{
		Pods: len(state.Pods), Skipped: skipped + state.Skipped, Forbidden: len(state.Forbidden),
		MetricsEnabled: loop.metricsEnabled, MetricsAvailable: loop.metricsEnabled && len(state.MetricsIn) > 0,
	}
	if loop.standalone {
		return report, nil
	}
	events := newEvents(loop.cluster, state.Events, state.Pods, state.Owners, loop.seen, now)
	var resources []telemetry.ResourceStatus
	if loop.resources != nil {
		resources = loop.resources.take()
	}
	batches, err := loop.builder.Build(samples, statuses, events, resources)
	if err != nil {
		return Report{}, err
	}
	report.Batches = len(batches)
	if loop.pending != nil {
		for _, batch := range batches {
			loop.enqueue(batch)
		}
		report.Buffered = loop.pending.length()
		return report, nil
	}
	for _, batch := range batches {
		if err := loop.buffer.Append(batch); err != nil {
			return Report{}, err
		}
	}
	report.Delivered, err = loop.flush(cycleContext)
	loop.reportBuffer()
	report.Buffered = loop.buffer.Len()
	return report, err
}

// offerMetrics gives the export the points when it takes them, and otherwise the samples that have
// a measurement and the workloads. A container without usage is never sent as 0 bytes and 0 CPU.
func (loop *Loop) offerMetrics(state kube.Snapshot, measured []telemetry.MetricSample, missing int, now time.Time) {
	if !loop.stateEnabled {
		state.States = nil
		state.SkipPodState = true
	}
	if sink, ok := loop.exporter.(pointSink); ok {
		result, dropped, missing := statePoints(loop.cluster, state, now, loop.cpu)
		loop.count("usage_missing_total", missing, selfmetrics.Label{Name: "reason", Value: "absent"})
		loop.count("metric_points_dropped_total", dropped, selfmetrics.Label{Name: "reason", Value: "capacity"})
		sink.OfferPoints(result)
		return
	}
	loop.count("usage_missing_total", missing, selfmetrics.Label{Name: "reason", Value: "absent"})
	workloads := make([]telemetry.WorkloadMetric, 0, len(state.States))
	for _, object := range state.States {
		var available int64
		switch object.Kind {
		case "deployments":
			available = object.Status.AvailableReplicas
		case "statefulsets":
			// The export writes this value as kube_statefulset_status_replicas_ready: it must be
			// readyReplicas, which differs from availableReplicas under minReadySeconds.
			available = object.Status.ReadyReplicas
		default:
			continue
		}
		workloads = append(workloads, telemetry.WorkloadMetric{
			Namespace: object.Metadata.Namespace, Name: object.Metadata.Name, Cluster: loop.cluster,
			ServiceName: object.Metadata.Name, Kind: object.Kind, Desired: object.DesiredReplicas(), Available: available,
		})
	}
	if metricBatchSink, ok := loop.exporter.(interface {
		OfferMetricsAndWorkloads([]telemetry.MetricSample, []telemetry.WorkloadMetric)
	}); ok {
		metricBatchSink.OfferMetricsAndWorkloads(measured, workloads)
	} else {
		loop.exporter.OfferMetrics(measured)
	}
}

func (loop *Loop) count(name string, amount int, labels ...selfmetrics.Label) {
	if loop.selfMetrics != nil && amount > 0 {
		loop.selfMetrics.Add(name, uint64(amount), labels...)
	}
}

func (report Report) MetricsState() string {
	if !report.MetricsEnabled {
		return "off"
	}
	if !report.MetricsAvailable {
		return "unavailable"
	}
	return "available"
}

// reportForbidden names the namespaces without permission, once per change. The names are the ones
// the operator wrote in COLLECTOR_KUBERNETES_NAMESPACES, not text from the cluster.
func (loop *Loop) reportForbidden(forbidden []string) {
	if slices.Equal(forbidden, loop.forbidden) {
		return
	}
	loop.forbidden = forbidden
	if len(forbidden) == 0 {
		loop.log.Info("every configured namespace can be read")
		return
	}
	shown := forbidden[:min(len(forbidden), maxNamesLogged)]
	loop.log.Warn("namespaces skipped: the service account may not list their pods and workloads",
		"count", len(forbidden), "namespaces", strings.Join(shown, ","))
}

type pendingBatch struct {
	body  []byte
	since time.Time
}

// pendingQueue makes eviction and admission atomic with respect to the sender.
// Only the sender compresses batches, always outside the lock.
type pendingQueue struct {
	mutex       sync.Mutex
	batches     [maxPendingBatches]pendingBatch
	head, count int
	ready       chan struct{}
}

func (queue *pendingQueue) length() int {
	queue.mutex.Lock()
	defer queue.mutex.Unlock()
	return queue.count
}

func (loop *Loop) enqueue(body []byte) {
	queue := loop.pending
	queue.mutex.Lock()
	full := queue.count == len(queue.batches)
	tail := (queue.head + queue.count) % len(queue.batches)
	queue.batches[tail] = pendingBatch{body: body, since: time.Now()}
	if full {
		queue.head = (queue.head + 1) % len(queue.batches)
	} else {
		queue.count++
	}
	// A bounded drain may finish with more batches waiting.
	select {
	case queue.ready <- struct{}{}:
	default:
	}
	queue.mutex.Unlock()
	if full {
		loop.dropped(1)
	}
}

func (queue *pendingQueue) pop() (pendingBatch, bool) {
	queue.mutex.Lock()
	defer queue.mutex.Unlock()
	if queue.count == 0 {
		return pendingBatch{}, false
	}
	batch := queue.batches[queue.head]
	queue.batches[queue.head] = pendingBatch{}
	queue.head = (queue.head + 1) % len(queue.batches)
	queue.count--
	if queue.count == 0 {
		// Consume any notification that arrived while the sender was draining.
		select {
		case <-queue.ready:
		default:
		}
	}
	return batch, true
}

// EnableSeparateDelivery makes Cycle queue its batches for RunDelivery instead of sending them.
// Call it before the first Cycle and run RunDelivery.
func (loop *Loop) EnableSeparateDelivery() {
	loop.pending = &pendingQueue{ready: make(chan struct{}, 1)}
}

// RunDelivery is the central sender: it takes the queued batches into the buffer and sends them,
// at once when there are new ones and every retryInterval while some wait. It owns the buffer.
func (loop *Loop) RunDelivery(deliveryContext context.Context, retryInterval time.Duration) {
	ticker := time.NewTicker(retryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-deliveryContext.Done():
			return
		case <-loop.pending.ready:
		case <-ticker.C:
		}
		for range maxPendingBatches {
			batch, ok := loop.pending.pop()
			if !ok {
				break
			}
			loop.take(batch)
		}
		if _, err := loop.flush(deliveryContext); err != nil && deliveryContext.Err() == nil {
			loop.log.Warn("telemetry batch unreadable", "error", err.Error())
		}
		loop.reportBuffer()
	}
}

func (loop *Loop) take(batch pendingBatch) {
	if err := loop.buffer.AppendAt(batch.body, batch.since); err != nil {
		loop.log.Warn("telemetry batch not buffered", "error", err.Error())
		loop.dropped(1)
	}
}

func (loop *Loop) dropped(batches int) {
	if loop.selfMetrics != nil {
		loop.selfMetrics.Add("items_dropped_total", uint64(batches),
			selfmetrics.Label{Name: "destination", Value: "central"},
			selfmetrics.Label{Name: "reason", Value: "queue_full"})
	}
}

func (loop *Loop) reportBuffer() {
	if dropped := loop.buffer.TakeDropped(); dropped > 0 {
		loop.log.Warn("telemetry dropped after the buffer limit", "batches", dropped)
		loop.dropped(dropped)
	}
	if loop.selfMetrics != nil {
		loop.selfMetrics.Set("queue_items", float64(loop.buffer.Len()),
			selfmetrics.Label{Name: "destination", Value: "central"})
	}
}

func (loop *Loop) flush(cycleContext context.Context) (int, error) {
	delivered := 0
	for {
		loop.buffer.Expire()
		if loop.buffer.Len() == 0 {
			break
		}
		body, err := loop.buffer.Front()
		if err != nil {
			loop.buffer.Pop() // unreadable: never let it block the ones behind
			return delivered, err
		}
		result, reason := loop.transport.Send(cycleContext, body)
		switch result {
		case delivery.Retry:
			loop.log.Warn("telemetry delivery postponed", "reason", reason)
			return delivered, nil
		case delivery.Rejected: // refused for good: go on with the rest
			loop.log.Warn("telemetry batch rejected", "reason", reason)
			if loop.selfMetrics != nil {
				loop.selfMetrics.Add("items_dropped_total", 1, selfmetrics.Label{Name: "signal", Value: "resources"}, selfmetrics.Label{Name: "destination", Value: "central"}, selfmetrics.Label{Name: "reason", Value: "rejected"})
			}
		case delivery.Delivered:
			delivered++
			if loop.selfMetrics != nil {
				loop.selfMetrics.Add("items_sent_total", 1, selfmetrics.Label{Name: "signal", Value: "resources"}, selfmetrics.Label{Name: "destination", Value: "central"})
				loop.selfMetrics.SetTimestamp("last_success_timestamp_seconds", time.Now(), selfmetrics.Label{Name: "signal", Value: "resources"}, selfmetrics.Label{Name: "destination", Value: "central"})
			}
		}
		loop.buffer.Pop()
	}
	return delivered, nil
}
