// Package collector samples the allowed namespaces every interval and delivers the batches.
package collector

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const maxNamesLogged = 20

// Reader is the read side of the Kubernetes API.
type Reader interface {
	Read(context.Context) (kube.Snapshot, error)
}

// Loop owns one collector's state. It is not safe for concurrent use.
type Loop struct {
	cluster        string
	reader         Reader
	transport      delivery.Transport
	builder        *telemetry.Builder
	buffer         *delivery.Buffer
	seen           *seenEvents
	pods           *inventory.Inventory
	forbidden      []string
	log            *slog.Logger
	now            func() time.Time
	exporter       export.Sink
	resources      *ResourceWatch
	standalone     bool
	metricsEnabled bool
	cycleCompleted func(succeeded bool)
	selfMetrics    *selfmetrics.Registry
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
	}
}

// AllowMetrics controls whether this loop sends metric samples.
func (loop *Loop) AllowMetrics(enabled bool) { loop.metricsEnabled = enabled }

// SetCycleCompleted installs the callback that health checks use. It runs after every finished cycle
// and says whether the cycle succeeded.
func (loop *Loop) SetCycleCompleted(callback func(succeeded bool)) { loop.cycleCompleted = callback }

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

// Cycle reads the cluster once, queues its batches and sends everything queued, oldest first.
func (loop *Loop) Cycle(cycleContext context.Context) (Report, error) {
	now := loop.now()
	state, err := loop.reader.Read(cycleContext)
	if err != nil {
		return Report{}, err
	}
	loop.reportForbidden(state.Forbidden)
	loop.pods.Set(inventoryOf(loop.cluster, state))
	samples, statuses, skipped := observe(loop.cluster, state, now)
	if !loop.metricsEnabled {
		samples = nil
	}
	if loop.exporter != nil && loop.metricsEnabled {
		workloads := make([]telemetry.WorkloadMetric, 0, len(state.Workloads))
		for _, workload := range state.Workloads {
			desired, available := workload.Replicas()
			workloads = append(workloads, telemetry.WorkloadMetric{
				Namespace: workload.Namespace, Name: workload.Name, Cluster: loop.cluster,
				ServiceName: workload.Name, Kind: workload.Kind, Desired: desired, Available: available,
			})
		}
		if metricBatchSink, ok := loop.exporter.(interface {
			OfferMetricsAndWorkloads([]telemetry.MetricSample, []telemetry.WorkloadMetric)
		}); ok {
			metricBatchSink.OfferMetricsAndWorkloads(samples, workloads)
		} else {
			loop.exporter.OfferMetrics(samples)
		}
	}
	if loop.standalone {
		return Report{Pods: len(state.Pods), Skipped: skipped + state.Skipped,
			Forbidden: len(state.Forbidden), MetricsEnabled: loop.metricsEnabled,
			MetricsAvailable: loop.metricsEnabled && len(state.MetricsIn) > 0}, nil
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
	for _, batch := range batches {
		if err := loop.buffer.Append(batch); err != nil {
			return Report{}, err
		}
	}
	delivered, err := loop.flush(cycleContext)
	if dropped := loop.buffer.TakeDropped(); dropped > 0 {
		loop.log.Warn("telemetry dropped after the buffer limit", "batches", dropped)
		if loop.selfMetrics != nil {
			loop.selfMetrics.Add("items_dropped_total", uint64(dropped),
				selfmetrics.Label{Name: "destination", Value: "central"},
				selfmetrics.Label{Name: "reason", Value: "queue_full"})
		}
	}
	if loop.selfMetrics != nil {
		loop.selfMetrics.Set("queue_items", float64(loop.buffer.Len()),
			selfmetrics.Label{Name: "destination", Value: "central"})
	}
	return Report{
		Pods: len(state.Pods), Batches: len(batches), Delivered: delivered, Buffered: loop.buffer.Len(),
		Skipped: skipped + state.Skipped, Forbidden: len(state.Forbidden),
		MetricsEnabled: loop.metricsEnabled, MetricsAvailable: loop.metricsEnabled && len(state.MetricsIn) > 0,
	}, err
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

func (loop *Loop) flush(cycleContext context.Context) (int, error) {
	delivered := 0
	loop.buffer.Expire()
	for loop.buffer.Len() > 0 {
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
