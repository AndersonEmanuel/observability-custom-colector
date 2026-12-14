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
}

// SetExporter adds the optional destination after samples have been cleaned.
func (l *Loop) SetExporter(exporter export.Sink) {
	l.exporter = exporter
}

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
func (l *Loop) AllowMetrics(enabled bool) { l.metricsEnabled = enabled }

// Report counts what one cycle did. Only counts are logged: never names, messages or tokens.
type Report struct {
	Pods, Batches, Delivered, Buffered, Skipped, Forbidden int
	MetricsAvailable, MetricsEnabled                       bool
}

// Run collects every interval until ctx is done. A failed cycle is retried at the next interval.
func (l *Loop) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		report, err := l.Cycle(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil: // kube.Error and the encoders' errors hold no cluster text
			l.log.Warn("collector cycle failed", "error", err.Error())
		default:
			if l.standalone {
				l.log.Info("collector cycle", "pods", report.Pods, "skipped", report.Skipped,
					"forbidden_namespaces", report.Forbidden, "metrics", report.MetricsState())
			} else {
				l.log.Info("collector cycle", "pods", report.Pods, "batches", report.Batches,
					"delivered", report.Delivered, "buffered", report.Buffered,
					"skipped", report.Skipped, "forbidden_namespaces", report.Forbidden, "metrics", report.MetricsState())
			}
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// Cycle reads the cluster once, queues its batches and sends everything queued, oldest first.
func (l *Loop) Cycle(ctx context.Context) (Report, error) {
	now := l.now()
	state, err := l.reader.Read(ctx)
	if err != nil {
		return Report{}, err
	}
	l.reportForbidden(state.Forbidden)
	l.pods.Set(inventoryOf(l.cluster, state))
	samples, statuses, skipped := observe(l.cluster, state, now)
	if !l.metricsEnabled {
		samples = nil
	}
	if l.exporter != nil && l.metricsEnabled {
		l.exporter.OfferMetrics(samples)
	}
	if l.standalone {
		return Report{Pods: len(state.Pods), Skipped: skipped + state.Skipped,
			Forbidden: len(state.Forbidden), MetricsEnabled: l.metricsEnabled,
			MetricsAvailable: l.metricsEnabled && len(state.MetricsIn) > 0}, nil
	}
	events := newEvents(l.cluster, state.Events, state.Pods, state.Owners, l.seen, now)
	var resources []telemetry.ResourceStatus
	if l.resources != nil {
		resources = l.resources.take()
	}
	batches, err := l.builder.Build(samples, statuses, events, resources)
	if err != nil {
		return Report{}, err
	}
	for _, batch := range batches {
		if err := l.buffer.Append(batch); err != nil {
			return Report{}, err
		}
	}
	delivered, err := l.flush(ctx)
	if dropped := l.buffer.TakeDropped(); dropped > 0 {
		l.log.Warn("telemetry dropped after the buffer limit", "batches", dropped)
	}
	return Report{
		Pods: len(state.Pods), Batches: len(batches), Delivered: delivered, Buffered: l.buffer.Len(),
		Skipped: skipped + state.Skipped, Forbidden: len(state.Forbidden),
		MetricsEnabled: l.metricsEnabled, MetricsAvailable: l.metricsEnabled && len(state.MetricsIn) > 0,
	}, err
}

func (r Report) MetricsState() string {
	if !r.MetricsEnabled {
		return "off"
	}
	if !r.MetricsAvailable {
		return "unavailable"
	}
	return "available"
}

// reportForbidden names the namespaces without permission, once per change. The names are the ones
// the operator wrote in COLLECTOR_KUBERNETES_NAMESPACES, not text from the cluster.
func (l *Loop) reportForbidden(forbidden []string) {
	if slices.Equal(forbidden, l.forbidden) {
		return
	}
	l.forbidden = forbidden
	if len(forbidden) == 0 {
		l.log.Info("every configured namespace can be read")
		return
	}
	shown := forbidden[:min(len(forbidden), maxNamesLogged)]
	l.log.Warn("namespaces skipped: the service account may not list their pods and workloads",
		"count", len(forbidden), "namespaces", strings.Join(shown, ","))
}

func (l *Loop) flush(ctx context.Context) (int, error) {
	delivered := 0
	l.buffer.Expire()
	for l.buffer.Len() > 0 {
		body, err := l.buffer.Front()
		if err != nil {
			l.buffer.Pop() // unreadable: never let it block the ones behind
			return delivered, err
		}
		result, reason := l.transport.Send(ctx, body)
		switch result {
		case delivery.Retry:
			l.log.Warn("telemetry delivery postponed", "reason", reason)
			return delivered, nil
		case delivery.Rejected: // refused for good: go on with the rest
			l.log.Warn("telemetry batch rejected", "reason", reason)
		case delivery.Delivered:
			delivered++
		}
		l.buffer.Pop()
	}
	return delivered, nil
}
