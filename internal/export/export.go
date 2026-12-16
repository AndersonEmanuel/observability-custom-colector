// Package export sends cleaned collector data to optional OTLP/HTTP destinations.
package export

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const maxQueueBytes = 8 << 20

// Sink is the optional fan-out accepted by the collector signal packages.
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

type item struct {
	body  []byte
	count int
}
type queue struct {
	items                []item
	bytes, sent, dropped int
	reason               string
}

// Exporter owns one independent worker queue per configured signal.
type Exporter struct {
	mu                 sync.Mutex
	queues             [3]queue
	inflight           int
	urls               [3]string
	authorizationPaths [3]string
	tenants            [3]string
	client             *client
	log                *slog.Logger
	cancel             context.CancelFunc
	closing            bool
	wg                 sync.WaitGroup
	closeOnce          sync.Once
	selfMetrics        *selfmetrics.Registry
	notify             [3]chan struct{}
	cpu                cpuCounter
}

// SetSelfMetrics connects the exporter to the collector's local registry.
func (exporter *Exporter) SetSelfMetrics(registry *selfmetrics.Registry) {
	exporter.selfMetrics = registry
}

func (exporter *Exporter) setQueueMetric(signal int) {
	if exporter.selfMetrics == nil {
		return
	}
	exporter.selfMetrics.Set("queue_items", float64(len(exporter.queues[signal].items)),
		selfmetrics.Label{Name: "destination", Value: "export"},
		selfmetrics.Label{Name: "signal", Value: signalName(signal)})
}

// New validates credentials and starts workers for configured signals.
func New(settings config.Export, log *slog.Logger) (*Exporter, error) {
	if log == nil {
		log = slog.Default()
	}
	for _, credential := range []struct{ name, path string }{
		{"COLLECTOR_EXPORT_AUTHORIZATION_FILE", settings.AuthPath},
		{"COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE", settings.LogsAuthorizationPath},
		{"COLLECTOR_TRACES_EXPORT_AUTHORIZATION_FILE", settings.TracesAuthorizationPath},
		{"COLLECTOR_METRICS_EXPORT_AUTHORIZATION_FILE", settings.MetricsAuthorizationPath},
	} {
		if credential.path != "" {
			if _, err := config.ReadSecret(credential.path); err != nil {
				return nil, fmt.Errorf("%s: %w", credential.name, err)
			}
		}
	}
	httpClient, err := newClient(settings)
	if err != nil {
		return nil, err
	}
	shutdownContext, cancel := context.WithCancel(context.Background())
	authorizationPaths := [3]string{settings.LogsAuthorizationPath, settings.TracesAuthorizationPath, settings.MetricsAuthorizationPath}
	tenantValues := [3]string{settings.LogsTenant, settings.TracesTenant, settings.MetricsTenant}
	for signal := range authorizationPaths {
		if authorizationPaths[signal] == "" {
			authorizationPaths[signal] = settings.AuthPath
		}
		if tenantValues[signal] == "" {
			tenantValues[signal] = settings.Tenant
		}
	}
	exporter := &Exporter{urls: [3]string{settings.LogsURL, settings.TracesURL, settings.MetricsURL}, authorizationPaths: authorizationPaths, tenants: tenantValues, client: httpClient, log: log, cancel: cancel}
	for signal, endpoint := range exporter.urls {
		if endpoint == "" {
			continue
		}
		exporter.notify[signal] = make(chan struct{}, 1)
		exporter.wg.Add(1)
		go exporter.worker(shutdownContext, signal)
	}
	return exporter, nil
}

// Close stops accepting work, drains queued requests for up to five seconds, then cancels.
func (exporter *Exporter) Close() {
	exporter.closeOnce.Do(func() {
		exporter.mu.Lock()
		exporter.closing = true
		for _, notify := range exporter.notify {
			if notify != nil {
				select {
				case notify <- struct{}{}:
				default:
				}
			}
		}
		exporter.mu.Unlock()
		done := make(chan struct{})
		go func() { exporter.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			exporter.cancel()
			<-done
		}
		exporter.client.close()
	})
}

// OfferLogs queues logs without blocking and without returning an error.
func (exporter *Exporter) OfferLogs(value otlp.LogsRequest) {
	exporter.offer(0, func() []byte { return encodeLogs(value) }, countLogs(value))
}

// OfferTraces queues traces without blocking and without returning an error.
func (exporter *Exporter) OfferTraces(value otlp.TracesRequest) {
	exporter.offer(1, func() []byte { return encodeTraces(value) }, countTraces(value))
}

// OfferMetrics queues metrics without blocking and without returning an error.
func (exporter *Exporter) OfferMetrics(value []telemetry.MetricSample) {
	exporter.mu.Lock()
	if exporter.urls[2] == "" {
		exporter.mu.Unlock()
		return
	}
	// Counted here and not when the request is encoded: a dropped request loses no CPU time.
	cpu := exporter.cpu.update(value)
	exporter.mu.Unlock()
	exporter.offer(2, func() []byte {
		body := encodeMetrics(value, cpu)
		if exporter.selfMetrics != nil {
			body = append(body, encodeSelfMetrics(exporter.selfMetrics.Samples())...)
		}
		return body
	}, len(value))
}

// OfferMetricsAndWorkloads queues all metric families in one bounded OTLP request.
func (exporter *Exporter) OfferMetricsAndWorkloads(samples []telemetry.MetricSample, workloads []telemetry.WorkloadMetric) {
	exporter.mu.Lock()
	if exporter.urls[2] == "" {
		exporter.mu.Unlock()
		return
	}
	cpu := exporter.cpu.update(samples)
	exporter.mu.Unlock()
	exporter.offer(2, func() []byte {
		body := append(encodeMetrics(samples, cpu), encodeWorkloads(workloads)...)
		if exporter.selfMetrics != nil {
			body = append(body, encodeSelfMetrics(exporter.selfMetrics.Samples())...)
		}
		return body
	}, len(samples)+len(workloads)*4)
}

// OfferWorkloads queues workload replica metrics for the metrics destination.
func (exporter *Exporter) OfferWorkloads(value []telemetry.WorkloadMetric) {
	if len(value) == 0 {
		return
	}
	exporter.offer(2, func() []byte { return encodeWorkloads(value) }, len(value)*4)
}

// OfferSelfMetrics queues the local registry snapshot as OTLP metrics.
func (exporter *Exporter) OfferSelfMetrics(value []selfmetrics.Sample) {
	if len(value) == 0 {
		return
	}
	exporter.offer(2, func() []byte { return encodeSelfMetrics(value) }, len(value))
}

func (exporter *Exporter) offer(signal int, encode func() []byte, count int) {
	exporter.mu.Lock()
	if exporter.urls[signal] == "" {
		exporter.mu.Unlock()
		return
	}
	if exporter.closing {
		exporter.queues[signal].dropped += count
		if exporter.selfMetrics != nil {
			exporter.selfMetrics.Add("items_dropped_total", uint64(count), selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"}, selfmetrics.Label{Name: "reason", Value: "closed"})
		}
		exporter.mu.Unlock()
		exporter.log.Warn("collector export dropped", "signal", signalName(signal), "reason", "closed")
		return
	}
	exporter.mu.Unlock()
	body := encode()
	if len(body) == 0 {
		return
	}
	exporter.mu.Lock()
	defer exporter.mu.Unlock()
	if exporter.closing {
		exporter.queues[signal].dropped += count
		if exporter.selfMetrics != nil {
			exporter.selfMetrics.Add("items_dropped_total", uint64(count), selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"}, selfmetrics.Label{Name: "reason", Value: "closed"})
		}
		exporter.queues[signal].reason = "closed"
		exporter.log.Warn("collector export dropped", "signal", signalName(signal), "reason", "closed")
		return
	}
	for exporter.totalBytes()+len(body) > maxQueueBytes && len(exporter.queues[signal].items) > 0 {
		old := exporter.queues[signal].items[0]
		exporter.queues[signal].items[0] = item{}
		exporter.queues[signal].items = exporter.queues[signal].items[1:]
		exporter.queues[signal].bytes -= len(old.body)
		exporter.queues[signal].dropped += old.count
		exporter.queues[signal].reason = "queue full"
	}
	if exporter.totalBytes()+len(body) > maxQueueBytes {
		exporter.queues[signal].dropped += count
		exporter.queues[signal].reason = "queue full"
		return
	}
	exporter.queues[signal].items = append(exporter.queues[signal].items, item{body, count})
	exporter.queues[signal].bytes += len(body)
	exporter.setQueueMetric(signal)
	select {
	case exporter.notify[signal] <- struct{}{}:
	default:
	}
}

func (exporter *Exporter) totalBytes() int {
	total := exporter.inflight
	for _, queue := range exporter.queues {
		total += queue.bytes
	}
	return total
}

func (exporter *Exporter) worker(workerContext context.Context, signal int) {
	defer exporter.wg.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-exporter.notify[signal]:
			for {
				if !exporter.deliverOne(workerContext, signal) {
					break
				}
			}
		case <-ticker.C:
			exporter.report(signal)
		case <-workerContext.Done():
			exporter.dropAll(signal, "canceled")
			exporter.report(signal)
			return
		}
		exporter.mu.Lock()
		closing, empty := exporter.closing, len(exporter.queues[signal].items) == 0
		exporter.mu.Unlock()
		if closing && empty {
			exporter.report(signal)
			return
		}
	}
}

func (exporter *Exporter) deliverOne(requestContext context.Context, signal int) bool {
	exporter.mu.Lock()
	if len(exporter.queues[signal].items) == 0 {
		exporter.mu.Unlock()
		return false
	}
	current := exporter.queues[signal].items[0]
	exporter.queues[signal].items[0] = item{}
	exporter.queues[signal].items = exporter.queues[signal].items[1:]
	exporter.queues[signal].bytes -= len(current.body)
	exporter.setQueueMetric(signal)
	exporter.inflight += len(current.body)
	exporter.mu.Unlock()
	authorizationPath, tenant := exporter.credentials(signal)
	ok, reason := exporter.client.send(requestContext, exporter.urls[signal], authorizationPath, tenant, current.body)
	exporter.mu.Lock()
	exporter.inflight -= len(current.body)
	if ok {
		exporter.queues[signal].sent += current.count
		if exporter.selfMetrics != nil {
			exporter.selfMetrics.Add("items_sent_total", uint64(current.count), selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"})
			exporter.selfMetrics.Add("export_requests_total", 1, selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"}, selfmetrics.Label{Name: "result", Value: "success"})
			exporter.selfMetrics.SetTimestamp("last_success_timestamp_seconds", time.Now(), selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"})
		}
	} else {
		exporter.queues[signal].dropped += current.count
		exporter.queues[signal].reason = reason
		if exporter.selfMetrics != nil {
			exporter.selfMetrics.Add("items_dropped_total", uint64(current.count), selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"}, selfmetrics.Label{Name: "reason", Value: "request_failed"})
			exporter.selfMetrics.Add("export_requests_total", 1, selfmetrics.Label{Name: "signal", Value: signalName(signal)}, selfmetrics.Label{Name: "destination", Value: "export"}, selfmetrics.Label{Name: "result", Value: "failure"})
		}
	}
	exporter.mu.Unlock()
	return true
}

func (exporter *Exporter) credentials(signal int) (string, string) {
	return exporter.authorizationPaths[signal], exporter.tenants[signal]
}

func (exporter *Exporter) dropAll(signal int, reason string) {
	exporter.mu.Lock()
	for _, current := range exporter.queues[signal].items {
		exporter.queues[signal].dropped += current.count
	}
	exporter.queues[signal].items = nil
	exporter.queues[signal].bytes = 0
	exporter.setQueueMetric(signal)
	exporter.queues[signal].reason = reason
	exporter.mu.Unlock()
}
func (exporter *Exporter) report(signal int) {
	exporter.mu.Lock()
	sent, dropped, reason := exporter.queues[signal].sent, exporter.queues[signal].dropped, exporter.queues[signal].reason
	exporter.queues[signal].sent, exporter.queues[signal].dropped, exporter.queues[signal].reason = 0, 0, ""
	exporter.mu.Unlock()
	if sent > 0 || dropped > 0 {
		exporter.log.Info("collector export", "signal", signalName(signal), "sent", sent, "dropped", dropped, "reason", reason)
	}
}
func signalName(signal int) string {
	if signal == 0 {
		return "logs"
	}
	if signal == 1 {
		return "traces"
	}
	return "metrics"
}
