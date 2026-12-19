// Package export sends cleaned collector data to optional OTLP/HTTP destinations.
package export

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const maxQueueBytes = 4 << 20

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

type endpoint struct {
	configuration config.Destination
	queue         queue
	notify        chan struct{}
}

// Exporter owns one independent worker queue per configured signal.
type Exporter struct {
	mu          sync.Mutex
	endpoints   [3][]*endpoint
	client      *client
	log         *slog.Logger
	cancel      context.CancelFunc
	closing     bool
	wg          sync.WaitGroup
	closeOnce   sync.Once
	selfMetrics *selfmetrics.Registry
	cpu         cpuCounter
}

// SetSelfMetrics connects the exporter to the collector's local registry.
func (exporter *Exporter) SetSelfMetrics(registry *selfmetrics.Registry) {
	exporter.selfMetrics = registry
}

func (exporter *Exporter) setQueueMetric(signal, endpointIndex int, value int) {
	if exporter.selfMetrics == nil {
		return
	}
	exporter.selfMetrics.Set("queue_items", float64(value),
		selfmetrics.Label{Name: "destination", Value: "export"},
		selfmetrics.Label{Name: "signal", Value: signalName(signal)},
		selfmetrics.Label{Name: "endpoint", Value: strconv.Itoa(endpointIndex)})
}

// New validates credentials and starts workers for configured signals.
func New(settings config.Export, log *slog.Logger) (*Exporter, error) {
	if log == nil {
		log = slog.Default()
	}
	destinations := settings.Destinations
	for signal := range destinations {
		for index, destination := range destinations[signal] {
			if destination.AuthorizationPath != "" {
				if _, err := config.ReadSecret(destination.AuthorizationPath); err != nil {
					authorizationSetting := destination.AuthorizationSetting
					if authorizationSetting == "" {
						authorizationSetting = fmt.Sprintf("COLLECTOR_%s_EXPORT_%d_AUTHORIZATION_FILE", strings.ToUpper(signalName(signal)), index)
					}
					return nil, fmt.Errorf("%s cannot be read", authorizationSetting)
				}
			}
		}
	}
	settings.Destinations = destinations
	httpClient, err := newClient(settings)
	if err != nil {
		return nil, err
	}
	shutdownContext, cancel := context.WithCancel(context.Background())
	exporter := &Exporter{client: httpClient, log: log, cancel: cancel}
	for signal, configured := range destinations {
		for index, destination := range configured {
			state := &endpoint{configuration: destination, notify: make(chan struct{}, 1)}
			exporter.endpoints[signal] = append(exporter.endpoints[signal], state)
			exporter.wg.Add(1)
			go exporter.worker(shutdownContext, signal, index, state)
		}
	}
	return exporter, nil
}

// Close stops accepting work, drains queued requests for up to five seconds, then cancels.
func (exporter *Exporter) Close() {
	exporter.closeOnce.Do(func() {
		exporter.mu.Lock()
		exporter.closing = true
		for _, endpoints := range exporter.endpoints {
			for _, destination := range endpoints {
				select {
				case destination.notify <- struct{}{}:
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
	if !exporter.hasDestination(2) {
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
	if !exporter.hasDestination(2) {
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
	if !exporter.hasDestination(signal) {
		exporter.mu.Unlock()
		return
	}
	if exporter.closing {
		for index, destination := range exporter.endpoints[signal] {
			destination.queue.dropped += count
			exporter.addDropped(signal, index, count, "closed")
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
		for index, destination := range exporter.endpoints[signal] {
			destination.queue.dropped += count
			exporter.addDropped(signal, index, count, "closed")
		}
		exporter.log.Warn("collector export dropped", "signal", signalName(signal), "reason", "closed")
		return
	}
	for index, destination := range exporter.endpoints[signal] {
		queuedBody := body
		if destination.configuration.Compression == "gzip" {
			compressed, compressionError := gzipBody(body, destination.configuration.QueueMaxSize)
			if compressionError != nil {
				destination.queue.dropped += count
				exporter.addDropped(signal, index, count, "queue_full")
				continue
			}
			queuedBody = compressed
		}
		queueMaxSize := destination.configuration.QueueMaxSize
		if queueMaxSize == 0 {
			queueMaxSize = maxQueueBytes
		}
		for destination.queue.bytes+len(queuedBody) > queueMaxSize && len(destination.queue.items) > 0 {
			old := destination.queue.items[0]
			destination.queue.items[0] = item{}
			destination.queue.items = destination.queue.items[1:]
			destination.queue.bytes -= len(old.body)
			destination.queue.dropped += old.count
			exporter.addDropped(signal, index, old.count, "queue_full")
		}
		if destination.queue.bytes+len(queuedBody) > queueMaxSize {
			destination.queue.dropped += count
			destination.queue.reason = "queue full"
			exporter.addDropped(signal, index, count, "queue_full")
			exporter.setQueueMetric(signal, index, len(destination.queue.items))
			continue
		}
		destination.queue.items = append(destination.queue.items, item{queuedBody, count})
		destination.queue.bytes += len(queuedBody)
		exporter.setQueueMetric(signal, index, len(destination.queue.items))
		select {
		case destination.notify <- struct{}{}:
		default:
		}
	}
}

func (exporter *Exporter) hasDestination(signal int) bool {
	return len(exporter.endpoints[signal]) > 0
}

func (exporter *Exporter) worker(workerContext context.Context, signal, endpointIndex int, destination *endpoint) {
	defer exporter.wg.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-destination.notify:
			for {
				if !exporter.deliverOne(workerContext, signal, endpointIndex, destination) {
					break
				}
			}
		case <-ticker.C:
			exporter.report(signal, endpointIndex, destination)
		case <-workerContext.Done():
			exporter.dropAll(signal, endpointIndex, destination, "canceled")
			exporter.report(signal, endpointIndex, destination)
			return
		}
		exporter.mu.Lock()
		closing, empty := exporter.closing, len(destination.queue.items) == 0
		exporter.mu.Unlock()
		if closing && empty {
			exporter.report(signal, endpointIndex, destination)
			return
		}
	}
}

func (exporter *Exporter) deliverOne(requestContext context.Context, signal, endpointIndex int, destination *endpoint) bool {
	exporter.mu.Lock()
	if len(destination.queue.items) == 0 {
		exporter.mu.Unlock()
		return false
	}
	current := destination.queue.items[0]
	destination.queue.items[0] = item{}
	destination.queue.items = destination.queue.items[1:]
	destination.queue.bytes -= len(current.body)
	exporter.setQueueMetric(signal, endpointIndex, len(destination.queue.items))
	exporter.mu.Unlock()
	ok, reason := exporter.client.sendDestination(requestContext, destination.configuration, current.body)
	exporter.mu.Lock()
	if ok {
		destination.queue.sent += current.count
		if exporter.selfMetrics != nil {
			exporter.selfMetrics.Add("items_sent_total", uint64(current.count), exporter.labels(signal, endpointIndex)...)
			exporter.selfMetrics.Add("export_requests_total", 1, append(exporter.labels(signal, endpointIndex), selfmetrics.Label{Name: "result", Value: "success"})...)
			exporter.selfMetrics.SetTimestamp("last_success_timestamp_seconds", time.Now(), exporter.labels(signal, endpointIndex)...)
		}
	} else {
		destination.queue.dropped += current.count
		destination.queue.reason = reason
		if exporter.selfMetrics != nil {
			exporter.selfMetrics.Add("items_dropped_total", uint64(current.count), append(exporter.labels(signal, endpointIndex), selfmetrics.Label{Name: "reason", Value: "request_failed"})...)
			exporter.selfMetrics.Add("export_requests_total", 1, append(exporter.labels(signal, endpointIndex), selfmetrics.Label{Name: "result", Value: "failure"})...)
		}
	}
	exporter.mu.Unlock()
	return true
}

func (exporter *Exporter) labels(signal, endpointIndex int) []selfmetrics.Label {
	return []selfmetrics.Label{{Name: "signal", Value: signalName(signal)}, {Name: "destination", Value: "export"}, {Name: "endpoint", Value: strconv.Itoa(endpointIndex)}}
}

func (exporter *Exporter) addDropped(signal, endpointIndex, count int, reason string) {
	if exporter.selfMetrics != nil {
		exporter.selfMetrics.Add("items_dropped_total", uint64(count), append(exporter.labels(signal, endpointIndex), selfmetrics.Label{Name: "reason", Value: reason})...)
	}
}

func (exporter *Exporter) dropAll(signal, endpointIndex int, destination *endpoint, reason string) {
	exporter.mu.Lock()
	for _, current := range destination.queue.items {
		destination.queue.dropped += current.count
	}
	destination.queue.items = nil
	destination.queue.bytes = 0
	exporter.setQueueMetric(signal, endpointIndex, 0)
	destination.queue.reason = reason
	exporter.mu.Unlock()
}
func (exporter *Exporter) report(signal, endpointIndex int, destination *endpoint) {
	exporter.mu.Lock()
	sent, dropped, reason := destination.queue.sent, destination.queue.dropped, destination.queue.reason
	destination.queue.sent, destination.queue.dropped, destination.queue.reason = 0, 0, ""
	exporter.mu.Unlock()
	if sent > 0 || dropped > 0 {
		exporter.log.Info("collector export", "signal", signalName(signal), "endpoint", endpointIndex, "sent", sent, "dropped", dropped, "reason", reason)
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
