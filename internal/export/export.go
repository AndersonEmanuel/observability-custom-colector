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
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const maxQueueBytes = 8 << 20

// Sink is the optional fan-out accepted by the collector signal packages.
type Sink interface {
	OfferLogs(otlp.LogsRequest)
	OfferTraces(otlp.TracesRequest)
	OfferMetrics([]telemetry.MetricSample)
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
	mu               sync.Mutex
	queues           [3]queue
	inflight         int
	urls             [3]string
	authPath, tenant string
	client           *client
	log              *slog.Logger
	cancel           context.CancelFunc
	closing          bool
	wg               sync.WaitGroup
	closeOnce        sync.Once
	notify           [3]chan struct{}
	cpu              cpuCounter
}

// New validates credentials and starts workers for configured signals.
func New(settings config.Export, log *slog.Logger) (*Exporter, error) {
	if log == nil {
		log = slog.Default()
	}
	if settings.AuthPath != "" {
		if _, err := config.ReadSecret(settings.AuthPath); err != nil {
			return nil, fmt.Errorf("COLLECTOR_EXPORT_AUTHORIZATION_FILE: %w", err)
		}
	}
	httpClient, err := newClient(settings)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Exporter{urls: [3]string{settings.LogsURL, settings.TracesURL, settings.MetricsURL}, authPath: settings.AuthPath, tenant: settings.Tenant, client: httpClient, log: log, cancel: cancel}
	for signal, endpoint := range e.urls {
		if endpoint == "" {
			continue
		}
		e.notify[signal] = make(chan struct{}, 1)
		e.wg.Add(1)
		go e.worker(ctx, signal)
	}
	return e, nil
}

// Close stops accepting work, drains queued requests for up to five seconds, then cancels.
func (e *Exporter) Close() {
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closing = true
		for _, notify := range e.notify {
			if notify != nil {
				select {
				case notify <- struct{}{}:
				default:
				}
			}
		}
		e.mu.Unlock()
		done := make(chan struct{})
		go func() { e.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			e.cancel()
			<-done
		}
		e.client.close()
	})
}

// OfferLogs queues logs without blocking and without returning an error.
func (e *Exporter) OfferLogs(value otlp.LogsRequest) {
	e.offer(0, func() []byte { return encodeLogs(value) }, countLogs(value))
}

// OfferTraces queues traces without blocking and without returning an error.
func (e *Exporter) OfferTraces(value otlp.TracesRequest) {
	e.offer(1, func() []byte { return encodeTraces(value) }, countTraces(value))
}

// OfferMetrics queues metrics without blocking and without returning an error.
func (e *Exporter) OfferMetrics(value []telemetry.MetricSample) {
	e.mu.Lock()
	if e.urls[2] == "" {
		e.mu.Unlock()
		return
	}
	// Counted here and not when the request is encoded: a dropped request loses no CPU time.
	cpu := e.cpu.update(value)
	e.mu.Unlock()
	e.offer(2, func() []byte { return encodeMetrics(value, cpu) }, len(value))
}

func (e *Exporter) offer(signal int, encode func() []byte, count int) {
	e.mu.Lock()
	if e.urls[signal] == "" {
		e.mu.Unlock()
		return
	}
	if e.closing {
		e.queues[signal].dropped += count
		e.mu.Unlock()
		e.log.Warn("collector export dropped", "signal", signalName(signal), "reason", "closed")
		return
	}
	e.mu.Unlock()
	body := encode()
	if len(body) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		e.queues[signal].dropped += count
		e.queues[signal].reason = "closed"
		e.log.Warn("collector export dropped", "signal", signalName(signal), "reason", "closed")
		return
	}
	for e.totalBytes()+len(body) > maxQueueBytes && len(e.queues[signal].items) > 0 {
		old := e.queues[signal].items[0]
		e.queues[signal].items[0] = item{}
		e.queues[signal].items = e.queues[signal].items[1:]
		e.queues[signal].bytes -= len(old.body)
		e.queues[signal].dropped += old.count
		e.queues[signal].reason = "queue full"
	}
	if e.totalBytes()+len(body) > maxQueueBytes {
		e.queues[signal].dropped += count
		e.queues[signal].reason = "queue full"
		return
	}
	e.queues[signal].items = append(e.queues[signal].items, item{body, count})
	e.queues[signal].bytes += len(body)
	select {
	case e.notify[signal] <- struct{}{}:
	default:
	}
}

func (e *Exporter) totalBytes() int {
	total := e.inflight
	for _, q := range e.queues {
		total += q.bytes
	}
	return total
}

func (e *Exporter) worker(ctx context.Context, signal int) {
	defer e.wg.Done()
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-e.notify[signal]:
			for {
				if !e.deliverOne(ctx, signal) {
					break
				}
			}
		case <-ticker.C:
			e.report(signal)
		case <-ctx.Done():
			e.dropAll(signal, "canceled")
			e.report(signal)
			return
		}
		e.mu.Lock()
		closing, empty := e.closing, len(e.queues[signal].items) == 0
		e.mu.Unlock()
		if closing && empty {
			e.report(signal)
			return
		}
	}
}

func (e *Exporter) deliverOne(ctx context.Context, signal int) bool {
	e.mu.Lock()
	if len(e.queues[signal].items) == 0 {
		e.mu.Unlock()
		return false
	}
	current := e.queues[signal].items[0]
	e.queues[signal].items[0] = item{}
	e.queues[signal].items = e.queues[signal].items[1:]
	e.queues[signal].bytes -= len(current.body)
	e.inflight += len(current.body)
	e.mu.Unlock()
	ok, reason := e.client.send(ctx, e.urls[signal], e.authPath, e.tenant, current.body)
	e.mu.Lock()
	e.inflight -= len(current.body)
	if ok {
		e.queues[signal].sent += current.count
	} else {
		e.queues[signal].dropped += current.count
		e.queues[signal].reason = reason
	}
	e.mu.Unlock()
	return true
}

func (e *Exporter) dropAll(signal int, reason string) {
	e.mu.Lock()
	for _, current := range e.queues[signal].items {
		e.queues[signal].dropped += current.count
	}
	e.queues[signal].items = nil
	e.queues[signal].bytes = 0
	e.queues[signal].reason = reason
	e.mu.Unlock()
}
func (e *Exporter) report(signal int) {
	e.mu.Lock()
	sent, dropped, reason := e.queues[signal].sent, e.queues[signal].dropped, e.queues[signal].reason
	e.queues[signal].sent, e.queues[signal].dropped, e.queues[signal].reason = 0, 0, ""
	e.mu.Unlock()
	if sent > 0 || dropped > 0 {
		e.log.Info("collector export", "signal", signalName(signal), "sent", sent, "dropped", dropped, "reason", reason)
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
