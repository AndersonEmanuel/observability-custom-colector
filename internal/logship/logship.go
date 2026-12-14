// Package logship reads the container logs of the chosen namespaces and sends them as OTLP.
//
// Nothing is buffered. The position of a container advances only when its lines were accepted, so
// what could not be sent is read again: the files kept by the kubelet are the buffer.
package logship

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

const (
	maxContainerBytes = 256 * 1024
	flushBytes        = 512 * 1024
	flushRecords      = 5_000 // half of what the receiver accepts
	// maxLag is how far behind a container may be before its oldest lines are given up.
	maxLag = 10 * time.Minute
)

// Source opens container logs.
type Source interface {
	Logs(context.Context, kube.LogRequest) (io.ReadCloser, error)
}

type key struct{ uid, container string }

type position struct {
	last     time.Time
	restarts int64
	behind   bool // the last read did not reach the end of the log
}

// Shipper sends the logs of a cluster. It is not safe for concurrent use.
type Shipper struct {
	cluster    string
	namespaces []string
	maxBytes   int
	pods       *inventory.Inventory
	source     Source
	transport  delivery.Transport
	exporter   export.Sink
	log        *slog.Logger
	now        func() time.Time
	started    time.Time
	positions  map[key]position
	next       int // where the next cycle starts, so that a small budget reaches everyone
}

// SetExporter adds the optional destination without changing central delivery.
func (s *Shipper) SetExporter(exporter export.Sink) { s.exporter = exporter }

// New reads at most maxCycleBytes of log in each cycle.
func New(
	cluster string, namespaces []string, maxCycleBytes int, pods *inventory.Inventory,
	source Source, transport delivery.Transport, log *slog.Logger,
) *Shipper {
	return &Shipper{
		cluster: cluster, namespaces: namespaces, maxBytes: maxCycleBytes, pods: pods,
		source: source, transport: transport, log: log, now: time.Now,
		positions: map[key]position{},
	}
}

// Report counts what one cycle did.
type Report struct {
	Containers, Records, Bytes, Malformed int
	// Failed containers could not be read, Forbidden ones for lack of permission on pods/log.
	Failed, Forbidden int
	// Gaps counts the containers whose oldest lines were given up.
	Gaps int
	// Postponed means that the cycle ended before every container was read.
	Postponed bool
}

// Run reads the logs every interval until ctx is done.
func (s *Shipper) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		limited, cancel := context.WithTimeout(ctx, interval)
		report := s.Cycle(limited)
		cancel()
		if ctx.Err() != nil {
			return
		}
		level := slog.LevelInfo
		if report.Forbidden > 0 || report.Gaps > 0 {
			level = slog.LevelWarn
		}
		s.log.Log(ctx, level, "container logs", "containers", report.Containers,
			"records", report.Records, "bytes", report.Bytes, "failed", report.Failed,
			"forbidden", report.Forbidden, "gaps", report.Gaps, "malformed", report.Malformed,
			"postponed", report.Postponed)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

type target struct {
	pod       inventory.Pod
	container inventory.Container
}

func (s *Shipper) targets() []target {
	var result []target
	for _, pod := range s.pods.Pods() {
		if !slices.Contains(s.namespaces, pod.Namespace) {
			continue
		}
		for _, container := range pod.Containers {
			result = append(result, target{pod, container})
		}
	}
	return result
}

// batch collects containers until it is worth a request.
type batch struct {
	request   otlp.LogsRequest
	positions map[key]position
	bytes     int
	records   int
}

// Cycle reads each container once, within the byte budget and the deadline of ctx.
func (s *Shipper) Cycle(ctx context.Context) Report {
	var report Report
	now := s.now()
	if s.started.IsZero() {
		s.started = now
	}
	targets := s.targets()
	s.forget(targets)
	if len(targets) == 0 {
		return report
	}
	pending := batch{positions: map[key]position{}}
	first := s.next % len(targets)
	for offset := range targets {
		index := (first + offset) % len(targets)
		if ctx.Err() != nil || report.Bytes >= s.maxBytes {
			report.Postponed = true
			s.next = index
			break
		}
		s.read(ctx, targets[index], now, &pending, &report)
		if pending.bytes >= flushBytes || pending.records >= flushRecords {
			if !s.flush(ctx, &pending) {
				report.Postponed = true
				s.next = index
				return report
			}
		}
	}
	if !s.flush(ctx, &pending) {
		report.Postponed = true
	}
	return report
}

// forget drops the positions of the containers that no longer exist.
func (s *Shipper) forget(targets []target) {
	alive := make(map[key]bool, len(targets))
	for _, item := range targets {
		alive[key{item.pod.UID, item.container.Name}] = true
	}
	for known := range s.positions {
		if !alive[known] {
			delete(s.positions, known)
		}
	}
}

// read adds the new lines of one container to the batch, with the position they lead to.
func (s *Shipper) read(ctx context.Context, item target, now time.Time, pending *batch, report *Report) {
	id := key{item.pod.UID, item.container.Name}
	at, known := s.positions[id]
	if !known { // the history from before the collector is not sent
		at = position{last: s.started.Add(-time.Minute), restarts: item.container.Restarts}
	}
	if oldest := now.Add(-maxLag); at.last.Before(oldest) {
		if at.behind {
			report.Gaps++
		}
		at.last = oldest
	}
	report.Containers++
	var records []otlp.LogRecord
	// After a restart, the end of the previous run explains it. It goes first.
	runs := []bool{false}
	if item.container.Restarts > at.restarts {
		runs = []bool{true, false}
	}
	for _, previous := range runs {
		found, more, err := s.readRun(ctx, item, previous, &at, report)
		if err != nil {
			if previous && reasonOf(err) != "http_403" {
				continue // the previous run is gone: go on with the current one
			}
			report.Failed++
			if reasonOf(err) == "http_403" {
				report.Forbidden++
			}
			break
		}
		records = append(records, found...)
		if at.behind = more; more {
			break // the rest of this run is read in the next cycle, before the following one
		}
		at.restarts = item.container.Restarts
	}
	pending.positions[id] = at
	if len(records) == 0 {
		return
	}
	attributes := otlp.ResourceAttributes(s.cluster, item.pod, item.pod.Workload,
		"/"+item.container.Name)
	attributes = append(attributes, otlp.String("k8s.container.name", item.container.Name))
	pending.request.ResourceLogs = append(pending.request.ResourceLogs, otlp.ResourceLogs{
		Resource:  otlp.Resource{Attributes: attributes},
		ScopeLogs: []otlp.ScopeLogs{{LogRecords: records}},
	})
	pending.records += len(records)
	for _, record := range records {
		pending.bytes += len(record.Body.StringValue)
	}
	report.Records += len(records)
}

// readRun reads one run of a container and moves the position. more says that the limit was hit.
func (s *Shipper) readRun(
	ctx context.Context, item target, previous bool, at *position, report *Report,
) (records []otlp.LogRecord, more bool, err error) {
	body, err := s.source.Logs(ctx, kube.LogRequest{
		Namespace: item.pod.Namespace, Pod: item.pod.Name, Container: item.container.Name,
		Since: at.last, Previous: previous, MaxBytes: maxContainerBytes,
	})
	if err != nil {
		return nil, false, err
	}
	data, err := io.ReadAll(io.LimitReader(body, maxContainerBytes))
	_ = body.Close()
	if err != nil {
		return nil, false, err
	}
	report.Bytes += len(data)
	more = len(data) >= maxContainerBytes
	result := parse(data, at.last, more)
	report.Malformed += result.malformed
	switch {
	case !result.last.IsZero():
		at.last = result.last
	case more: // one second with more text than the limit: give up the rest of it
		at.last = at.last.Truncate(time.Second).Add(time.Second)
		report.Gaps++
	}
	return result.records, more, nil
}

// flush sends the batch. The positions are kept only when the receiver has the lines, or refuses
// them for good: those would block the container forever.
func (s *Shipper) flush(ctx context.Context, pending *batch) bool {
	if len(pending.request.ResourceLogs) > 0 {
		body, err := json.Marshal(pending.request)
		if err != nil {
			return false
		}
		switch result, reason := s.transport.Send(ctx, body); result {
		case delivery.Retry:
			s.log.Warn("log delivery postponed", "reason", reason)
			return false
		case delivery.Rejected:
			s.log.Warn("log records rejected", "reason", reason, "records", pending.records)
		case delivery.Delivered:
			if s.exporter != nil {
				s.exporter.OfferLogs(pending.request)
			}
		}
	}
	for id, at := range pending.positions {
		s.positions[id] = at
	}
	*pending = batch{positions: map[key]position{}}
	return true
}

func reasonOf(err error) string {
	if failure, ok := errors.AsType[*kube.Error](err); ok {
		return failure.Reason
	}
	return ""
}
