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
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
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

type key struct{ uniqueIdentifier, container string }

type position struct {
	last     time.Time
	restarts int64
	behind   bool // the last read did not reach the end of the log
}

// Shipper sends the logs of a cluster. It is not safe for concurrent use.
type Shipper struct {
	cluster           string
	namespaces        []string
	maxBytes          int
	pods              *inventory.Inventory
	source            Source
	transport         delivery.Transport
	exporter          export.Sink
	selfMetrics       *selfmetrics.Registry
	log               *slog.Logger
	now               func() time.Time
	started           time.Time
	positions         map[key]position
	next              int // where the next cycle starts, so that a small budget reaches everyone
	excludeContainers []string
	excludePods       []string
	minLevel          string
}

// SetExporter adds the optional destination without changing central delivery.
func (shipper *Shipper) SetExporter(exporter export.Sink) { shipper.exporter = exporter }

// SetSelfMetrics connects log counters to the local registry.
func (shipper *Shipper) SetSelfMetrics(registry *selfmetrics.Registry) {
	shipper.selfMetrics = registry
}

// New reads at most maxCycleBytes of log in each cycle.
func New(
	cluster string, namespaces []string, maxCycleBytes int, pods *inventory.Inventory,
	source Source, transport delivery.Transport, log *slog.Logger,
) *Shipper {
	return NewWithFilters(cluster, namespaces, maxCycleBytes, nil, nil, "", pods, source, transport, log)
}

// NewWithFilters creates a shipper with bounded name and severity filters.
func NewWithFilters(
	cluster string, namespaces []string, maxCycleBytes int, excludeContainers, excludePods []string, minLevel string,
	pods *inventory.Inventory, source Source, transport delivery.Transport, log *slog.Logger,
) *Shipper {
	return &Shipper{
		cluster: cluster, namespaces: namespaces, maxBytes: maxCycleBytes, pods: pods,
		source: source, transport: transport, log: log, now: time.Now,
		positions:         map[key]position{},
		excludeContainers: slices.Clone(excludeContainers), excludePods: slices.Clone(excludePods), minLevel: minLevel,
	}
}

// Report counts what one cycle did.
type Report struct {
	Containers, Records, Bytes, Malformed int
	// Failed containers could not be read, Forbidden ones for lack of permission on pods/log.
	Failed, Forbidden int
	// Gaps counts the containers whose oldest lines were given up.
	Gaps     int
	Filtered int
	// Postponed means that the cycle ended before every container was read.
	Postponed bool
}

// Run reads the logs every interval until cycleContext is done.
func (shipper *Shipper) Run(cycleContext context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for cycleContext.Err() == nil {
		limited, cancel := context.WithTimeout(cycleContext, interval)
		report := shipper.Cycle(limited)
		cancel()
		if cycleContext.Err() != nil {
			return
		}
		level := slog.LevelInfo
		if report.Forbidden > 0 || report.Gaps > 0 {
			level = slog.LevelWarn
		}
		shipper.log.Log(cycleContext, level, "container logs", "containers", report.Containers,
			"records", report.Records, "bytes", report.Bytes, "failed", report.Failed,
			"forbidden", report.Forbidden, "gaps", report.Gaps, "filtered", report.Filtered, "malformed", report.Malformed,
			"postponed", report.Postponed)
		select {
		case <-cycleContext.Done():
		case <-ticker.C:
		}
	}
}

type target struct {
	pod       inventory.Pod
	container inventory.Container
}

func (shipper *Shipper) targets() []target {
	var result []target
	for _, pod := range shipper.pods.Pods() {
		if !slices.Contains(shipper.namespaces, pod.Namespace) {
			continue
		}
		if excluded(pod.Name, shipper.excludePods) {
			continue
		}
		for _, container := range pod.Containers {
			if excluded(container.Name, shipper.excludeContainers) {
				continue
			}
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

// Cycle reads each container once, within the byte budget and the deadline of cycleContext.
func (shipper *Shipper) Cycle(cycleContext context.Context) Report {
	var report Report
	now := shipper.now()
	if shipper.started.IsZero() {
		shipper.started = now
	}
	targets := shipper.targets()
	shipper.forget(targets)
	if len(targets) == 0 {
		return report
	}
	pending := batch{positions: map[key]position{}}
	first := shipper.next % len(targets)
	for offset := range targets {
		index := (first + offset) % len(targets)
		if cycleContext.Err() != nil || report.Bytes >= shipper.maxBytes {
			report.Postponed = true
			shipper.next = index
			break
		}
		shipper.read(cycleContext, targets[index], now, &pending, &report)
		if pending.bytes >= flushBytes || pending.records >= flushRecords {
			if !shipper.flush(cycleContext, &pending) {
				report.Postponed = true
				shipper.next = index
				return report
			}
		}
	}
	if !shipper.flush(cycleContext, &pending) {
		report.Postponed = true
	}
	return report
}

// forget drops the positions of the containers that no longer exist.
func (shipper *Shipper) forget(targets []target) {
	alive := make(map[key]bool, len(targets))
	for _, item := range targets {
		alive[key{item.pod.UID, item.container.Name}] = true
	}
	for known := range shipper.positions {
		if !alive[known] {
			delete(shipper.positions, known)
		}
	}
}

// read adds the new lines of one container to the batch, with the position they lead to.
func (shipper *Shipper) read(cycleContext context.Context, item target, now time.Time, pending *batch, report *Report) {
	positionKey := key{item.pod.UID, item.container.Name}
	at, known := shipper.positions[positionKey]
	if !known { // the history from before the collector is not sent
		at = position{last: shipper.started.Add(-time.Minute), restarts: item.container.Restarts}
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
		found, more, err := shipper.readRun(cycleContext, item, previous, &at, report)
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
	pending.positions[positionKey] = at
	if len(records) == 0 {
		return
	}
	attributes := otlp.ResourceAttributes(shipper.cluster, item.pod, item.pod.Workload,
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
func (shipper *Shipper) readRun(
	cycleContext context.Context, item target, previous bool, at *position, report *Report,
) (records []otlp.LogRecord, more bool, err error) {
	body, err := shipper.source.Logs(cycleContext, kube.LogRequest{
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
	var filtered int
	result.records, filtered = filterLevels(result.records, shipper.minLevel)
	report.Filtered += filtered
	if shipper.selfMetrics != nil && filtered > 0 {
		shipper.selfMetrics.Add("log_lines_total", uint64(filtered), selfmetrics.Label{Name: "result", Value: "filtered"})
	}
	return result.records, more, nil
}

func excluded(value string, filters []string) bool {
	for _, filter := range filters {
		if strings.HasSuffix(filter, "*") {
			if strings.HasPrefix(value, strings.TrimSuffix(filter, "*")) {
				return true
			}
		} else if value == filter {
			return true
		}
	}
	return false
}

// flush sends the batch. The positions are kept only when the receiver has the lines, or refuses
// them for good: those would block the container forever.
func (shipper *Shipper) flush(cycleContext context.Context, pending *batch) bool {
	if len(pending.request.ResourceLogs) > 0 {
		body, err := json.Marshal(pending.request)
		if err != nil {
			return false
		}
		switch result, reason := shipper.transport.Send(cycleContext, body); result {
		case delivery.Retry:
			shipper.log.Warn("log delivery postponed", "reason", reason)
			return false
		case delivery.Rejected:
			shipper.log.Warn("log records rejected", "reason", reason, "records", pending.records)
		case delivery.Delivered:
			if shipper.exporter != nil {
				shipper.exporter.OfferLogs(pending.request)
			}
			if shipper.selfMetrics != nil {
				shipper.selfMetrics.Add("log_lines_total", uint64(pending.records), selfmetrics.Label{Name: "result", Value: "sent"})
			}
		}
	}
	for positionKey, at := range pending.positions {
		shipper.positions[positionKey] = at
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
