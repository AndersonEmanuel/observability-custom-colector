// Package logship streams the container logs of the chosen namespaces and sends them as OTLP.
//
// Like Grafana Alloy's loki.source.kubernetes, running containers have long-lived follow requests.
// Terminated runs drain to EOF. A single batcher flushes on size or timeout. When its bounded
// queue fills, readers pause and the kubelet's log files buffer the lines. The position of a
// container is committed only when the destinations have its lines, and can be kept in a file.
package logship

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

// queueRecords bounds the items between the readers and the batcher, together with the bytes of
// COLLECTOR_LOGS_BUFFER_MAX_SIZE.
const queueRecords = 4096

// Source opens container logs.
type Source interface {
	Logs(context.Context, kube.LogRequest) (io.ReadCloser, error)
}

// versionSource tells the Kubernetes version, which decides whether streams need the rotation
// check. kube.Client implements it.
type versionSource interface {
	ServerVersion(context.Context) (major, minor int, err error)
}

// Processor transforms the records of one container before they are batched; it may drop some.
// It is called from the stream goroutines, so it must be safe for concurrent use. The records are
// already masked, unless the processor is a MaskingProcessor, and the resource must not be changed.
type Processor interface {
	Process(records []otlp.LogRecord, resource otlp.Resource) []otlp.LogRecord
}

// MaskingProcessor is a Processor that masks every record it returns with telemetry.MaskLog as its
// last step. Its records are cleaned and cut but not masked before, so that a line is masked once.
type MaskingProcessor interface {
	Processor
	MasksRecords() bool
}

// A streamProcessor resolves severity before applying the minimum. Prepare
// binds a serial worker to its container and accepts the source line ordinal.
type streamProcessor interface {
	Processor
	Prepare(otlp.Resource, int32) func([]otlp.LogRecord, uint64) []otlp.LogRecord
}

type keepRecords struct{}

func (keepRecords) Process(records []otlp.LogRecord, _ otlp.Resource) []otlp.LogRecord {
	return records
}

// LogSubmitter admits a batch to the export destinations. It returns nil only when every
// destination has the batch, waits while a queue is full, and returns the context's error when the
// context ends. export.Exporter implements it.
type LogSubmitter interface {
	SubmitLogs(context.Context, otlp.LogsRequest) error
}

type multilineMode int

const (
	multilineAuto multilineMode = iota
	multilineFirstLine
	multilineOff
)

// timing holds the durations; tests shorten them.
type timing struct {
	removalGrace, refresh, rotationSlice, forbiddenWait, goneWait time.Duration
	backoffMinimum, backoffMaximum                                time.Duration
	deliveryBackoffMinimum, deliveryBackoffMaximum                time.Duration
	batchWait, multilineWait, streamMaxAge, drainMax              time.Duration
	positionsSync, rotationMinimumGap                             time.Duration
}

// pipeline is what the workers, the manager and the batcher share.
type pipeline struct {
	received, invalid, truncated, filtered, unterminated selfmetrics.CounterHandle

	waiting   atomic.Bool // another container needs a worker slot
	opens     atomic.Uint64
	source    Source
	queue     chan batchItem
	budget    *budget
	limiter   *limiter
	drain     context.Context
	processor Processor
	// processorMasks is whether the processor masks the records itself.
	processorMasks bool
	minLevel       int32
	multiline      multilineMode
	firstLine      *regexp.Regexp
	maxLines       int
	rotation       *rotationCheck
	metrics        *selfmetrics.Registry
	log            *slog.Logger
	timing         timing
}

func (pipeline *pipeline) count(name string, amount uint64, labels ...selfmetrics.Label) {
	if pipeline.metrics != nil {
		pipeline.metrics.Add(name, amount, labels...)
	}
}

func (pipeline *pipeline) gauge(name string, value int) {
	if pipeline.metrics != nil {
		pipeline.metrics.Set(name, float64(value))
	}
}

// rotationCheck says whether follow streams can stop at a log rotation without ending, which
// Kubernetes fixed in 1.29 (kubernetes/kubernetes#115702). The version is asked once.
type rotationCheck struct {
	mode       string
	source     versionSource
	started    atomic.Bool
	unaffected atomic.Bool
	lookup     sync.WaitGroup
}

func (check *rotationCheck) enabled(requestContext context.Context) bool {
	switch check.mode {
	case "always":
		return true
	case "disabled":
		return false
	}
	if check.source == nil {
		return false
	}
	// Even the first worker can read immediately. Keep checking for stalls
	// until the single bounded lookup confirms that the server is unaffected.
	if check.started.CompareAndSwap(false, true) {
		check.lookup.Go(func() {
			lookup, cancel := context.WithTimeout(requestContext, 5*time.Second)
			defer cancel()
			major, minor, err := check.source.ServerVersion(lookup)
			check.unaffected.Store(err == nil && (major > 1 || major == 1 && minor >= 29))
		})
	}
	return !check.unaffected.Load()
}

// Shipper sends the logs of a cluster.
type Shipper struct {
	cluster           string
	namespaces        []string
	excludeContainers []string
	excludePods       []string
	minLevel          string
	maxBatchBytes     int
	settings          config.LogSource
	pods              *inventory.Inventory
	source            Source
	transport         delivery.Transport
	exporter          export.Sink
	submitter         LogSubmitter
	processor         Processor
	reportHealth      func(reason string, unavailable bool)
	selfMetrics       *selfmetrics.Registry
	log               *slog.Logger
	store             *positionStore
	timing            timing
	running           sync.Mutex
}

// New prepares the reader. It fails only when COLLECTOR_LOGS_POSITIONS_DIRECTORY cannot be used.
func New(
	cluster string, settings config.Logs, pods *inventory.Inventory, source Source, transport delivery.Transport,
	log *slog.Logger,
) (*Shipper, error) {
	normalized := withDefaults(settings.LogSource)
	store, setAside, err := openPositions(normalized.PositionsDirectory)
	if err != nil {
		return nil, err
	}
	if setAside {
		log.Warn("log positions file was not valid and was set aside")
	}
	maxBatchBytes := settings.MaxBatchBytes
	if maxBatchBytes <= 0 {
		maxBatchBytes = 1 << 20
	}
	return &Shipper{
		cluster: cluster, namespaces: slices.Clone(settings.Namespaces),
		excludeContainers: slices.Clone(settings.ExcludeContainers), excludePods: slices.Clone(settings.ExcludePods),
		minLevel: settings.MinLevel, maxBatchBytes: maxBatchBytes, settings: normalized, pods: pods, source: source,
		transport: transport, processor: keepRecords{}, log: log, store: store,
		timing: timing{
			removalGrace: 15 * time.Second, refresh: 5 * time.Second, rotationSlice: 30 * time.Second, forbiddenWait: time.Minute, goneWait: 10 * time.Second,
			backoffMinimum: 10 * time.Millisecond, backoffMaximum: time.Minute,
			deliveryBackoffMinimum: 500 * time.Millisecond, deliveryBackoffMaximum: 30 * time.Second,
			batchWait: time.Second, multilineWait: normalized.MultilineMaxWait, streamMaxAge: normalized.StreamMaxAge,
			drainMax: normalized.DrainTimeout, positionsSync: normalized.PositionsSyncInterval, rotationMinimumGap: rotationMinimumGap,
		},
	}, nil
}

// withDefaults fills the settings left at zero with the documented defaults.
func withDefaults(settings config.LogSource) config.LogSource {
	defaults := config.LogSource{
		MaxStreams: 500, BufferMaxBytes: 8 << 20, StreamMaxAge: time.Hour, DrainTimeout: 2 * time.Minute,
		PositionsSyncInterval: 10 * time.Second, MultilineMode: "auto", MultilineMaxLines: 128,
		MultilineMaxWait: 3 * time.Second, RequestsPerSecond: 5, RequestBurst: 10, RotationDetection: "auto",
	}
	pick := func(value, fallback int) int {
		if value <= 0 {
			return fallback
		}
		return value
	}
	pickDuration := func(value, fallback time.Duration) time.Duration {
		if value <= 0 {
			return fallback
		}
		return value
	}
	settings.MaxStreams = pick(settings.MaxStreams, defaults.MaxStreams)
	settings.BufferMaxBytes = pick(settings.BufferMaxBytes, defaults.BufferMaxBytes)
	settings.MultilineMaxLines = pick(settings.MultilineMaxLines, defaults.MultilineMaxLines)
	settings.RequestsPerSecond = pick(settings.RequestsPerSecond, defaults.RequestsPerSecond)
	settings.RequestBurst = pick(settings.RequestBurst, defaults.RequestBurst)
	settings.StreamMaxAge = pickDuration(settings.StreamMaxAge, defaults.StreamMaxAge)
	settings.DrainTimeout = pickDuration(settings.DrainTimeout, defaults.DrainTimeout)
	settings.PositionsSyncInterval = pickDuration(settings.PositionsSyncInterval, defaults.PositionsSyncInterval)
	settings.MultilineMaxWait = pickDuration(settings.MultilineMaxWait, defaults.MultilineMaxWait)
	if settings.MultilineMode == "" {
		settings.MultilineMode = defaults.MultilineMode
	}
	if settings.RotationDetection == "" {
		settings.RotationDetection = defaults.RotationDetection
	}
	return settings
}

// SetExporter adds the optional destinations. An exporter with SubmitLogs makes the readers wait
// while its queues are full; one without it is only offered the batches.
func (shipper *Shipper) SetExporter(exporter export.Sink) {
	shipper.exporter = exporter
	if submitter, ok := exporter.(LogSubmitter); ok {
		shipper.submitter = submitter
	}
}

// SetSubmitter sets the blocking admission to the export destinations.
func (shipper *Shipper) SetSubmitter(submitter LogSubmitter) { shipper.submitter = submitter }

// SetProcessor sets the record processing; nil keeps the records.
func (shipper *Shipper) SetProcessor(processor Processor) {
	if processor == nil {
		processor = keepRecords{}
	}
	shipper.processor = processor
}

// SetHealthReporter connects the log source to component health before Run starts.
func (shipper *Shipper) SetHealthReporter(report func(reason string, unavailable bool)) {
	shipper.reportHealth = report
}

// SetSelfMetrics connects log counters to the local registry.
func (shipper *Shipper) SetSelfMetrics(registry *selfmetrics.Registry) {
	shipper.selfMetrics = registry
}

var errFirstLine = errors.New("COLLECTOR_LOGS_MULTILINE_FIRSTLINE is required when COLLECTOR_LOGS_MULTILINE_MODE=firstline")

func (shipper *Shipper) newPipeline(drainContext context.Context) (*pipeline, error) {
	settings := shipper.settings
	result := &pipeline{
		source: shipper.source, queue: make(chan batchItem, queueRecords), budget: newBudget(settings.BufferMaxBytes),
		limiter: newLimiter(settings.RequestsPerSecond, settings.RequestBurst), drain: drainContext,
		processor: shipper.processor, minLevel: severityNumber(shipper.minLevel), processorMasks: masks(shipper.processor),
		firstLine: settings.MultilineFirstLine, maxLines: settings.MultilineMaxLines,
		rotation: &rotationCheck{mode: settings.RotationDetection}, metrics: shipper.selfMetrics, log: shipper.log,
		timing: shipper.timing,
	}
	lineCounter := func(result string) selfmetrics.CounterHandle {
		return shipper.selfMetrics.ResolveCounter("log_lines_total", selfmetrics.Label{Name: "result", Value: result})
	}
	result.received, result.invalid = lineCounter("received"), lineCounter("invalid")
	result.truncated, result.filtered = lineCounter("truncated"), lineCounter("filtered")
	result.unterminated = shipper.selfMetrics.ResolveCounter("log_private_keys_unterminated_total")
	if versions, ok := shipper.source.(versionSource); ok {
		result.rotation.source = versions
	}
	switch strings.ToLower(settings.MultilineMode) {
	case "off":
		result.multiline = multilineOff
	case "firstline":
		if result.firstLine == nil {
			return nil, errFirstLine
		}
		result.multiline = multilineFirstLine
	}
	return result, nil
}

// Run reads the logs until runContext ends. Then, within COLLECTOR_LOGS_DRAIN_TIMEOUT, the
// readers hand over what they read, the batcher delivers it, and the positions are saved.
// The interval is that of the inventory; discovery looks at it at least every 5 seconds.
func (shipper *Shipper) Run(runContext context.Context, interval time.Duration) {
	shipper.running.Lock() // one run at a time
	defer shipper.running.Unlock()
	drainContext, stopDrain := context.WithCancel(context.WithoutCancel(runContext))
	defer stopDrain()
	pipeline, err := shipper.newPipeline(drainContext)
	if err != nil {
		shipper.log.Error("container logs not started", "reason", "invalid_settings")
		return
	}
	if interval > 0 {
		pipeline.timing.refresh = min(pipeline.timing.refresh, interval)
	}
	if delivery.IsStandalone(shipper.transport) && shipper.submitter != nil {
		// The exporter already waits for its own batch to fill. Group records
		// briefly here to amortize encoding and queue admission.
		pipeline.timing.batchWait = min(pipeline.timing.batchWait, 200*time.Millisecond)
	}
	sender := &batcher{
		pipeline: pipeline, transport: shipper.transport, submitter: shipper.submitter, exporter: shipper.exporter,
		store: shipper.store, maxBytes: shipper.maxBatchBytes,
	}
	var background sync.WaitGroup
	background.Go(func() { sender.run(drainContext) })
	if shipper.store.persistent() {
		background.Go(func() { shipper.savePositions(runContext, pipeline) })
	}
	manager := newManager(shipper, pipeline)
	stopped := make(chan struct{})
	go func() {
		<-runContext.Done()
		select {
		case <-stopped:
		case <-time.After(pipeline.timing.drainMax):
			stopDrain()
		}
	}()
	manager.run(runContext)
	close(pipeline.queue)
	pipeline.rotation.lookup.Wait()
	background.Wait()
	close(stopped)
	if shipper.store.save() != nil {
		pipeline.count("log_positions_write_failures_total", 1)
		shipper.log.Warn("log positions not saved")
	}
}

func (shipper *Shipper) savePositions(runContext context.Context, pipeline *pipeline) {
	ticker := time.NewTicker(pipeline.timing.positionsSync)
	defer ticker.Stop()
	for {
		select {
		case <-runContext.Done():
			return
		case <-ticker.C:
			if shipper.store.save() != nil {
				pipeline.count("log_positions_write_failures_total", 1)
				shipper.log.Warn("log positions not saved")
			}
		}
	}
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

func reasonOf(err error) string {
	if failure, ok := errors.AsType[*kube.Error](err); ok {
		return failure.Reason
	}
	return ""
}

func masks(processor Processor) bool {
	masking, ok := processor.(MaskingProcessor)
	return ok && masking.MasksRecords()
}
