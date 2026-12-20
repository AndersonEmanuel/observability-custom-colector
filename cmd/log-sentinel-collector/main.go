// Command log-sentinel-collector reads one Kubernetes cluster and pushes bounded monitoring batches
// to Log Sentinel. It is configured with COLLECTOR_* environment variables: see docs/README.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/collector"
	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/health"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/logprocess"
	"andersonemanuel/log-sentinel-collector/internal/logship"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
	"andersonemanuel/log-sentinel-collector/internal/traces"
)

// version is reported in every batch as collector_version. Releases replace it with -ldflags.
var version = "dev"

var errWorkerStopped = errors.New("collector worker stopped")

func main() {
	shutdownContext, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	err := run(shutdownContext, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	stop()
	if err != nil {
		if errors.Is(err, errWorkerStopped) {
			fmt.Fprintln(os.Stderr, "collector stopped")
			os.Exit(1)
		}
		fmt.Fprintln(os.Stderr, "invalid configuration:", err)
		os.Exit(2)
	}
}

// run returns an error only for a configuration problem, before the first cycle.
func run(parentContext context.Context, log *slog.Logger) error {
	settings, err := config.Load()
	if err != nil {
		return err
	}
	if len(settings.UnknownNames) > 0 {
		log.Warn("unknown collector environment variables", "names", strings.Join(settings.UnknownNames, ","))
	}
	if settings.REST == nil && settings.Kafka == nil {
		log.Warn("collector has no central instance; OTLP export is best effort and the only copy")
	}
	reader, err := kube.NewClient(settings.KubeAPIURL, settings.KubeTokenPath, settings.KubeCAPath,
		settings.Namespaces, settings.MaxCacheItems)
	if err != nil {
		return err
	}
	reader.AllowMetrics(settings.MetricsEnabled)
	transport, err := newTransport(settings)
	if err != nil {
		return err
	}
	defer transport.Close()
	var exporter *export.Exporter
	var selfMetrics *selfmetrics.Registry
	if settings.SelfMetricsEnabled {
		selfMetrics = selfmetrics.NewForCluster(version, settings.Cluster)
	}
	if settings.Export != nil {
		// The registry is attached before any worker starts, so that records replayed from a disk
		// queue are counted.
		exporter, err = export.NewWithSelfMetrics(*settings.Export, log, selfMetrics)
		if err != nil {
			return err
		}
		if settings.Export.AllowExternal {
			log.Warn("collector export sends data outside the environment")
		}
		// Closed here only when run returns before the workers start; otherwise after they stopped.
		defer exporter.Close()
	}
	if settings.REST != nil && strings.HasPrefix(settings.REST.URL, "http://") {
		log.Warn("COLLECTOR_CENTRAL_URL is not https: the cluster token is sent in clear text")
	}
	pods := &inventory.Inventory{}
	healthState := newHealthState(selfMetrics, exporter)
	background, err := newSignals(settings, reader, pods, log, exporter, healthState, selfMetrics)
	if err != nil {
		return err
	}
	var resources *collector.ResourceWatch
	if settings.Resources != nil {
		// A client of its own: the one of the metrics cycle must not wait for these lists.
		slow, err := kube.NewClient(settings.KubeAPIURL, settings.KubeTokenPath, settings.KubeCAPath,
			settings.Namespaces, settings.MaxCacheItems)
		if err != nil {
			return err
		}
		resources = collector.NewResourceWatch(settings.Cluster, settings.Resources.Kinds, slow, log)
		if settings.Resources.VolumeUsageURL != "" {
			if err := slow.ReadVolumeUsage(settings.Resources.VolumeUsageURL, settings.Resources.VolumeUsageCAPath); err != nil {
				return err
			}
		}
		background = append(background, func(cycleContext context.Context) error {
			resources.Run(cycleContext, settings.Resources.Interval)
			return nil
		})
	}
	log.Info("collector started", "version", version, "namespaces", len(settings.Namespaces),
		"metrics", settings.MetricsEnabled, "logs", settings.Logs != nil, "traces", settings.Traces != nil,
		"resources", settings.Resources != nil, "discovery", settings.Discovery.Mode)
	cycleContext, stop := context.WithCancel(parentContext)
	var stateKinds []string
	if settings.MetricsEnabled && settings.Discovery.State {
		stateKinds = settings.Discovery.StateKinds
	}
	central := settings.REST != nil || settings.Kafka != nil
	discovery := kube.NewDiscovery(reader, settings.Discovery, stateKinds, central, settings.SamplingInterval, selfMetrics)
	loop := collector.NewLoop(
		settings.Cluster,
		discovery,
		transport,
		telemetry.NewBuilder(settings.Cluster, version, settings.MaxBatchItems),
		delivery.NewBuffer(settings.BufferFor),
		settings.MaxCacheItems,
		pods,
		log,
		resources,
	)
	loop.AllowMetrics(settings.MetricsEnabled)
	loop.AllowStateMetrics(settings.Discovery.State)
	loop.UsePublishedInventory()
	loop.SetCycleCompleted(healthState.MarkCycle)
	loop.SetSelfMetrics(selfMetrics)
	if exporter != nil {
		loop.SetExporter(exporter)
	}
	if central {
		loop.EnableSeparateDelivery()
	}
	healthState.SetComponent("configuration", true, "ok")
	healthState.SetReadyCheck(func() bool {
		// Ready once every namespace was listed and some pods are fresh: identity is right.
		healthy, _ := discovery.Health()
		return healthy
	})
	healthServer, err := health.ListenOn(settings.Discovery.HealthBindAddress, settings.HealthPort, healthState,
		settings.SamplingInterval, settings.Traces != nil)
	if err != nil {
		stop()
		return err
	}
	var running sync.WaitGroup
	workerErrors := make(chan error, len(background)+2)
	for _, work := range background {
		running.Go(func() { workerErrors <- work(cycleContext) })
	}
	running.Go(func() { workerErrors <- healthServer.Run(cycleContext) })
	running.Go(func() { discovery.Run(cycleContext, loop.Publish) })
	running.Go(func() { monitor(cycleContext, discovery, healthState, settings.Discovery.UpdateInterval) })
	if central {
		running.Go(func() { loop.RunDelivery(cycleContext, settings.SamplingInterval) })
	}
	if exporter != nil && selfMetrics != nil && settings.MetricsEnabled {
		running.Go(func() { offerSelfMetrics(cycleContext, exporter, selfMetrics, settings.Discovery.SelfInterval) })
	}
	running.Go(func() {
		awaitDiscovery(cycleContext, discovery, settings.SamplingInterval)
		loop.Run(cycleContext, settings.SamplingInterval)
		workerErrors <- nil
	})
	defer shutdown(stop, &running, exporter)
	select {
	case <-parentContext.Done():
		return nil
	case workerError := <-workerErrors:
		if workerError != nil {
			log.Error("collector worker stopped")
			stop()
			return errWorkerStopped
		}
		return nil
	}
}

// newHealthState serves the self metrics on /metrics and, after them, the delivery metrics of the
// exporter. Without self metrics there is no /metrics.
func newHealthState(selfMetrics *selfmetrics.Registry, exporter *export.Exporter) *health.State {
	healthState := health.NewState()
	healthState.SetMetrics(selfMetrics)
	if exporter != nil && selfMetrics != nil {
		healthState.AddMetricsWriter(exporter.WriteMetrics)
	}
	return healthState
}

// shutdown stops the workers in order: the sources first (trace receiver, discovery, log sources,
// the metrics cycle and the health server) and, only once every one of them has returned, the
// exporter. Nothing is admitted to the exporter after Close, and what the sources admitted while
// stopping is drained with the export queue timeout.
func shutdown(stop context.CancelFunc, running *sync.WaitGroup, exporter *export.Exporter) {
	stop()
	running.Wait()
	if exporter != nil {
		exporter.Close()
	}
}

// awaitDiscovery waits, at most limit, for discovery to list every namespace once, so that the
// first cycle does not fail only because it came first.
func awaitDiscovery(waitContext context.Context, discovery *kube.Discovery, limit time.Duration) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(limit)
	defer deadline.Stop()
	for !discovery.Synced() {
		select {
		case <-waitContext.Done():
			return
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}

// monitor turns the state of discovery into component health, every interval.
func monitor(monitorContext context.Context, discovery *kube.Discovery, healthState *health.State, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		healthy, reason := discovery.Health()
		healthState.SetComponent("discovery", healthy, reason)
		select {
		case <-monitorContext.Done():
			return
		case <-ticker.C:
		}
	}
}

// selfMetricsSink is the export side of the self metrics.
type selfMetricsSink interface {
	OfferSelfMetrics([]selfmetrics.Sample)
}

// publishLogProcessing copies the counts of the log processing into the self metrics until the
// context ends, and once more at the end.
func publishLogProcessing(publishContext context.Context, processor *logprocess.Processor, registry *selfmetrics.Registry, interval time.Duration) {
	if registry == nil {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-publishContext.Done():
			processor.PublishCounts(registry)
			return
		case <-ticker.C:
			processor.PublishCounts(registry)
		}
	}
}

// offerSelfMetrics sends the self metrics on their own schedule, like Alloy's
// prometheus.exporter.self: a failing Kubernetes API or a disabled metrics cycle does not stop them.
func offerSelfMetrics(offerContext context.Context, sink selfMetricsSink, registry *selfmetrics.Registry, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-offerContext.Done():
			return
		case <-ticker.C:
			sink.OfferSelfMetrics(registry.Samples())
		}
	}
}

// newSignals prepares the optional logs and traces. They share the pods of the main loop.
func newSignals(
	settings config.Settings, reader *kube.Client, pods *inventory.Inventory, log *slog.Logger, exporter *export.Exporter,
	healthState *health.State, selfMetrics *selfmetrics.Registry,
) ([]func(context.Context) error, error) {
	if settings.OTLP == nil && settings.Logs == nil && settings.Traces == nil {
		return nil, nil
	}
	if settings.OTLP != nil && strings.HasPrefix(settings.OTLP.URL, "http://") {
		log.Warn("COLLECTOR_CENTRAL_OTLP_URL is not https: logs, traces and the cluster token are sent in clear text")
	}
	var work []func(context.Context) error
	if settings.Logs != nil {
		reader.AllowLogs(settings.Logs.Namespaces)
		transport, err := signalTransport(settings.OTLP, otlp.LogsPath, 3)
		if err != nil {
			return nil, err
		}
		shipper, err := logship.New(settings.Cluster, *settings.Logs, pods, reader, transport, log)
		if err != nil {
			return nil, err
		}
		shipper.SetSelfMetrics(selfMetrics)
		shipper.SetHealthReporter(healthState.SetLogHealth)
		if exporter != nil {
			shipper.SetExporter(exporter)
		}
		processor := logprocess.New(settings.Logs.Processing)
		shipper.SetProcessor(processor)
		work = append(work, logWorker(shipper.Run, processor, selfMetrics, settings.SamplingInterval))
	}
	if settings.Traces != nil {
		// One attempt: the application that sent the spans is waiting, and retries by itself.
		transport, err := signalTransport(settings.OTLP, otlp.TracesPath, 1)
		if err != nil {
			return nil, err
		}
		token := ""
		if settings.Traces.TokenPath != "" {
			token, err = config.ReadSecret(settings.Traces.TokenPath)
			if err != nil {
				return nil, errors.New("COLLECTOR_TRACES_TOKEN_FILE cannot be read")
			}
		}
		server, err := traces.ListenWithOptions(settings.Traces.Port, settings.Traces.GRPCPort, token,
			settings.Traces.SamplingPercent, settings.Cluster, settings.Traces.Namespaces, pods, transport, log)
		if err != nil {
			return nil, err
		}
		if err = server.Configure(settings.Traces.Receiver); err != nil {
			return nil, err
		}
		if exporter != nil {
			server.SetExporter(exporter)
		}
		server.SetSelfMetrics(selfMetrics)
		work = append(work, func(cycleContext context.Context) error {
			healthState.SetTraceServing(true)
			defer healthState.SetTraceServing(false)
			return server.Run(cycleContext)
		})
	}
	return work, nil
}

// logWorker releases rate-limit waits as soon as shutdown starts, before
// the shipper waits for its workers to drain.
func logWorker(
	run func(context.Context, time.Duration), processor *logprocess.Processor,
	selfMetrics *selfmetrics.Registry, interval time.Duration,
) func(context.Context) error {
	return func(cycleContext context.Context) error {
		defer processor.Close()
		stopClose := context.AfterFunc(cycleContext, processor.Close)
		defer stopClose()
		published := make(chan struct{})
		go func() {
			defer close(published)
			publishLogProcessing(cycleContext, processor, selfMetrics, interval)
		}()
		run(cycleContext, interval)
		<-published
		return nil
	}
}

func signalTransport(settings *config.OTLP, path string, attempts int) (delivery.Transport, error) {
	if settings == nil {
		return delivery.Noop{}, nil
	}
	return delivery.NewOTLP(*settings, path, attempts)
}

func newTransport(settings config.Settings) (delivery.Transport, error) {
	if settings.Kafka != nil {
		return delivery.NewKafka(settings.Cluster, *settings.Kafka)
	}
	if settings.REST != nil {
		return delivery.NewREST(*settings.REST)
	}
	return delivery.Noop{}, nil
}
