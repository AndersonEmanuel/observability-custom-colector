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

	"andersonemanuel/log-sentinel-collector/internal/collector"
	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/health"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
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
		selfMetrics = selfmetrics.New(version)
	}
	if settings.Export != nil {
		exporter, err = export.New(*settings.Export, log)
		if err != nil {
			return err
		}
		if settings.Export.AllowExternal {
			log.Warn("collector export sends data outside the environment")
		}
		if selfMetrics != nil {
			exporter.SetSelfMetrics(selfMetrics)
		}
		defer exporter.Close()
	}
	if settings.REST != nil && strings.HasPrefix(settings.REST.URL, "http://") {
		log.Warn("COLLECTOR_CENTRAL_URL is not https: the cluster token is sent in clear text")
	}
	pods := &inventory.Inventory{}
	healthState := health.NewState()
	healthState.SetMetrics(selfMetrics)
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
		"resources", settings.Resources != nil)
	cycleContext, stop := context.WithCancel(parentContext)
	loop := collector.NewLoop(
		settings.Cluster,
		reader,
		transport,
		telemetry.NewBuilder(settings.Cluster, version, settings.MaxBatchItems),
		delivery.NewBuffer(settings.BufferFor),
		settings.MaxCacheItems,
		pods,
		log,
		resources,
	)
	loop.AllowMetrics(settings.MetricsEnabled)
	loop.SetCycleCompleted(healthState.MarkCycle)
	loop.SetSelfMetrics(selfMetrics)
	if exporter != nil {
		loop.SetExporter(exporter)
	}
	healthServer, err := health.Listen(settings.HealthPort, healthState, settings.SamplingInterval, settings.Traces != nil)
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
	running.Go(func() { loop.Run(cycleContext, settings.SamplingInterval); workerErrors <- nil })
	defer running.Wait()
	defer stop()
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
		shipper := logship.NewWithFilters(settings.Cluster, settings.Logs.Namespaces, settings.Logs.MaxCycleBytes,
			settings.Logs.ExcludeContainers, settings.Logs.ExcludePods, settings.Logs.MinLevel,
			pods, reader, transport, log)
		shipper.SetSelfMetrics(selfMetrics)
		if exporter != nil {
			shipper.SetExporter(exporter)
		}
		work = append(work, func(cycleContext context.Context) error {
			shipper.Run(cycleContext, settings.SamplingInterval)
			return nil
		})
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
