// Package config reads and validates the collector's environment variables.
//
// The variables, defaults and bounds are documented in docs/README.md.
package config

import (
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	defaultKubeAPIURL    = "https://kubernetes.default.svc"
	defaultKubeTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token" // #nosec G101 -- a path
	defaultKubeCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	// OpenShift mounts it beside the token.
	defaultServiceCAPath = "/var/run/secrets/kubernetes.io/serviceaccount/service-ca.crt"

	maxNamespaces  = 1_000
	maxSecretBytes = 64 * 1024

	maxUnknownNames = 20
)

// Settings is the validated configuration. REST and Kafka are both nil in standalone mode.
type Settings struct {
	Discovery          Discovery
	Cluster            string
	Namespaces         []string
	SamplingInterval   time.Duration
	MaxCacheItems      int
	MetricsEnabled     bool
	SelfMetricsEnabled bool
	HealthPort         int
	MaxBatchItems      int
	BufferFor          time.Duration
	KubeAPIURL         string
	KubeTokenPath      string
	KubeCAPath         string
	REST               *REST
	Kafka              *Kafka
	// OTLP is set when Logs or Traces is.
	OTLP      *OTLP
	Logs      *Logs
	Traces    *Traces
	Export    *Export
	Resources *Resources
	// UnknownNames are COLLECTOR_ variables that mean nothing here, such as a misspelled one.
	UnknownNames []string
}

// Resources controls the optional, slower Kubernetes resource inventory.
type Resources struct {
	Kinds    []string
	Interval time.Duration
	// VolumeUsageURL is a Prometheus API limited to one namespace. Empty: the usage is not known.
	VolumeUsageURL, VolumeUsageCAPath string
}

// OTLP delivers container logs and traces to the Log Sentinel OTLP receiver.
type OTLP struct {
	URL       string
	TokenPath string
}

// Logs reads container logs in these namespaces.
type Logs struct {
	Namespaces    []string
	MaxBatchBytes int // COLLECTOR_LOGS_MAX_SIZE: one batch, like loki.write batch_size
	LogSource
	ExcludeContainers []string
	ExcludePods       []string
	MinLevel          string
	Processing        LogsProcessing
}

// Traces receives OTLP from the pods of these namespaces.
type Traces struct {
	Namespaces      []string
	Port            int
	GRPCPort        int
	TokenPath       string
	SamplingPercent uint16
	Receiver        TracesReceiver
}

// Export is the optional best-effort OTLP/HTTP protobuf fan-out.
type Export struct {
	MemoryMaxSize                                                            int
	LogsURL, TracesURL, MetricsURL                                           string
	AuthPath, Tenant, CAPath                                                 string
	LogsAuthorizationPath, TracesAuthorizationPath, MetricsAuthorizationPath string
	LogsTenant, TracesTenant, MetricsTenant                                  string
	Destinations                                                             [3][]Destination
	AllowExternal                                                            bool
}

// Destination is one independently queued export destination.
type Destination struct {
	DeliveryOptions
	URL, AuthorizationPath, Tenant, CAPath            string
	AuthorizationSetting                              string
	ClientCertificatePath, ClientKeyPath, HeadersPath string
	QueueDirectory                                    string
	Timeout                                           time.Duration
	RetryEnabled                                      bool
	RetryInitialInterval                              time.Duration
	RetryMaxInterval                                  time.Duration
	RetryMaxElapsedTime                               time.Duration
	Compression                                       string
	QueueMaxSize                                      int
	Senders                                           int
	AllowExternal                                     bool
}

// REST delivers to the Log Sentinel API.
type REST struct {
	URL       string
	TokenPath string
}

// Kafka delivers to the topic `telemetry.<cluster>` with SCRAM, over TLS unless AllowPlaintext.
type Kafka struct {
	Brokers        []string
	Mechanism      string
	Username       string
	PasswordPath   string
	CAPath         string
	AllowPlaintext bool
}

// Load validates the process environment. Errors name the variable and never include its value.
func Load() (Settings, error) {
	values := os.Environ()
	names := make([]string, 0, len(values))
	for _, item := range values {
		if name, _, ok := strings.Cut(item, "="); ok {
			names = append(names, name)
		}
	}
	return load(os.LookupEnv, names)
}

type lookup func(string) (string, bool)

// load reads the settings with environment; names are all the variables of the environment.
func load(environment lookup, names []string) (Settings, error) {
	var settings Settings
	var err error
	if err = refuseLegacy(environment); err != nil {
		return Settings{}, err
	}
	if err = refuseInvalidIndexedNames(environment, names); err != nil {
		return Settings{}, err
	}
	if settings.Cluster, err = environment.required("COLLECTOR_CLUSTER_NAME"); err != nil {
		return Settings{}, err
	}
	if !telemetry.ValidName(settings.Cluster) {
		return Settings{}, errors.New("COLLECTOR_CLUSTER_NAME must be a valid Kubernetes name")
	}
	if settings.Namespaces, err = environment.namespaces("COLLECTOR_KUBERNETES_NAMESPACES"); err != nil {
		return Settings{}, err
	}
	if len(settings.Namespaces) == 0 {
		return Settings{}, errors.New("COLLECTOR_KUBERNETES_NAMESPACES needs at least one namespace")
	}
	kubeURL := environment.text("COLLECTOR_KUBERNETES_URL", defaultKubeAPIURL)
	if settings.KubeAPIURL, err = baseURL("COLLECTOR_KUBERNETES_URL", kubeURL); err != nil {
		return Settings{}, err
	}
	settings.KubeTokenPath = environment.text("COLLECTOR_KUBERNETES_TOKEN_FILE", defaultKubeTokenPath)
	settings.KubeCAPath = environment.text("COLLECTOR_KUBERNETES_CA_FILE", defaultKubeCAPath)
	if settings.MetricsEnabled, err = environment.switchValue("COLLECTOR_METRICS_ENABLED", true); err != nil {
		return Settings{}, err
	}
	if settings.SelfMetricsEnabled, err = environment.switchValue("COLLECTOR_SELF_METRICS_ENABLED", true); err != nil {
		return Settings{}, err
	}
	_, centralURLPresent := environment("COLLECTOR_CENTRAL_URL")
	centralConfigured := centralURLPresent ||
		environment.text("COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", "") != ""
	if !centralConfigured {
		if err = refuseStandalone(environment); err != nil {
			return Settings{}, err
		}
	}
	if err = environment.integers(&settings); err != nil {
		return Settings{}, err
	}
	if settings.REST, err = environment.rest(); err != nil {
		return Settings{}, err
	}
	if settings.Kafka, err = environment.kafka(); err != nil {
		return Settings{}, err
	}
	switch {
	case settings.REST != nil && settings.Kafka != nil:
		return Settings{}, errors.New("set either COLLECTOR_CENTRAL_URL (REST) or " +
			"COLLECTOR_KAFKA_BOOTSTRAP_SERVERS (Kafka), not both")
	}
	if err = environment.signals(&settings); err != nil {
		return Settings{}, err
	}
	if err = environment.tracesReceiver(&settings); err != nil {
		return Settings{}, err
	}
	if settings.Traces != nil && (settings.Traces.Port == settings.HealthPort ||
		(settings.Traces.GRPCPort != 0 && settings.Traces.GRPCPort == settings.HealthPort)) {
		return Settings{}, errors.New("COLLECTOR_HEALTH_PORT must differ from COLLECTOR_TRACES_PORT")
	}
	if settings.Traces != nil && settings.Traces.GRPCPort != 0 && settings.Traces.GRPCPort == settings.Traces.Port {
		return Settings{}, errors.New("COLLECTOR_TRACES_GRPC_PORT must differ from COLLECTOR_TRACES_PORT")
	}
	if err = environment.export(&settings); err != nil {
		return Settings{}, err
	}
	if settings.REST == nil && settings.Kafka == nil && settings.Export == nil {
		return Settings{}, errors.New("set REST, Kafka or an export URL: COLLECTOR_CENTRAL_URL, " +
			"COLLECTOR_KAFKA_BOOTSTRAP_SERVERS, COLLECTOR_LOGS_EXPORT_URL, " +
			"COLLECTOR_TRACES_EXPORT_URL or COLLECTOR_METRICS_EXPORT_URL")
	}
	if settings.Resources, err = environment.resources(); err != nil {
		return Settings{}, err
	}
	if settings.REST == nil && settings.Kafka == nil && settings.Resources != nil {
		return Settings{}, errors.New("COLLECTOR_RESOURCES_ENABLED is refused without a central instance: " +
			"resource state is not exported")
	}
	if err = environment.discovery(&settings); err != nil {
		return Settings{}, err
	}
	settings.UnknownNames = unknownNames(names)
	if len(settings.UnknownNames) > 0 {
		return Settings{}, fmt.Errorf("unknown collector settings: %s", strings.Join(settings.UnknownNames, ","))
	}
	return settings, nil
}

func refuseStandalone(environment lookup) error {
	for _, name := range []string{
		"COLLECTOR_CENTRAL_OTLP_URL", "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE", "COLLECTOR_CENTRAL_TOKEN_FILE",
		"COLLECTOR_DELIVERY_BATCH_SIZE", "COLLECTOR_DELIVERY_MAX_AGE",
	} {
		if _, ok := environment(name); ok {
			return fmt.Errorf("%s is refused without a central instance", name)
		}
	}
	return nil
}

// legacyNames maps the names used until 2026-12 to the ones that replaced them (ADR-0020).
var legacyNames = []struct{ old, new string }{
	{"COLLECTOR_CLUSTER", "COLLECTOR_CLUSTER_NAME"},
	{"COLLECTOR_NAMESPACES", "COLLECTOR_KUBERNETES_NAMESPACES"},
	{"COLLECTOR_KUBE_API_URL", "COLLECTOR_KUBERNETES_URL"},
	{"COLLECTOR_KUBE_TOKEN_PATH", "COLLECTOR_KUBERNETES_TOKEN_FILE"},
	{"COLLECTOR_KUBE_CA_PATH", "COLLECTOR_KUBERNETES_CA_FILE"},
	{"COLLECTOR_CENTRAL_TOKEN_PATH", "COLLECTOR_CENTRAL_TOKEN_FILE"},
	{"COLLECTOR_OTLP_URL", "COLLECTOR_CENTRAL_OTLP_URL"},
	{"COLLECTOR_OTLP_TOKEN_PATH", "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE"},
	{"COLLECTOR_SAMPLING_INTERVAL_SECONDS", "COLLECTOR_METRICS_INTERVAL"},
	{"COLLECTOR_MAX_CACHE_ITEMS", "COLLECTOR_METRICS_MAX_OBJECTS"},
	{"COLLECTOR_MAX_BATCH_ITEMS", "COLLECTOR_DELIVERY_BATCH_SIZE"},
	{"COLLECTOR_BUFFER_SECONDS", "COLLECTOR_DELIVERY_MAX_AGE"},
	{"COLLECTOR_LOG_NAMESPACES", "COLLECTOR_LOGS_NAMESPACES"},
	{"COLLECTOR_LOG_MAX_CYCLE_KB", "COLLECTOR_LOGS_MAX_SIZE"},
	{"COLLECTOR_TRACE_NAMESPACES", "COLLECTOR_TRACES_NAMESPACES"},
	{"COLLECTOR_TRACE_PORT", "COLLECTOR_TRACES_PORT"},
	{"COLLECTOR_RESOURCES", "COLLECTOR_RESOURCES_KINDS"},
	{"COLLECTOR_RESOURCES_INTERVAL_SECONDS", "COLLECTOR_RESOURCES_INTERVAL"},
	{"COLLECTOR_EXPORT_METRICS_URL", "COLLECTOR_METRICS_EXPORT_URL"},
	{"COLLECTOR_EXPORT_LOGS_URL", "COLLECTOR_LOGS_EXPORT_URL"},
	{"COLLECTOR_EXPORT_TRACES_URL", "COLLECTOR_TRACES_EXPORT_URL"},
	{"COLLECTOR_EXPORT_AUTH_PATH", "COLLECTOR_EXPORT_AUTHORIZATION_FILE"},
	{"COLLECTOR_EXPORT_CA_PATH", "COLLECTOR_EXPORT_CA_FILE"},
	{"COLLECTOR_KAFKA_PASSWORD_PATH", "COLLECTOR_KAFKA_PASSWORD_FILE"},
	{"COLLECTOR_KAFKA_CA_PATH", "COLLECTOR_KAFKA_CA_FILE"},
}

func refuseLegacy(environment lookup) error {
	var refused []string
	for _, item := range legacyNames {
		if _, ok := environment(item.old); ok {
			refused = append(refused, fmt.Sprintf("%s -> %s", item.old, item.new))
		}
	}
	if len(refused) > 0 {
		return fmt.Errorf("old collector settings are not supported: %s", strings.Join(refused, "; "))
	}
	return nil
}

// knownNames holds every setting, so that a misspelled one is noticed.
var knownNames = func() map[string]bool {
	result := map[string]bool{}
	for _, name := range []string{
		"COLLECTOR_CLUSTER_NAME", "COLLECTOR_KUBERNETES_NAMESPACES", "COLLECTOR_KUBERNETES_URL",
		"COLLECTOR_KUBERNETES_TOKEN_FILE", "COLLECTOR_KUBERNETES_CA_FILE", "COLLECTOR_CENTRAL_URL",
		"COLLECTOR_CENTRAL_TOKEN_FILE", "COLLECTOR_CENTRAL_OTLP_URL", "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE",
		"COLLECTOR_METRICS_INTERVAL", "COLLECTOR_METRICS_MAX_OBJECTS", "COLLECTOR_DELIVERY_BATCH_SIZE",
		"COLLECTOR_METRICS_ENABLED",
		"COLLECTOR_SELF_METRICS_ENABLED",
		"COLLECTOR_DELIVERY_MAX_AGE", "COLLECTOR_LOGS_ENABLED", "COLLECTOR_LOGS_NAMESPACES",
		"COLLECTOR_LOGS_MAX_SIZE", "COLLECTOR_LOGS_EXCLUDE_CONTAINERS", "COLLECTOR_LOGS_EXCLUDE_PODS",
		"COLLECTOR_LOGS_MIN_LEVEL", "COLLECTOR_TRACES_ENABLED", "COLLECTOR_TRACES_NAMESPACES",
		"COLLECTOR_TRACES_PORT", "COLLECTOR_TRACES_GRPC_PORT", "COLLECTOR_TRACES_TOKEN_FILE",
		"COLLECTOR_TRACES_SAMPLING_PERCENT", "COLLECTOR_RESOURCES_ENABLED", "COLLECTOR_RESOURCES_KINDS",
		"COLLECTOR_RESOURCES_INTERVAL", "COLLECTOR_RESOURCES_VOLUME_USAGE_URL",
		"COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE", "COLLECTOR_LOGS_EXPORT_URL", "COLLECTOR_TRACES_EXPORT_URL",
		"COLLECTOR_METRICS_EXPORT_URL", "COLLECTOR_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_EXPORT_CA_FILE",
		"COLLECTOR_EXPORT_TENANT", "COLLECTOR_EXPORT_ALLOW_EXTERNAL", "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS",
		"COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_TRACES_EXPORT_AUTHORIZATION_FILE",
		"COLLECTOR_METRICS_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_LOGS_EXPORT_TENANT",
		"COLLECTOR_TRACES_EXPORT_TENANT", "COLLECTOR_METRICS_EXPORT_TENANT",
		"COLLECTOR_KAFKA_USERNAME", "COLLECTOR_KAFKA_PASSWORD_FILE", "COLLECTOR_KAFKA_CA_FILE",
		"COLLECTOR_KAFKA_SASL_MECHANISM", "COLLECTOR_KAFKA_ALLOW_PLAINTEXT",
		"COLLECTOR_HEALTH_PORT",
	} {
		result[name] = true
	}
	properties := []string{"AUTHORIZATION_FILE", "TENANT", "CA_FILE", "CLIENT_CERTIFICATE_FILE", "CLIENT_KEY_FILE", "HEADERS_FILE", "QUEUE_DIRECTORY", "TIMEOUT", "RETRY_ENABLED", "RETRY_INITIAL_INTERVAL", "RETRY_MAX_INTERVAL", "RETRY_MAX_ELAPSED_TIME", "COMPRESSION", "QUEUE_MAX_SIZE", "SENDERS", "ALLOW_EXTERNAL"}
	for _, signal := range []string{"LOGS", "TRACES", "METRICS"} {
		properties := deliveryProperties(signal, properties)
		for _, property := range properties {
			result["COLLECTOR_"+signal+"_EXPORT_"+property] = true
		}
		for index := 0; index < 4; index++ {
			for _, property := range append([]string{"URL"}, properties...) {
				result["COLLECTOR_"+signal+"_EXPORT_"+strconv.Itoa(index)+"_"+property] = true
			}
		}
	}
	result["COLLECTOR_EXPORT_MEMORY_MAX_SIZE"] = true
	for _, property := range deliveryProperties("LOGS", properties) {
		result["COLLECTOR_EXPORT_"+property] = true
	}
	return result
}()

// unknownNames returns bounded, sanitized names. Kubernetes itself creates Service-link variables.
func unknownNames(names []string) []string {
	var result []string
	for _, name := range slices.Sorted(slices.Values(names)) {
		if strings.HasPrefix(name, "COLLECTOR_") && !knownNames[name] && !isServiceLink(name) && len(result) < maxUnknownNames {
			result = append(result, telemetry.SanitizeLabel(name, 128))
		}
	}
	return result
}

func isServiceLink(name string) bool {
	return name == "COLLECTOR_SERVICE_HOST" || name == "COLLECTOR_SERVICE_PORT" ||
		strings.HasPrefix(name, "COLLECTOR_SERVICE_PORT_") || name == "COLLECTOR_PORT" ||
		strings.HasPrefix(name, "COLLECTOR_PORT_")
}
func (environment lookup) resources() (*Resources, error) {
	enabled, err := environment.switchValue("COLLECTOR_RESOURCES_ENABLED", false)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, environment.refuseWithout("COLLECTOR_RESOURCES_ENABLED", "COLLECTOR_RESOURCES_KINDS",
			"COLLECTOR_RESOURCES_INTERVAL", "COLLECTOR_RESOURCES_VOLUME_USAGE_URL", "COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE")
	}
	raw := environment.text("COLLECTOR_RESOURCES_KINDS", "all")
	allowed := []string{"persistentvolumeclaims", "ingresses", "routes", "services", "deployments", "statefulsets",
		"daemonsets", "horizontalpodautoscalers", "cronjobs", "resourcequotas", "jobs", "poddisruptionbudgets", "deploymentconfigs", "builds", "imagestreams", "certificates", "httproutes"}
	seen := map[string]bool{}
	var kinds []string
	if strings.EqualFold(raw, "all") {
		kinds = append(kinds, allowed...)
	} else {
		for item := range strings.SplitSeq(raw, ",") {
			item = strings.ToLower(strings.TrimSpace(item))
			if item == "" || seen[item] {
				continue
			}
			if !slices.Contains(allowed, item) {
				return nil, errors.New("COLLECTOR_RESOURCES_KINDS contains an unsupported kind")
			}
			seen[item] = true
			kinds = append(kinds, item)
		}
	}
	if len(kinds) == 0 {
		return nil, errors.New("COLLECTOR_RESOURCES_KINDS must name at least one kind")
	}
	interval, err := environment.duration("COLLECTOR_RESOURCES_INTERVAL", 5*time.Minute, time.Minute, time.Hour)
	if err != nil {
		return nil, err
	}
	resources := &Resources{Kinds: kinds, Interval: interval}
	return resources, environment.volumeUsage(resources)
}

// volumeUsage reads where to ask how full the claims are.
func (environment lookup) volumeUsage(resources *Resources) error {
	const urlName, caName = "COLLECTOR_RESOURCES_VOLUME_USAGE_URL", "COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE"
	raw := environment.text(urlName, "")
	if raw == "" {
		if _, ok := environment(caName); ok {
			return errors.New(caName + " has no effect without " + urlName)
		}
		return nil
	}
	if !slices.Contains(resources.Kinds, "persistentvolumeclaims") {
		return errors.New(urlName + " has no effect without persistentvolumeclaims in COLLECTOR_RESOURCES_KINDS")
	}
	var err error
	if resources.VolumeUsageURL, err = baseURL(urlName, raw); err != nil {
		return err
	}
	if !strings.HasPrefix(resources.VolumeUsageURL, "https://") {
		return errors.New(urlName + " must be https: the request carries the service account token")
	}
	resources.VolumeUsageCAPath = environment.text(caName, defaultServiceCAPath)
	return nil
}
func (environment lookup) export(settings *Settings) error {
	var result Export
	result.AuthPath = environment.text("COLLECTOR_EXPORT_AUTHORIZATION_FILE", "")
	result.CAPath = environment.text("COLLECTOR_EXPORT_CA_FILE", "")
	result.Tenant = environment.text("COLLECTOR_EXPORT_TENANT", "")
	configured := false
	properties := []string{"AUTHORIZATION_FILE", "TENANT", "CA_FILE", "CLIENT_CERTIFICATE_FILE", "CLIENT_KEY_FILE", "HEADERS_FILE", "QUEUE_DIRECTORY", "TIMEOUT", "RETRY_ENABLED", "RETRY_INITIAL_INTERVAL", "RETRY_MAX_INTERVAL", "RETRY_MAX_ELAPSED_TIME", "COMPRESSION", "QUEUE_MAX_SIZE", "SENDERS", "ALLOW_EXTERNAL"}
	propertyValue := func(destinationName, signalName, sharedName, fallback string) (string, string) {
		for _, name := range []string{destinationName, signalName, sharedName} {
			if value, ok := environment(name); ok && strings.TrimSpace(value) != "" {
				return strings.TrimSpace(value), name
			}
		}
		return fallback, ""
	}
	parseDestination := func(destination Destination, resolve func(string, string) (string, string), settingPrefix string) (Destination, error) {
		var settingName string
		resolve = withSignalDefaults(resolve, signalOf(settingPrefix))
		timeoutRaw, timeoutName := resolve("TIMEOUT", "30s")
		destination.Timeout, _ = time.ParseDuration(timeoutRaw)
		if parsed, parseError := time.ParseDuration(timeoutRaw); parseError != nil || parsed < time.Second || parsed > time.Minute {
			if timeoutName == "" {
				timeoutName = settingPrefix + "TIMEOUT"
			}
			return Destination{}, fmt.Errorf("%s must be a duration from 1s to 1m", timeoutName)
		}
		destination.Timeout, _ = time.ParseDuration(timeoutRaw)
		enabledRaw, enabledName := resolve("RETRY_ENABLED", "true")
		if enabledRaw != "true" && enabledRaw != "false" {
			if enabledName == "" {
				enabledName = settingPrefix + "RETRY_ENABLED"
			}
			return Destination{}, fmt.Errorf("%s must be true or false", enabledName)
		}
		destination.RetryEnabled = enabledRaw == "true"
		initialRaw, initialName := resolve("RETRY_INITIAL_INTERVAL", "5s")
		maxRaw, maxName := resolve("RETRY_MAX_INTERVAL", "30s")
		elapsedRaw, elapsedName := resolve("RETRY_MAX_ELAPSED_TIME", "5m")
		initial, initialError := time.ParseDuration(initialRaw)
		maximum, maximumError := time.ParseDuration(maxRaw)
		elapsed, elapsedError := time.ParseDuration(elapsedRaw)
		if initialError != nil || initial < 500*time.Millisecond || initial > time.Minute {
			if initialName == "" {
				initialName = settingPrefix + "RETRY_INITIAL_INTERVAL"
			}
			return Destination{}, fmt.Errorf("%s must be a duration from 500ms to 1m", initialName)
		}
		if maximumError != nil || maximum < initial || maximum > 5*time.Minute {
			if maxName == "" {
				maxName = settingPrefix + "RETRY_MAX_INTERVAL"
			}
			return Destination{}, fmt.Errorf("%s must be at least the initial interval and at most 5m", maxName)
		}
		if elapsedError != nil || elapsed < 0 || elapsed > 24*time.Hour {
			if elapsedName == "" {
				elapsedName = settingPrefix + "RETRY_MAX_ELAPSED_TIME"
			}
			return Destination{}, fmt.Errorf("%s must be 0s or a duration up to 24h", elapsedName)
		}
		destination.RetryInitialInterval, destination.RetryMaxInterval, destination.RetryMaxElapsedTime = initial, maximum, elapsed
		destination.Compression, settingName = resolve("COMPRESSION", "gzip")
		if destination.Compression != "none" && destination.Compression != "gzip" {
			if settingName == "" {
				settingName = settingPrefix + "COMPRESSION"
			}
			return Destination{}, fmt.Errorf("%s must be none or gzip", settingName)
		}
		sendersRaw, sendersName := resolve("SENDERS", "4")
		senders, sendersError := strconv.Atoi(sendersRaw)
		if sendersError != nil || senders < 1 || senders > 16 {
			if sendersName == "" {
				sendersName = settingPrefix + "SENDERS"
			}
			return Destination{}, fmt.Errorf("%s must be from 1 to 16", sendersName)
		}
		destination.Senders = senders
		queueRaw, queueName := resolve("QUEUE_MAX_SIZE", "4MB")
		queueSize, parseError := parseSize(queueRaw)
		if parseError != nil || queueSize < 256<<10 || queueSize > 1<<30 {
			if queueName == "" {
				queueName = "COLLECTOR_EXPORT_QUEUE_MAX_SIZE"
			}
			return Destination{}, fmt.Errorf("%s must be a size from 256KB to 1GB", queueName)
		}
		destination.QueueMaxSize = queueSize
		queueDirectory, queueDirectoryName := resolve("QUEUE_DIRECTORY", "")
		if len(queueDirectory) > 4096 || strings.IndexByte(queueDirectory, 0) >= 0 {
			if queueDirectoryName == "" {
				queueDirectoryName = settingPrefix + "QUEUE_DIRECTORY"
			}
			return Destination{}, fmt.Errorf("%s is invalid", queueDirectoryName)
		}
		destination.QueueDirectory = queueDirectory
		allowRaw, allowName := resolve("ALLOW_EXTERNAL", "false")
		if allowRaw != "true" && allowRaw != "false" {
			if allowName == "" {
				allowName = settingPrefix + "ALLOW_EXTERNAL"
			}
			return Destination{}, fmt.Errorf("%s must be true or false", allowName)
		}
		destination.AllowExternal = allowRaw == "true"
		destination, err := delivery(destination, resolve, settingPrefix)
		if err == nil && !destination.QueueBlockOnOverflow && signalOf(settingPrefix) == "TRACES" &&
			settings.Traces != nil && settings.REST == nil && settings.Kafka == nil {
			// Without a central instance the receiver answers the application once the destinations
			// admitted its spans: a queue that drops them when full would acknowledge lost spans.
			_, blockName := resolve("QUEUE_BLOCK_ON_OVERFLOW", "")
			return Destination{}, fmt.Errorf("%s must be true for traces without a central instance", blockName)
		}
		return destination, err
	}
	signals := []struct {
		word, singleURL, authorizationName, tenantName string
		enabled                                        bool
		legacyURL, legacyAuthorization, legacyTenant   *string
	}{
		{"LOGS", "COLLECTOR_LOGS_EXPORT_URL", "COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_LOGS_EXPORT_TENANT", settings.Logs != nil, &result.LogsURL, &result.LogsAuthorizationPath, &result.LogsTenant},
		{"TRACES", "COLLECTOR_TRACES_EXPORT_URL", "COLLECTOR_TRACES_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_TRACES_EXPORT_TENANT", settings.Traces != nil, &result.TracesURL, &result.TracesAuthorizationPath, &result.TracesTenant},
		{"METRICS", "COLLECTOR_METRICS_EXPORT_URL", "COLLECTOR_METRICS_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_METRICS_EXPORT_TENANT", settings.MetricsEnabled, &result.MetricsURL, &result.MetricsAuthorizationPath, &result.MetricsTenant},
	}
	for signalIndex, signal := range signals {
		properties := deliveryProperties(signal.word, properties)
		*signal.legacyAuthorization = environment.text(signal.authorizationName, "")
		*signal.legacyTenant = environment.text(signal.tenantName, "")
		singlePresent := false
		if _, singlePresent = environment(signal.singleURL); singlePresent {
			if !signal.enabled {
				return fmt.Errorf("%s has no effect without %s", signal.singleURL, strings.Replace(signal.singleURL, "_EXPORT_URL", "_ENABLED", 1))
			}
		}
		indexed := make([]Destination, 0, 4)
		indexedNames := []string{}
		for index := 0; index < 4; index++ {
			prefix := "COLLECTOR_" + signal.word + "_EXPORT_" + strconv.Itoa(index) + "_"
			urlName := prefix + "URL"
			urlValue, urlPresent := environment(urlName)
			for _, property := range properties {
				name := prefix + property
				if _, present := environment(name); present && !urlPresent {
					return fmt.Errorf("%s has no effect without %s", name, urlName)
				}
			}
			if !urlPresent {
				continue
			}
			if !signal.enabled {
				return fmt.Errorf("%s has no effect without %s", urlName, strings.Replace(signal.singleURL, "_EXPORT_URL", "_ENABLED", 1))
			}
			if len(indexed) != index {
				return fmt.Errorf("%s requires contiguous destination indexes starting at 0", urlName)
			}
			if singlePresent {
				return fmt.Errorf("%s and %s cannot be used together", signal.singleURL, urlName)
			}
			parsed, err := baseURL(urlName, urlValue)
			if err != nil {
				return err
			}
			destination := Destination{URL: parsed}
			resolved := func(property, fallback string) (string, string) {
				return propertyValue(prefix+property, "COLLECTOR_"+signal.word+"_EXPORT_"+property, "COLLECTOR_EXPORT_"+property, fallback)
			}
			var authorizationSetting string
			destination.AuthorizationPath, authorizationSetting = resolved("AUTHORIZATION_FILE", "")
			destination.AuthorizationSetting = authorizationSetting
			destination.Tenant, _ = resolved("TENANT", "")
			destination.CAPath, _ = resolved("CA_FILE", "")
			destination.ClientCertificatePath, _ = resolved("CLIENT_CERTIFICATE_FILE", "")
			destination.ClientKeyPath, _ = resolved("CLIENT_KEY_FILE", "")
			destination.HeadersPath, _ = resolved("HEADERS_FILE", "")
			destination.QueueDirectory, _ = resolved("QUEUE_DIRECTORY", "")
			var parseError error
			destination, parseError = parseDestination(destination, resolved, prefix)
			if parseError != nil {
				return parseError
			}
			if destination.ClientCertificatePath == "" && destination.ClientKeyPath != "" {
				return errors.New(prefix + "CLIENT_KEY_FILE requires " + prefix + "CLIENT_CERTIFICATE_FILE")
			}
			if destination.ClientCertificatePath != "" && destination.ClientKeyPath == "" {
				return errors.New(prefix + "CLIENT_CERTIFICATE_FILE requires " + prefix + "CLIENT_KEY_FILE")
			}
			indexed = append(indexed, destination)
			indexedNames = append(indexedNames, urlName)
		}
		if singlePresent {
			raw := environment.text(signal.singleURL, "")
			var err error
			*signal.legacyURL, err = baseURL(signal.singleURL, raw)
			if err != nil {
				return err
			}
			destination := Destination{URL: *signal.legacyURL}
			resolve := func(property, fallback string) string {
				value, _ := propertyValue("", "COLLECTOR_"+signal.word+"_EXPORT_"+property, "COLLECTOR_EXPORT_"+property, fallback)
				return value
			}
			destination.AuthorizationPath, destination.AuthorizationSetting = propertyValue("", "COLLECTOR_"+signal.word+"_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_EXPORT_AUTHORIZATION_FILE", "")
			destination.Tenant = resolve("TENANT", "")
			destination.CAPath = resolve("CA_FILE", "")
			destination.ClientCertificatePath = resolve("CLIENT_CERTIFICATE_FILE", "")
			destination.ClientKeyPath = resolve("CLIENT_KEY_FILE", "")
			destination.HeadersPath = resolve("HEADERS_FILE", "")
			destination.QueueDirectory = resolve("QUEUE_DIRECTORY", "")
			var parseError error
			destination, parseError = parseDestination(destination, func(property, fallback string) (string, string) {
				return propertyValue("", "COLLECTOR_"+signal.word+"_EXPORT_"+property, "COLLECTOR_EXPORT_"+property, fallback)
			}, "COLLECTOR_"+signal.word+"_EXPORT_")
			if parseError != nil {
				return parseError
			}
			if destination.ClientCertificatePath == "" && destination.ClientKeyPath != "" {
				return errors.New("COLLECTOR_" + signal.word + "_EXPORT_CLIENT_KEY_FILE requires COLLECTOR_" + signal.word + "_EXPORT_CLIENT_CERTIFICATE_FILE")
			}
			if destination.ClientCertificatePath != "" && destination.ClientKeyPath == "" {
				return errors.New("COLLECTOR_" + signal.word + "_EXPORT_CLIENT_CERTIFICATE_FILE requires COLLECTOR_" + signal.word + "_EXPORT_CLIENT_KEY_FILE")
			}
			indexed = []Destination{destination}
			indexedNames = []string{signal.singleURL}
			configured = true
		} else if len(indexed) > 0 {
			if len(indexed) != len(indexedNames) || len(indexed) > 4 {
				return fmt.Errorf("invalid indexed export settings for %s", signal.word)
			}
			configured = true
		}
		if len(indexed) > 0 {
			seen := map[string]string{}
			for destinationIndex, destination := range indexed {
				key := destination.URL + "\x00" + destination.Tenant
				if previousName, ok := seen[key]; ok {
					return fmt.Errorf("duplicate URL and tenant in %s and %s", indexedNames[destinationIndex], previousName)
				}
				seen[key] = indexedNames[destinationIndex]
			}
			result.Destinations[signalIndex] = indexed
		} else {
			for _, property := range properties {
				name := "COLLECTOR_" + signal.word + "_EXPORT_" + property
				if _, present := environment(name); present {
					return fmt.Errorf("%s has no effect without an export URL", name)
				}
			}
		}
	}
	allow, err := environment.switchValue("COLLECTOR_EXPORT_ALLOW_EXTERNAL", false)
	if err != nil {
		return err
	}
	result.AllowExternal = allow
	if err := environment.deliveryLimits(&result, configured); err != nil {
		return err
	}
	if !configured {
		if result.AuthPath != "" || result.CAPath != "" || result.Tenant != "" || result.AllowExternal ||
			result.LogsAuthorizationPath != "" || result.TracesAuthorizationPath != "" || result.MetricsAuthorizationPath != "" ||
			result.LogsTenant != "" || result.TracesTenant != "" || result.MetricsTenant != "" ||
			environment.text("COLLECTOR_EXPORT_QUEUE_DIRECTORY", "") != "" ||
			environment.text("COLLECTOR_LOGS_EXPORT_QUEUE_DIRECTORY", "") != "" ||
			environment.text("COLLECTOR_TRACES_EXPORT_QUEUE_DIRECTORY", "") != "" ||
			environment.text("COLLECTOR_METRICS_EXPORT_QUEUE_DIRECTORY", "") != "" {
			return errors.New("export authentication, CA, tenant and external access settings have no " +
				"effect without an export URL")
		}
		return nil
	}
	for name, tenant := range map[string]string{
		"COLLECTOR_EXPORT_TENANT":         result.Tenant,
		"COLLECTOR_LOGS_EXPORT_TENANT":    result.LogsTenant,
		"COLLECTOR_TRACES_EXPORT_TENANT":  result.TracesTenant,
		"COLLECTOR_METRICS_EXPORT_TENANT": result.MetricsTenant,
	} {
		if len(tenant) > 256 || strings.ContainsFunc(tenant, func(runeValue rune) bool { return runeValue < 0x20 || runeValue > 0x7e }) {
			return fmt.Errorf("%s must be at most 256 printable ASCII characters", name)
		}
	}
	for signalIndex, destinations := range result.Destinations {
		for _, destination := range destinations {
			if len(destination.Tenant) > 256 || strings.ContainsFunc(destination.Tenant, func(runeValue rune) bool { return runeValue < 0x20 || runeValue > 0x7e }) {
				return fmt.Errorf("COLLECTOR_%s_EXPORT destination tenant must be at most 256 printable ASCII characters", []string{"LOGS", "TRACES", "METRICS"}[signalIndex])
			}
		}
	}
	settings.Export = &result
	return nil
}

func parseSize(raw string) (int, error) {
	digits := strings.TrimRight(raw, "KMBG")
	unit := raw[len(digits):]
	multiplier := map[string]int{"KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30}[unit]
	value, err := strconv.Atoi(digits)
	if err != nil || multiplier == 0 || value < 0 || value > math.MaxInt/multiplier {
		return 0, errors.New("invalid size")
	}
	return value * multiplier, nil
}

func refuseInvalidIndexedNames(environment lookup, names []string) error {
	for _, name := range names {
		for _, signal := range []string{"LOGS", "TRACES", "METRICS"} {
			prefix := "COLLECTOR_" + signal + "_EXPORT_"
			if !strings.HasPrefix(name, prefix) {
				continue
			}
			remainder := strings.TrimPrefix(name, prefix)
			indexText, _, hasProperty := strings.Cut(remainder, "_")
			if !hasProperty {
				continue
			}
			index, parseError := strconv.Atoi(indexText)
			if parseError == nil && index > 3 {
				if _, present := environment(name); present {
					return fmt.Errorf("%s is unsupported: destination indexes stop at 3", name)
				}
			}
		}
	}
	return nil
}

// refuseWithout is an error when one of names is set although the switch of its group is off.
func (environment lookup) refuseWithout(enabled string, names ...string) error {
	for _, name := range names {
		if _, ok := environment(name); ok {
			return fmt.Errorf("%s has no effect without %s=true", name, enabled)
		}
	}
	return nil
}

func (environment lookup) logs(monitored []string) (*Logs, error) {
	enabled, err := environment.switchValue("COLLECTOR_LOGS_ENABLED", false)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, environment.refuseWithout("COLLECTOR_LOGS_ENABLED", slices.Concat([]string{"COLLECTOR_LOGS_NAMESPACES", "COLLECTOR_LOGS_MAX_SIZE",
			"COLLECTOR_LOGS_EXCLUDE_CONTAINERS", "COLLECTOR_LOGS_EXCLUDE_PODS", "COLLECTOR_LOGS_MIN_LEVEL"}, logSourceVariables)...)
	}
	namespaces, err := environment.subset("COLLECTOR_LOGS_NAMESPACES", monitored)
	if err != nil {
		return nil, err
	}
	size, err := environment.size("COLLECTOR_LOGS_MAX_SIZE", 1<<20, 256<<10, 64<<20)
	if err != nil {
		return nil, err
	}
	containers, err := environment.logFilters("COLLECTOR_LOGS_EXCLUDE_CONTAINERS")
	if err != nil {
		return nil, err
	}
	pods, err := environment.logFilters("COLLECTOR_LOGS_EXCLUDE_PODS")
	if err != nil {
		return nil, err
	}
	level := strings.ToLower(environment.text("COLLECTOR_LOGS_MIN_LEVEL", ""))
	if level != "" && !slices.Contains([]string{"trace", "debug", "info", "warn", "error", "fatal"}, level) {
		return nil, errors.New("COLLECTOR_LOGS_MIN_LEVEL must be trace, debug, info, warn, error or fatal")
	}
	return environment.logSource(&Logs{Namespaces: namespaces, MaxBatchBytes: size, ExcludeContainers: containers, ExcludePods: pods, MinLevel: level})
}

func (environment lookup) traces(monitored []string) (*Traces, error) {
	enabled, err := environment.switchValue("COLLECTOR_TRACES_ENABLED", false)
	if err != nil {
		return nil, err
	}
	if !enabled {
		return nil, environment.refuseWithout("COLLECTOR_TRACES_ENABLED", "COLLECTOR_TRACES_NAMESPACES", "COLLECTOR_TRACES_PORT",
			"COLLECTOR_TRACES_GRPC_PORT", "COLLECTOR_TRACES_TOKEN_FILE", "COLLECTOR_TRACES_SAMPLING_PERCENT")
	}
	namespaces, err := environment.subset("COLLECTOR_TRACES_NAMESPACES", monitored)
	if err != nil {
		return nil, err
	}
	port, err := environment.integer("COLLECTOR_TRACES_PORT", 4318, 1024, math.MaxUint16)
	if err != nil {
		return nil, err
	}
	grpcPort, err := environment.integerOrOff("COLLECTOR_TRACES_GRPC_PORT", 4317, 1024, math.MaxUint16)
	if err != nil {
		return nil, err
	}
	percent, err := environment.samplingPercent("COLLECTOR_TRACES_SAMPLING_PERCENT")
	if err != nil {
		return nil, err
	}
	return &Traces{Namespaces: namespaces, Port: port, GRPCPort: grpcPort,
		TokenPath: environment.text("COLLECTOR_TRACES_TOKEN_FILE", ""), SamplingPercent: percent}, nil
}

// signals reads the optional logs and traces, and the receiver they share.
func (environment lookup) signals(settings *Settings) error {
	var err error
	if settings.Logs, err = environment.logs(settings.Namespaces); err != nil {
		return err
	}
	if err = environment.logsProcessing(settings.Logs); err != nil {
		return err
	}
	if settings.Traces, err = environment.traces(settings.Namespaces); err != nil {
		return err
	}
	rawURL := environment.text("COLLECTOR_CENTRAL_OTLP_URL", "")
	if settings.REST == nil && settings.Kafka == nil {
		if settings.Logs != nil && !environment.hasExportURL("LOGS") {
			return errors.New("COLLECTOR_LOGS_ENABLED needs COLLECTOR_LOGS_EXPORT_URL without a central instance")
		}
		if settings.Traces != nil && !environment.hasExportURL("TRACES") {
			return errors.New("COLLECTOR_TRACES_ENABLED needs COLLECTOR_TRACES_EXPORT_URL without a central instance")
		}
		if settings.MetricsEnabled && !environment.hasExportURL("METRICS") {
			if environment.text("COLLECTOR_METRICS_ENABLED", "") != "" {
				return errors.New("COLLECTOR_METRICS_ENABLED needs COLLECTOR_METRICS_EXPORT_URL without a central instance")
			}
			settings.MetricsEnabled = false // on only by default, and there is nowhere to send them
		}
		return nil
	}
	switch {
	case settings.Logs == nil && settings.Traces == nil:
		if _, ok := environment("COLLECTOR_CENTRAL_OTLP_URL"); ok {
			return errors.New("COLLECTOR_CENTRAL_OTLP_URL has no effect without COLLECTOR_LOGS_ENABLED or " +
				"COLLECTOR_TRACES_ENABLED")
		}
		if _, ok := environment("COLLECTOR_CENTRAL_OTLP_TOKEN_FILE"); ok {
			return errors.New("COLLECTOR_CENTRAL_OTLP_TOKEN_FILE has no effect without COLLECTOR_LOGS_ENABLED or " +
				"COLLECTOR_TRACES_ENABLED")
		}
		return nil
	case rawURL == "":
		return errors.New("COLLECTOR_CENTRAL_OTLP_URL is required to send logs or traces")
	}
	receiver, err := baseURL("COLLECTOR_CENTRAL_OTLP_URL", rawURL)
	if err != nil {
		return err
	}
	token := environment.text("COLLECTOR_CENTRAL_OTLP_TOKEN_FILE", "")
	if token == "" && settings.REST != nil {
		token = settings.REST.TokenPath // the cluster has one token
	}
	if token == "" {
		return errors.New("COLLECTOR_CENTRAL_OTLP_TOKEN_FILE is required with COLLECTOR_CENTRAL_OTLP_URL")
	}
	settings.OTLP = &OTLP{URL: receiver, TokenPath: token}
	return nil
}

// subset reads a list that may only name monitored namespaces. Without the variable it is all of them.
func (environment lookup) subset(name string, monitored []string) ([]string, error) {
	if _, ok := environment(name); !ok {
		return monitored, nil
	}
	items, err := environment.namespaces(name)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, errors.New(name + " is empty: leave it out to use every monitored namespace")
	}
	for _, item := range items {
		if !slices.Contains(monitored, item) {
			return nil, errors.New(name + " must only hold namespaces that are in COLLECTOR_KUBERNETES_NAMESPACES")
		}
	}
	return items, nil
}
func (environment lookup) text(name, fallback string) string {
	if value, ok := environment(name); ok && strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return fallback
}

func (environment lookup) switchValue(name string, fallback bool) (bool, error) {
	raw, ok := environment(name)
	if !ok {
		return fallback, nil
	}
	if raw == "true" {
		return true, nil
	}
	if raw == "false" {
		return false, nil
	}
	return false, fmt.Errorf("%s must be true or false", name)
}

func (environment lookup) required(name string) (string, error) {
	value := environment.text(name, "")
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

func (environment lookup) integer(name string, fallback, low, high int) (int, error) {
	raw, ok := environment(name)
	if !ok {
		return fallback, nil
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("%s must be an integer from %d to %d", name, low, high)
	}
	return value, nil
}

func (environment lookup) integerOrOff(name string, fallback, low, high int) (int, error) {
	if raw, ok := environment(name); ok && strings.TrimSpace(raw) == "0" {
		return 0, nil
	}
	return environment.integer(name, fallback, low, high)
}

func (environment lookup) samplingPercent(name string) (uint16, error) {
	raw := environment.text(name, "100")
	parts := strings.Split(raw, ".")
	if len(parts) > 2 || raw == "" || strings.HasPrefix(raw, "+") || strings.HasPrefix(raw, "-") {
		return 0, fmt.Errorf("%s must be from 0 to 100 with at most two decimals", name)
	}
	whole, err := strconv.Atoi(parts[0])
	if err != nil || whole < 0 || whole > 100 {
		return 0, fmt.Errorf("%s must be from 0 to 100 with at most two decimals", name)
	}
	decimals := ""
	if len(parts) == 2 {
		decimals = parts[1]
	}
	if len(decimals) > 2 || (decimals != "" && strings.Trim(decimals, "0123456789") != "") {
		return 0, fmt.Errorf("%s must be from 0 to 100 with at most two decimals", name)
	}
	for len(decimals) < 2 {
		decimals += "0"
	}
	value, _ := strconv.Atoi(decimals)
	if whole == 100 && value != 0 {
		return 0, fmt.Errorf("%s must be from 0 to 100 with at most two decimals", name)
	}
	return uint16(whole*100 + value), nil
}

func (environment lookup) logFilters(name string) ([]string, error) {
	if _, ok := environment(name); !ok {
		return nil, nil
	}
	var result []string
	seen := map[string]bool{}
	for item := range strings.SplitSeq(environment.text(name, ""), ",") {
		item = strings.TrimSpace(item)
		if item == "" || seen[item] {
			continue
		}
		nameToValidate := strings.TrimSuffix(item, "*")
		valid := telemetry.ValidName(nameToValidate)
		if strings.HasSuffix(item, "*") && nameToValidate != "" {
			valid = telemetry.ValidName(nameToValidate + "x")
		}
		if strings.Contains(item, "*") && !strings.HasSuffix(item, "*") || !valid {
			return nil, errors.New(name + " must hold Kubernetes names or names ending in *")
		}
		seen[item] = true
		result = append(result, item)
	}
	if len(result) > 50 {
		return nil, errors.New(name + " accepts at most 50 entries")
	}
	return result, nil
}

// duration reads a whole number with a unit: 30s, 5m or 1h.
func (environment lookup) duration(name string, fallback, low, high time.Duration) (time.Duration, error) {
	value, ok, err := environment.quantity(name, map[string]int64{
		"s": int64(time.Second), "m": int64(time.Minute), "h": int64(time.Hour),
	}, int64(low), int64(high))
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration from %s to %s, for example 60s", name, low, high)
	}
	if !ok {
		return fallback, nil
	}
	return time.Duration(value), nil
}

// size reads a whole number with a unit: 512KB or 4MB, where 1 KB is 1,024 bytes.
func (environment lookup) size(name string, fallback, low, high int) (int, error) {
	value, ok, err := environment.quantity(name, map[string]int64{"KB": 1 << 10, "MB": 1 << 20}, int64(low), int64(high))
	if err != nil {
		return 0, fmt.Errorf("%s must be a size from %dKB to %dMB, for example 4MB", name, low>>10, high>>20)
	}
	if !ok {
		return fallback, nil
	}
	return int(value), nil
}

var errQuantity = errors.New("not a number with a unit, or out of bounds")

// quantity reads digits followed by one of units. ok is false when the variable is not set.
func (environment lookup) quantity(name string, units map[string]int64, low, high int64) (value int64, ok bool, err error) {
	raw, ok := environment(name)
	if !ok {
		return 0, false, nil
	}
	digits := strings.TrimRight(raw, "KMBsmh")
	unit, known := units[raw[len(digits):]]
	// ParseUint takes no sign and no fraction.
	number, err := strconv.ParseUint(digits, 10, 32)
	if err != nil || !known || int64(number) > high/unit || int64(number)*unit < low {
		return 0, true, errQuantity
	}
	return int64(number) * unit, true, nil
}
func (environment lookup) integers(settings *Settings) error {
	interval, err := environment.duration("COLLECTOR_METRICS_INTERVAL", time.Minute, 15*time.Second, 5*time.Minute)
	if err != nil {
		return err
	}
	buffer, err := environment.duration("COLLECTOR_DELIVERY_MAX_AGE", 15*time.Minute, time.Minute, 24*time.Hour)
	if err != nil {
		return err
	}
	settings.SamplingInterval = interval
	settings.BufferFor = buffer
	if settings.HealthPort, err = environment.integer("COLLECTOR_HEALTH_PORT", 8081, 1024, math.MaxUint16); err != nil {
		return err
	}
	if settings.MaxCacheItems, err = environment.integer("COLLECTOR_METRICS_MAX_OBJECTS", 10_000, 1, 100_000); err != nil {
		return err
	}
	settings.MaxBatchItems, err = environment.integer("COLLECTOR_DELIVERY_BATCH_SIZE", 1_000, 1, 10_000)
	return err
}

// namespaces reads a comma-separated list. An empty one never means "every namespace".
func (environment lookup) namespaces(name string) ([]string, error) {
	var result []string
	seen := map[string]bool{}
	for item := range strings.SplitSeq(environment.text(name, ""), ",") {
		item = strings.TrimSpace(item)
		if item == "" || seen[item] {
			continue
		}
		if !telemetry.ValidName(item) {
			return nil, errors.New(name + " must hold valid Kubernetes names")
		}
		seen[item] = true
		result = append(result, item)
	}
	if len(result) > maxNamespaces {
		return nil, fmt.Errorf("%s accepts at most %d namespaces", name, maxNamespaces)
	}
	return result, nil
}

func (environment lookup) rest() (*REST, error) {
	rawURL := environment.text("COLLECTOR_CENTRAL_URL", "")
	tokenPath := environment.text("COLLECTOR_CENTRAL_TOKEN_FILE", "")
	switch {
	case rawURL == "" && tokenPath == "":
		return nil, nil
	case tokenPath == "":
		return nil, errors.New("COLLECTOR_CENTRAL_TOKEN_FILE is required with COLLECTOR_CENTRAL_URL")
	case rawURL == "":
		return nil, errors.New("COLLECTOR_CENTRAL_URL is required with COLLECTOR_CENTRAL_TOKEN_FILE")
	}
	central, err := baseURL("COLLECTOR_CENTRAL_URL", rawURL)
	if err != nil {
		return nil, err
	}
	return &REST{URL: central, TokenPath: tokenPath}, nil
}

func (environment lookup) kafka() (*Kafka, error) {
	const serversName = "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS"
	servers := environment.text(serversName, "")
	if servers == "" {
		return nil, nil
	}
	if len(servers) > 2048 {
		return nil, errors.New(serversName + " is too long")
	}
	kafka := &Kafka{CAPath: environment.text("COLLECTOR_KAFKA_CA_FILE", "")}
	for server := range strings.SplitSeq(servers, ",") {
		host, port, err := net.SplitHostPort(strings.TrimSpace(server))
		number, portErr := strconv.Atoi(port)
		if err != nil || host == "" || portErr != nil || number < 1 || number > math.MaxUint16 {
			return nil, errors.New(serversName + " must be a comma-separated list of host:port")
		}
		kafka.Brokers = append(kafka.Brokers, net.JoinHostPort(host, port))
	}
	kafka.Mechanism = environment.text("COLLECTOR_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
	if kafka.Mechanism != "SCRAM-SHA-256" && kafka.Mechanism != "SCRAM-SHA-512" {
		return nil, errors.New("COLLECTOR_KAFKA_SASL_MECHANISM must be SCRAM-SHA-256 or SCRAM-SHA-512")
	}
	var err error
	if kafka.Username, err = environment.required("COLLECTOR_KAFKA_USERNAME"); err != nil {
		return nil, err
	}
	if len(kafka.Username) > 256 {
		return nil, errors.New("COLLECTOR_KAFKA_USERNAME is too long")
	}
	allowPlaintext, err := environment.switchValue("COLLECTOR_KAFKA_ALLOW_PLAINTEXT", false)
	if err != nil {
		return nil, err
	}
	kafka.AllowPlaintext = allowPlaintext
	if kafka.AllowPlaintext && kafka.CAPath != "" {
		return nil, errors.New("COLLECTOR_KAFKA_CA_FILE has no effect with COLLECTOR_KAFKA_ALLOW_PLAINTEXT=true")
	}
	kafka.PasswordPath, err = environment.required("COLLECTOR_KAFKA_PASSWORD_FILE")
	if err != nil {
		return nil, err
	}
	return kafka, nil
}

// baseURL accepts scheme, host and path only: credentials in a URL would reach logs and proxies.
func baseURL(name, raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" {
		return "", fmt.Errorf("%s must be an http(s) URL", name)
	}
	if parsed.User != nil || strings.ContainsAny(raw, "?#") {
		return "", fmt.Errorf("%s must not have credentials, a query or a fragment", name)
	}
	return strings.TrimRight(raw, "/"), nil
}

// ReadSecret reads a mounted credential. Its errors never include the content.
func ReadSecret(path string) (string, error) {
	file, err := os.Open(path) // #nosec G304 -- the path is operator configuration
	if err != nil {
		return "", errors.New("credential file cannot be opened")
	}
	defer func() { _ = file.Close() }()
	raw, err := io.ReadAll(io.LimitReader(file, maxSecretBytes+1))
	if err != nil {
		return "", errors.New("credential file cannot be read")
	}
	if len(raw) > maxSecretBytes {
		return "", errors.New("credential file is too large")
	}
	secret := strings.TrimSpace(string(raw))
	if secret == "" {
		return "", errors.New("credential file is empty")
	}
	if strings.ContainsFunc(secret, func(runeValue rune) bool { return runeValue < 0x20 || runeValue == 0x7f }) {
		return "", errors.New("credential file holds more than one line or a control character")
	}
	return secret, nil
}
