package config

import (
	"errors"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The discovery modes.
const (
	DiscoveryWatch = "watch"
	DiscoveryPoll  = "poll"
)

// Discovery holds how Kubernetes objects are discovered and which metrics come from them, and the
// self-monitoring settings that go with them. Defaults are those of Grafana Alloy where Alloy has
// the setting.
type Discovery struct {
	// Mode is watch (list, then watch, like discovery.kubernetes) or poll (list every interval).
	Mode string
	// UpdateInterval is how often a changed inventory is published, at most.
	UpdateInterval time.Duration
	// Resync lists every watched source again after this long; zero never does, like Alloy.
	Resync time.Duration
	// MaxStreams bounds the open watches. The sources past it are polled.
	MaxStreams      int
	Timeout         time.Duration
	EventBytes      int
	BufferBytes     int
	ListConcurrency int
	CacheBytes      int
	// MaxAge is how long a namespace's pods identify addresses after its last confirmation.
	MaxAge        time.Duration
	LabelSelector string
	FieldSelector string
	// State and Usage turn the object-state metrics and the metrics-server usage on and off.
	State bool
	Usage bool
	// StateKinds are the resources the state metrics come from, as named in the Kubernetes API.
	StateKinds []string
	// SelfInterval is how often the self metrics are offered to the metrics destination.
	SelfInterval time.Duration
	// HealthBindAddress is the address of the health listener; empty is every address.
	HealthBindAddress string
}

// stateKinds are the resources COLLECTOR_METRICS_KUBE_STATE_RESOURCES accepts.
var stateKinds = []string{
	"pods", "deployments", "statefulsets", "daemonsets", "replicasets", "jobs", "cronjobs",
	"horizontalpodautoscalers", "poddisruptionbudgets", "persistentvolumeclaims", "services",
	"endpointslices", "resourcequotas", "deploymentconfigs",
}

func init() {
	for _, name := range []string{
		"COLLECTOR_KUBERNETES_DISCOVERY_MODE", "COLLECTOR_KUBERNETES_DISCOVERY_UPDATE_INTERVAL",
		"COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL", "COLLECTOR_KUBERNETES_WATCH_MAX_STREAMS",
		"COLLECTOR_KUBERNETES_WATCH_TIMEOUT", "COLLECTOR_KUBERNETES_WATCH_MAX_EVENT_SIZE",
		"COLLECTOR_KUBERNETES_WATCH_MAX_BUFFER_SIZE", "COLLECTOR_KUBERNETES_LIST_CONCURRENCY",
		"COLLECTOR_KUBERNETES_DISCOVERY_MAX_CACHE_SIZE", "COLLECTOR_KUBERNETES_INVENTORY_MAX_AGE",
		"COLLECTOR_KUBERNETES_LABEL_SELECTOR", "COLLECTOR_KUBERNETES_FIELD_SELECTOR",
		"COLLECTOR_METRICS_KUBE_STATE_ENABLED", "COLLECTOR_METRICS_USAGE_ENABLED",
		"COLLECTOR_METRICS_USAGE_SOURCE", "COLLECTOR_METRICS_KUBE_STATE_RESOURCES",
		"COLLECTOR_SELF_METRICS_INTERVAL", "COLLECTOR_HEALTH_BIND_ADDRESS",
	} {
		knownNames[name] = true
	}
}

const (
	maxSelectorLength = 1024
	maxSelectorTerms  = 16
)

// A selector term is key=value, key==value or key!=value, with Kubernetes label characters.
var selectorTerm = regexp.MustCompile(`^([a-zA-Z0-9_./-]{1,253})(==|!=|=)([a-zA-Z0-9_.-]{0,63})$`)

// selectorFields are the pod fields a field selector may use.
var selectorFields = []string{"metadata.name", "spec.nodeName", "status.phase"}

func validSelector(value string, field bool) bool {
	if value == "" {
		return true
	}
	if len(value) > maxSelectorLength || strings.Count(value, ",") >= maxSelectorTerms {
		return false
	}
	for term := range strings.SplitSeq(value, ",") {
		match := selectorTerm.FindStringSubmatch(term)
		if match == nil || (field && !slices.Contains(selectorFields, match[1])) {
			return false
		}
	}
	return true
}

func (environment lookup) discovery(settings *Settings) error {
	options := &settings.Discovery
	var err error
	options.Mode = environment.text("COLLECTOR_KUBERNETES_DISCOVERY_MODE", DiscoveryWatch)
	if options.Mode != DiscoveryWatch && options.Mode != DiscoveryPoll {
		return errors.New("COLLECTOR_KUBERNETES_DISCOVERY_MODE must be watch or poll")
	}
	durations := []struct {
		target                 *time.Duration
		name                   string
		fallback, lowest, most time.Duration
	}{
		{&options.UpdateInterval, "COLLECTOR_KUBERNETES_DISCOVERY_UPDATE_INTERVAL", 5 * time.Second, time.Second, time.Minute},
		{&options.Resync, "COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL", 0, 0, 24 * time.Hour},
		{&options.Timeout, "COLLECTOR_KUBERNETES_WATCH_TIMEOUT", 5 * time.Minute, 5 * time.Second, 30 * time.Minute},
		{&options.MaxAge, "COLLECTOR_KUBERNETES_INVENTORY_MAX_AGE", 5 * time.Minute, 10 * time.Second, time.Hour},
		{&options.SelfInterval, "COLLECTOR_SELF_METRICS_INTERVAL", time.Minute, 5 * time.Second, time.Hour},
	}
	for _, setting := range durations {
		if *setting.target, err = environment.duration(setting.name, setting.fallback, setting.lowest, setting.most); err != nil {
			return err
		}
	}
	integers := []struct {
		target                 *int
		name                   string
		fallback, lowest, most int
	}{
		{&options.MaxStreams, "COLLECTOR_KUBERNETES_WATCH_MAX_STREAMS", 128, 1, 1024},
		{&options.ListConcurrency, "COLLECTOR_KUBERNETES_LIST_CONCURRENCY", 8, 1, 32},
	}
	for _, setting := range integers {
		if *setting.target, err = environment.integer(setting.name, setting.fallback, setting.lowest, setting.most); err != nil {
			return err
		}
	}
	sizes := []struct {
		target                 *int
		name                   string
		fallback, lowest, most int
	}{
		{&options.EventBytes, "COLLECTOR_KUBERNETES_WATCH_MAX_EVENT_SIZE", 1 << 20, 4 << 10, 16 << 20},
		{&options.BufferBytes, "COLLECTOR_KUBERNETES_WATCH_MAX_BUFFER_SIZE", 4 << 20, 4 << 10, 64 << 20},
		{&options.CacheBytes, "COLLECTOR_KUBERNETES_DISCOVERY_MAX_CACHE_SIZE", 16 << 20, 1 << 20, 256 << 20},
	}
	for _, setting := range sizes {
		if *setting.target, err = environment.size(setting.name, setting.fallback, setting.lowest, setting.most); err != nil {
			return err
		}
	}
	if options.Resync > 0 && options.Resync < options.UpdateInterval {
		return errors.New("COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL must be 0s or at least " +
			"COLLECTOR_KUBERNETES_DISCOVERY_UPDATE_INTERVAL")
	}
	if options.EventBytes > options.BufferBytes {
		return errors.New("COLLECTOR_KUBERNETES_WATCH_MAX_BUFFER_SIZE must hold at least one " +
			"COLLECTOR_KUBERNETES_WATCH_MAX_EVENT_SIZE")
	}
	options.LabelSelector = environment.text("COLLECTOR_KUBERNETES_LABEL_SELECTOR", "")
	if !validSelector(options.LabelSelector, false) {
		return errors.New("COLLECTOR_KUBERNETES_LABEL_SELECTOR accepts up to 16 key=value, key==value " +
			"or key!=value terms")
	}
	options.FieldSelector = environment.text("COLLECTOR_KUBERNETES_FIELD_SELECTOR", "")
	if !validSelector(options.FieldSelector, true) {
		return errors.New("COLLECTOR_KUBERNETES_FIELD_SELECTOR accepts terms on metadata.name, " +
			"spec.nodeName and status.phase only")
	}
	if options.State, err = environment.switchValue("COLLECTOR_METRICS_KUBE_STATE_ENABLED", true); err != nil {
		return err
	}
	if options.Usage, err = environment.switchValue("COLLECTOR_METRICS_USAGE_ENABLED", true); err != nil {
		return err
	}
	if source := environment.text("COLLECTOR_METRICS_USAGE_SOURCE", "metrics-server"); source != "metrics-server" {
		return errors.New("COLLECTOR_METRICS_USAGE_SOURCE supports metrics-server only; " +
			"kubelet and prometheus sources are not implemented")
	}
	resources := environment.text("COLLECTOR_METRICS_KUBE_STATE_RESOURCES", "pods,deployments,statefulsets")
	for kind := range strings.SplitSeq(resources, ",") {
		if !slices.Contains(stateKinds, kind) || slices.Contains(options.StateKinds, kind) {
			return errors.New("COLLECTOR_METRICS_KUBE_STATE_RESOURCES accepts each of " +
				strings.Join(stateKinds, ",") + " once")
		}
		options.StateKinds = append(options.StateKinds, kind)
	}
	options.HealthBindAddress = environment.text("COLLECTOR_HEALTH_BIND_ADDRESS", "")
	if options.HealthBindAddress != "" {
		if address, err := netip.ParseAddr(options.HealthBindAddress); err != nil || address.Zone() != "" {
			return errors.New("COLLECTOR_HEALTH_BIND_ADDRESS must be an IP address, such as 127.0.0.1")
		}
	}
	return nil
}
