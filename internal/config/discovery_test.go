package config

import (
	"slices"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryDefaultsAreAlloys(t *testing.T) {
	settings, err := loadMap(restEnvironment())
	if err != nil {
		t.Fatal(err)
	}
	options := settings.Discovery
	if options.Mode != DiscoveryWatch || options.UpdateInterval != 5*time.Second || options.Resync != 0 ||
		options.MaxStreams != 128 || options.Timeout != 5*time.Minute || options.EventBytes != 1<<20 ||
		options.BufferBytes != 4<<20 || options.ListConcurrency != 8 || options.CacheBytes != 16<<20 ||
		options.MaxAge != 5*time.Minute || !options.State || !options.Usage || options.SelfInterval != time.Minute ||
		!slices.Equal(options.StateKinds, []string{"pods", "deployments", "statefulsets"}) || options.HealthBindAddress != "" {
		t.Errorf("got %+v", options)
	}
}

func TestDiscoverySettingsAreValidated(t *testing.T) {
	for name, value := range map[string]string{
		"COLLECTOR_KUBERNETES_DISCOVERY_MODE":            "informer",
		"COLLECTOR_KUBERNETES_DISCOVERY_UPDATE_INTERVAL": "0s",
		"COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL": "2s",
		"COLLECTOR_KUBERNETES_WATCH_MAX_STREAMS":         "0",
		"COLLECTOR_KUBERNETES_WATCH_MAX_EVENT_SIZE":      "8MB",
		"COLLECTOR_KUBERNETES_LIST_CONCURRENCY":          "100",
		"COLLECTOR_KUBERNETES_LABEL_SELECTOR":            "app in (a,b)",
		"COLLECTOR_KUBERNETES_FIELD_SELECTOR":            "spec.serviceAccountName=x",
		"COLLECTOR_METRICS_KUBE_STATE_ENABLED":           "maybe",
		"COLLECTOR_METRICS_USAGE_ENABLED":                "maybe",
		"COLLECTOR_METRICS_USAGE_SOURCE":                 "kubelet",
		"COLLECTOR_METRICS_KUBE_STATE_RESOURCES":         "pods,secrets",
		"COLLECTOR_SELF_METRICS_INTERVAL":                "1s",
		"COLLECTOR_HEALTH_BIND_ADDRESS":                  "localhost",
		"COLLECTOR_KUBERNETES_INVENTORY_MAX_AGE":         "1s",
		"COLLECTOR_KUBERNETES_WATCH_TIMEOUT":             "1h",
		"COLLECTOR_KUBERNETES_DISCOVERY_MAX_CACHE_SIZE":  "1KB",
	} {
		environment := restEnvironment()
		environment[name] = value
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%s: got %v", name, value, err)
		}
	}
	environment := restEnvironment()
	environment["COLLECTOR_METRICS_KUBE_STATE_RESOURCES"] = "pods,pods"
	if _, err := loadMap(environment); err == nil {
		t.Error("a duplicate resource was accepted")
	}
	for name, value := range map[string]string{
		"COLLECTOR_KUBERNETES_DISCOVERY_MODE":            "poll",
		"COLLECTOR_KUBERNETES_LABEL_SELECTOR":            "app=web,tier!=cache",
		"COLLECTOR_KUBERNETES_FIELD_SELECTOR":            "status.phase=Running",
		"COLLECTOR_HEALTH_BIND_ADDRESS":                  "127.0.0.1",
		"COLLECTOR_METRICS_KUBE_STATE_RESOURCES":         "pods,jobs,cronjobs",
		"COLLECTOR_KUBERNETES_DISCOVERY_RESYNC_INTERVAL": "10m",
	} {
		environment := restEnvironment()
		environment[name] = value
		if _, err := loadMap(environment); err != nil {
			t.Errorf("%s=%s: %v", name, value, err)
		}
	}
}
