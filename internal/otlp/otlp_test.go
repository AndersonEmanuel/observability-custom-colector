package otlp

import (
	"strings"
	"testing"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
)

func TestResourceAttributesCoverWorkloadKinds(t *testing.T) {
	for _, kind := range []string{"Deployment", "StatefulSet", "DaemonSet", "CronJob", "Job", "DeploymentConfig", "Pod"} {
		attrs := ResourceAttributes("c", inventory.Pod{Namespace: "shop", Name: "p", Workload: "app", WorkloadKind: kind}, "app", "")
		seen := map[string]bool{}
		for _, attr := range attrs {
			key := strings.ReplaceAll(attr.Key, ".", "_")
			if seen[key] {
				t.Fatalf("%s repeats %q after Prometheus normalization", kind, key)
			}
			seen[key] = true
		}
		if !seen["service_name"] || !seen["service_namespace"] || !seen["service_instance_id"] {
			t.Fatalf("%s lacks common service identity: %v", kind, seen)
		}
	}
}

func TestPointAttributesHaveUniquePrometheusLabels(t *testing.T) {
	attrs := PointAttributes("c", inventory.Pod{Namespace: "shop", Name: "p", Workload: "app", WorkloadKind: "Deployment"})
	seen := map[string]bool{}
	for _, attr := range attrs {
		key := strings.ReplaceAll(attr.Key, ".", "_")
		if seen[key] {
			t.Fatalf("duplicate Prometheus label %q", key)
		}
		seen[key] = true
	}
}
