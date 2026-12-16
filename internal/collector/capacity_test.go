package collector

import (
	"context"
	"encoding/json"
	"log/slog"
	"runtime"
	"strconv"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

func BenchmarkCycleCapacity(b *testing.B) {
	for _, podCount := range []int{100, 1000, 3000} {
		b.Run(formatCapacityName(podCount), func(b *testing.B) {
			reader := capacityReader(podCount)
			loop := NewLoop("prod-a", reader, delivery.Noop{}, telemetry.NewBuilder("prod-a", "bench", 10000),
				delivery.NewBuffer(15*time.Minute), 10000, &inventory.Inventory{}, slog.Default(), nil)
			loop.AllowMetrics(true)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := loop.Cycle(context.Background()); err != nil {
					b.Fatal(err)
				}
				var memory runtime.MemStats
				runtime.ReadMemStats(&memory)
				b.ReportMetric(float64(memory.HeapInuse), "heap_inuse_bytes")
				b.ReportMetric(float64(memory.HeapSys), "heap_sys_bytes")
			}
		})
	}
}

func formatCapacityName(podCount int) string {
	return "pods_" + strconv.Itoa(podCount)
}

func capacityReader(podCount int) *fakeReader {
	pods := make([]kube.Pod, podCount)
	usage := make(map[kube.ContainerKey]kube.Usage, podCount*2)
	for index := range podCount {
		podName := "pod-" + strconv.Itoa(index)
		var pod kube.Pod
		if err := json.Unmarshal([]byte(`{"metadata":{"name":"`+podName+`","namespace":"shop","uid":"`+podName+`"},"spec":{"containers":[{"name":"app"},{"name":"sidecar"}]},"status":{"phase":"Running"}}`), &pod); err != nil {
			panic(err)
		}
		pods[index] = pod
		usage[kube.ContainerKey{Namespace: "shop", Pod: podName, Container: "app"}] = kube.Usage{MemoryBytes: 1024, CPUMillicores: 1}
		usage[kube.ContainerKey{Namespace: "shop", Pod: podName, Container: "sidecar"}] = kube.Usage{MemoryBytes: 1024, CPUMillicores: 1}
	}
	return &fakeReader{pods: pods, noMetrics: false, capacityUsage: usage}
}
