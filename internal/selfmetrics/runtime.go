package selfmetrics

import (
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"time"
)

// processStart is when this process started, as process_start_time_seconds tells it.
var processStart = time.Now()

// runtimeDescriptors are the Go runtime and process metrics, under their usual names.
var runtimeDescriptors = indexDescriptors([]Descriptor{
	{"go_goroutines", "Goroutines that currently exist.", Gauge, nil},
	{"go_threads", "Operating system threads created.", Gauge, nil},
	{"go_memstats_alloc_bytes", "Bytes of allocated heap objects.", Gauge, nil},
	{"go_memstats_heap_inuse_bytes", "Bytes in in-use heap spans.", Gauge, nil},
	{"go_memstats_heap_objects", "Allocated heap objects.", Gauge, nil},
	{"go_gc_cycles_total", "Completed garbage collection cycles.", Counter, nil},
	{"go_gc_pause_seconds_total", "Approximate time the world was stopped for garbage collection.", Counter, nil},
	{"go_memory_limit_bytes", "The Go memory limit (GOMEMLIMIT).", Gauge, nil},
	{"process_start_time_seconds", "Unix time the process started.", Gauge, nil},
	{"process_cpu_seconds_total", "User and system CPU time.", Counter, nil},
	{"process_resident_memory_bytes", "Resident memory.", Gauge, nil},
	{"process_open_fds", "Open file descriptors.", Gauge, nil},
	{"process_max_fds", "Limit of open file descriptors.", Gauge, nil},
})

var runtimeNames = []string{
	"/sched/goroutines:goroutines",
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/heap/unused:bytes",
	"/gc/heap/objects:objects",
	"/gc/cycles/total:gc-cycles",
	"/sched/pauses/total/gc:seconds",
	"/gc/gomemlimit:bytes",
}

// runtimeSamples reads the runtime without stopping the world, and the process from the
// operating system where that is possible. A measurement the platform lacks is absent.
func runtimeSamples() []Sample {
	readings := make([]metrics.Sample, len(runtimeNames))
	for index, name := range runtimeNames {
		readings[index].Name = name
	}
	metrics.Read(readings)
	value := func(index int) float64 {
		switch readings[index].Value.Kind() {
		case metrics.KindUint64:
			return float64(readings[index].Value.Uint64())
		case metrics.KindFloat64:
			return readings[index].Value.Float64()
		case metrics.KindFloat64Histogram:
			return histogramSum(readings[index].Value.Float64Histogram())
		}
		return 0
	}
	result := []Sample{
		{Name: "go_goroutines", Value: float64(runtime.NumGoroutine())},
		{Name: "go_threads", Value: float64(pprof.Lookup("threadcreate").Count())},
		{Name: "go_memstats_alloc_bytes", Value: value(1)},
		{Name: "go_memstats_heap_inuse_bytes", Value: value(1) + value(2)},
		{Name: "go_memstats_heap_objects", Value: value(3)},
		{Name: "go_gc_cycles_total", Value: value(4)},
		{Name: "go_gc_pause_seconds_total", Value: value(5)},
		{Name: "go_memory_limit_bytes", Value: value(6)},
		{Name: "process_start_time_seconds", Value: float64(processStart.Unix())},
	}
	return append(result, processSamples()...)
}

// histogramSum approximates the total of a histogram from the middle of each bucket.
func histogramSum(histogram *metrics.Float64Histogram) float64 {
	total := 0.0
	for index, count := range histogram.Counts {
		low, high := histogram.Buckets[index], histogram.Buckets[index+1]
		switch {
		case count == 0:
			continue
		case low < -1e300 || high > 1e300: // an open bucket: count its finite edge
			if low < -1e300 {
				low = high
			}
			total += float64(count) * low
		default:
			total += float64(count) * (low + high) / 2
		}
	}
	return total
}
