package traces

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

// memoryLimiter refuses trace requests while the heap is above the soft limit (the limit minus the
// spike limit), like otelcol.processor.memory_limiter. It checks the heap every CheckInterval and
// forces a garbage collection, at most once per the current interval: that interval starts at the
// minimum of the soft or hard case, doubles while a collection does not bring the heap under the
// soft limit, up to the maximum, and returns to the minimum after a recovery.
type memoryLimiter struct {
	settings  config.TracesMemoryLimiter
	hardLimit uint64
	softLimit uint64
	refusing  atomic.Bool

	readHeap func() uint64
	collect  func()
	now      func() time.Time

	// Only the checking goroutine uses these.
	lastCollection time.Time
	softInterval   time.Duration
	hardInterval   time.Duration
}

// containerMemoryFiles are the cgroup v2 and v1 memory limits, for the percentage settings.
var containerMemoryFiles = []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"}

// newMemoryLimiter returns nil when no limit is configured.
func newMemoryLimiter(settings config.TracesMemoryLimiter) (*memoryLimiter, error) {
	if !settings.Enabled() {
		return nil, nil
	}
	hard, spike := uint64(settings.Limit), uint64(settings.SpikeLimit) // #nosec G115 -- validated positive
	if settings.LimitPercentage > 0 {
		total, ok := containerMemoryLimit(containerMemoryFiles)
		if !ok {
			return nil, errors.New("COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT_PERCENTAGE needs a container memory limit; set COLLECTOR_TRACES_MEMORY_LIMITER_LIMIT instead")
		}
		hard = total / 100 * uint64(settings.LimitPercentage)       // #nosec G115 -- 1 to 100
		spike = total / 100 * uint64(settings.SpikeLimitPercentage) // #nosec G115 -- 0 to 99
	}
	limiter := &memoryLimiter{
		settings: settings, hardLimit: hard, softLimit: hard - spike,
		readHeap: heapInUse, collect: runtime.GC, now: time.Now,
		softInterval: settings.MinGCIntervalWhenSoftLimited, hardInterval: settings.MinGCIntervalWhenHardLimited,
	}
	return limiter, nil
}

// containerMemoryLimit reads the first cgroup limit that is set.
func containerMemoryLimit(paths []string) (uint64, bool) {
	for _, path := range paths {
		file, err := os.Open(path) // #nosec G304 -- fixed cgroup paths
		if err != nil {
			continue
		}
		content, err := io.ReadAll(io.LimitReader(file, 64))
		_ = file.Close()
		if err != nil {
			continue
		}
		value, err := strconv.ParseUint(strings.TrimSpace(string(content)), 10, 64)
		if err == nil && value > 0 && value < 1<<62 { // cgroup v1 writes a huge number for no limit
			return value, true
		}
	}
	return 0, false
}

// heapInUse is the memory of live and not yet collected heap objects, as Go's MemStats.Alloc.
func heapInUse() uint64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	if sample[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return sample[0].Value.Uint64()
}

func (limiter *memoryLimiter) run(stopping context.Context) {
	ticker := time.NewTicker(limiter.settings.CheckInterval)
	defer ticker.Stop()
	limiter.check()
	for {
		select {
		case <-stopping.Done():
			return
		case <-ticker.C:
			limiter.check()
		}
	}
}

// check samples the heap once and decides whether new requests are refused.
func (limiter *memoryLimiter) check() {
	used := limiter.readHeap()
	if used < limiter.softLimit {
		limiter.recovered()
		return
	}
	hard := used >= limiter.hardLimit
	interval, minimum, maximum := &limiter.softInterval, limiter.settings.MinGCIntervalWhenSoftLimited, limiter.settings.MaxGCIntervalWhenSoftLimited
	if hard {
		interval, minimum, maximum = &limiter.hardInterval, limiter.settings.MinGCIntervalWhenHardLimited, limiter.settings.MaxGCIntervalWhenHardLimited
	}
	now := limiter.now()
	if limiter.lastCollection.IsZero() || now.Sub(limiter.lastCollection) >= *interval {
		limiter.collect()
		limiter.lastCollection = now
		used = limiter.readHeap()
		if used < limiter.softLimit {
			limiter.recovered()
			return
		}
		// The collection did not help: wait longer before the next one.
		next := max(*interval*2, limiter.settings.CheckInterval)
		*interval = max(min(next, maximum), minimum)
	}
	limiter.refusing.Store(true)
}

func (limiter *memoryLimiter) recovered() {
	limiter.refusing.Store(false)
	limiter.softInterval = limiter.settings.MinGCIntervalWhenSoftLimited
	limiter.hardInterval = limiter.settings.MinGCIntervalWhenHardLimited
}
