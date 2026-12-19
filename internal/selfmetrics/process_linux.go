package selfmetrics

import (
	"io"
	"os"
	"strconv"
	"strings"
)

const (
	maxProcFile = 64 << 10
	// clockTicks is USER_HZ, which Linux fixes at 100 for every architecture it exposes to /proc.
	clockTicks = 100
	maxFDCount = 1 << 20
)

// readProc reads one file of this process's /proc directory, bounded.
func readProc(name string) (string, bool) {
	file, err := os.Open("/proc/self/" + name)
	if err != nil {
		return "", false
	}
	defer func() { _ = file.Close() }()
	raw, err := io.ReadAll(io.LimitReader(file, maxProcFile))
	return string(raw), err == nil
}

// processSamples reads only this process's own /proc entries.
func processSamples() []Sample {
	var result []Sample
	if stat, ok := readProc("stat"); ok {
		// The command name is in parentheses and may hold spaces: count fields after it.
		if end := strings.LastIndexByte(stat, ')'); end >= 0 {
			fields := strings.Fields(stat[end+1:])
			if len(fields) > 12 {
				user, userErr := strconv.ParseFloat(fields[11], 64)
				system, systemErr := strconv.ParseFloat(fields[12], 64)
				if userErr == nil && systemErr == nil {
					result = append(result, Sample{Name: "process_cpu_seconds_total", Value: (user + system) / clockTicks})
				}
			}
		}
	}
	if statm, ok := readProc("statm"); ok {
		if fields := strings.Fields(statm); len(fields) > 1 {
			if pages, err := strconv.ParseFloat(fields[1], 64); err == nil {
				result = append(result, Sample{Name: "process_resident_memory_bytes", Value: pages * float64(os.Getpagesize())})
			}
		}
	}
	if directory, err := os.Open("/proc/self/fd"); err == nil {
		count := 0
		for count < maxFDCount {
			names, err := directory.Readdirnames(1024)
			count += len(names)
			if err != nil {
				break
			}
		}
		_ = directory.Close()
		result = append(result, Sample{Name: "process_open_fds", Value: float64(max(0, count-1))}) // less the one reading
	}
	if limits, ok := readProc("limits"); ok {
		for line := range strings.SplitSeq(limits, "\n") {
			if fields := strings.Fields(strings.TrimPrefix(line, "Max open files")); strings.HasPrefix(line, "Max open files") && len(fields) > 0 {
				if soft, err := strconv.ParseFloat(fields[0], 64); err == nil {
					result = append(result, Sample{Name: "process_max_fds", Value: soft})
				}
			}
		}
	}
	return result
}
