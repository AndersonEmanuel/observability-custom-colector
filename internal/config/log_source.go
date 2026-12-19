package config

import (
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// LogSource holds the settings of the streaming log reader. A default is Grafana Alloy's
// (loki.source.kubernetes, loki.process multiline, client-go) where Alloy has the setting; the
// others are collector safety bounds.
type LogSource struct {
	MaxStreams            int
	BufferMaxBytes        int
	TailFromEnd           bool
	StreamMaxAge          time.Duration
	DrainTimeout          time.Duration
	PositionsDirectory    string // empty keeps the positions in memory only
	PositionsSyncInterval time.Duration
	MultilineMode         string // auto, firstline or off
	MultilineFirstLine    *regexp.Regexp
	MultilineMaxLines     int
	MultilineMaxWait      time.Duration
	RequestsPerSecond     int
	RequestBurst          int
	RotationDetection     string // auto, always or disabled
}

// logSourceVariables are refused when the logs are off.
var logSourceVariables = []string{
	"COLLECTOR_LOGS_MAX_STREAMS", "COLLECTOR_LOGS_BUFFER_MAX_SIZE", "COLLECTOR_LOGS_TAIL_FROM_END",
	"COLLECTOR_LOGS_STREAM_MAX_AGE", "COLLECTOR_LOGS_DRAIN_TIMEOUT", "COLLECTOR_LOGS_POSITIONS_DIRECTORY",
	"COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL", "COLLECTOR_LOGS_MULTILINE_MODE", "COLLECTOR_LOGS_MULTILINE_FIRSTLINE",
	"COLLECTOR_LOGS_MULTILINE_MAX_LINES", "COLLECTOR_LOGS_MULTILINE_MAX_WAIT", "COLLECTOR_LOGS_REQUEST_QPS",
	"COLLECTOR_LOGS_REQUEST_BURST", "COLLECTOR_LOGS_ROTATION_DETECTION",
}

// maxFirstLinePattern bounds the RE2 program built from the setting.
const maxFirstLinePattern = 1024

func init() {
	for _, name := range logSourceVariables {
		knownNames[name] = true
	}
}

func (environment lookup) logSource(settings *Logs) (*Logs, error) {
	source := &settings.LogSource
	var err error
	if source.MaxStreams, err = environment.integer("COLLECTOR_LOGS_MAX_STREAMS", 500, 1, 5000); err != nil {
		return nil, err
	}
	if source.BufferMaxBytes, err = environment.size("COLLECTOR_LOGS_BUFFER_MAX_SIZE", 8<<20, 1<<20, 256<<20); err != nil {
		return nil, err
	}
	if source.TailFromEnd, err = environment.switchValue("COLLECTOR_LOGS_TAIL_FROM_END", false); err != nil {
		return nil, err
	}
	if source.StreamMaxAge, err = environment.duration("COLLECTOR_LOGS_STREAM_MAX_AGE", time.Hour, time.Minute, 24*time.Hour); err != nil {
		return nil, err
	}
	if source.DrainTimeout, err = environment.duration("COLLECTOR_LOGS_DRAIN_TIMEOUT", 2*time.Minute, time.Second, time.Hour); err != nil {
		return nil, err
	}
	if err = environment.positions(source); err != nil {
		return nil, err
	}
	if err = environment.multiline(source); err != nil {
		return nil, err
	}
	if source.RequestsPerSecond, err = environment.integer("COLLECTOR_LOGS_REQUEST_QPS", 5, 1, 1000); err != nil {
		return nil, err
	}
	if source.RequestBurst, err = environment.integer("COLLECTOR_LOGS_REQUEST_BURST", 10, 1, 1000); err != nil {
		return nil, err
	}
	if source.RotationDetection, err = environment.choice("COLLECTOR_LOGS_ROTATION_DETECTION", "auto", "auto", "always", "disabled"); err != nil {
		return nil, err
	}
	return settings, nil
}

func (environment lookup) positions(source *LogSource) error {
	path, ok := environment("COLLECTOR_LOGS_POSITIONS_DIRECTORY")
	if !ok {
		if _, set := environment("COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL"); set {
			return errors.New("COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL has no effect without COLLECTOR_LOGS_POSITIONS_DIRECTORY")
		}
	} else {
		if len(path) > 4096 || strings.ContainsAny(path, "\x00\r\n") || !filepath.IsAbs(path) {
			return errors.New("COLLECTOR_LOGS_POSITIONS_DIRECTORY must be an absolute directory path")
		}
		source.PositionsDirectory = filepath.Clean(path)
	}
	var err error
	source.PositionsSyncInterval, err = environment.duration("COLLECTOR_LOGS_POSITIONS_SYNC_INTERVAL", 10*time.Second, time.Second, time.Hour)
	return err
}

func (environment lookup) multiline(source *LogSource) error {
	var err error
	if source.MultilineMode, err = environment.choice("COLLECTOR_LOGS_MULTILINE_MODE", "auto", "auto", "firstline", "off"); err != nil {
		return err
	}
	pattern, set := environment("COLLECTOR_LOGS_MULTILINE_FIRSTLINE")
	switch {
	case source.MultilineMode == "firstline" && strings.TrimSpace(pattern) == "":
		return errors.New("COLLECTOR_LOGS_MULTILINE_FIRSTLINE is required when COLLECTOR_LOGS_MULTILINE_MODE=firstline")
	case source.MultilineMode != "firstline" && set:
		return errors.New("COLLECTOR_LOGS_MULTILINE_FIRSTLINE has no effect without COLLECTOR_LOGS_MULTILINE_MODE=firstline")
	case set:
		if len(pattern) > maxFirstLinePattern {
			return errors.New("COLLECTOR_LOGS_MULTILINE_FIRSTLINE must be at most 1024 bytes")
		}
		// Go's regexp is RE2: linear time on any line.
		if source.MultilineFirstLine, err = regexp.Compile(pattern); err != nil {
			return errors.New("COLLECTOR_LOGS_MULTILINE_FIRSTLINE must be an RE2 regular expression")
		}
	}
	if source.MultilineMaxLines, err = environment.integer("COLLECTOR_LOGS_MULTILINE_MAX_LINES", 128, 1, 10000); err != nil {
		return err
	}
	source.MultilineMaxWait, err = environment.duration("COLLECTOR_LOGS_MULTILINE_MAX_WAIT", 3*time.Second, time.Second, time.Minute)
	return err
}

// choice reads one of a few fixed words.
func (environment lookup) choice(name, fallback string, allowed ...string) (string, error) {
	value := strings.ToLower(environment.text(name, fallback))
	for _, candidate := range allowed {
		if value == candidate {
			return value, nil
		}
	}
	return "", errors.New(name + " must be one of " + strings.Join(allowed, ", "))
}
