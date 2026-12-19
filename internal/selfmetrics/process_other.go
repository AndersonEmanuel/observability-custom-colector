//go:build !linux

package selfmetrics

// processSamples is empty where there is no /proc: absent, not 0.
func processSamples() []Sample { return nil }
