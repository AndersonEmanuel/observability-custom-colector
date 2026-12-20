//go:build race

package logprocess

// The race detector drops pooled objects on purpose, so allocation counts do not hold under it.
const raceEnabled = true
