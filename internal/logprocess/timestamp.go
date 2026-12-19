package logprocess

import (
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// maxTimestampStreams bounds the per-container state, like Alloy's timestamp cache.
const maxTimestampStreams = 10000

// OTLP times are unsigned nanoseconds; the collector accepts what time.UnixNano represents.
var (
	earliestTime = time.Unix(0, 1)
	latestTime   = time.Unix(0, math.MaxInt64)
)

// timestampParser sets the time of a record from an extracted field, like Alloy's
// stage.timestamp, with its "fudge" defaults for failures and duplicates. The Kubernetes
// timestamp, which positions the reader, is never changed by it: only the record's time.
type timestampParser struct {
	settings config.TimestampSettings
	source   int
	mutex    sync.Mutex
	streams  map[string]timestampState
}

type timestampState struct {
	// parsed is the last time read from a record; adjusted is the last time given to one.
	parsed, adjusted time.Time
}

func newTimestampParser(settings config.TimestampSettings, source int) *timestampParser {
	return &timestampParser{settings: settings, source: source, streams: map[string]timestampState{}}
}

func (processor *Processor) applyTimestamp(record *otlp.LogRecord, values *fieldValues, identity identity) {
	parser := processor.timestamp
	var parsed time.Time
	ok := values.present[parser.source]
	if ok {
		parsed, ok = parser.parse(values.values[parser.source], processor.now())
		if !ok {
			processor.counters.parseFailure(formatTimestamp)
		}
	}
	if !ok && !values.present[parser.source] {
		return // no field: the record keeps its time, as in Alloy
	}
	parser.mutex.Lock()
	defer parser.mutex.Unlock()
	state, known := parser.streams[identity.key]
	switch {
	case !ok && parser.settings.ActionOnFailure == "skip":
		return
	case !ok && !known:
		return // nothing to fudge from: keep the incoming time
	case !ok:
		state.adjusted = state.adjusted.Add(time.Nanosecond)
	case known && parsed.Equal(state.parsed) && parser.settings.ActionOnDuplicate == "fudge":
		state.adjusted = state.adjusted.Add(time.Nanosecond)
	default:
		state.parsed, state.adjusted = parsed, parsed
	}
	if !known && len(parser.streams) >= maxTimestampStreams {
		clear(parser.streams)
	}
	parser.streams[identity.key] = state
	record.TimeUnixNano = otlp.Nanos(state.adjusted.UnixNano()) // #nosec G115 -- checked in parse
}

// parse tries each format in order.
func (parser *timestampParser) parse(value string, now time.Time) (time.Time, bool) {
	if len(value) > 64 {
		return time.Time{}, false
	}
	for _, format := range parser.settings.Formats {
		if moment, err := parseTime(format, value, parser.settings.Location, now); err == nil {
			if moment.Before(earliestTime) || moment.After(latestTime) {
				return time.Time{}, false
			}
			return moment, true
		}
	}
	return time.Time{}, false
}

var namedLayouts = map[string]string{
	"ANSIC": time.ANSIC, "UnixDate": time.UnixDate, "RubyDate": time.RubyDate, "RFC822": time.RFC822,
	"RFC822Z": time.RFC822Z, "RFC850": time.RFC850, "RFC1123": time.RFC1123, "RFC1123Z": time.RFC1123Z,
	"RFC3339": time.RFC3339, "RFC3339Nano": time.RFC3339Nano,
}

type timeError struct{}

func (timeError) Error() string { return "invalid time" }

// parseTime reads the formats of Alloy's stage.timestamp.
func parseTime(format, value string, location *time.Location, now time.Time) (time.Time, error) {
	switch format {
	case "Unix":
		seconds, fraction, hasFraction := strings.Cut(value, ".")
		whole, err := strconv.ParseInt(seconds, 10, 64)
		if err != nil {
			return time.Time{}, err
		}
		nanoseconds := int64(0)
		if hasFraction {
			if len(fraction) == 0 || len(fraction) > 9 {
				return time.Time{}, timeError{}
			}
			digits, err := strconv.ParseUint(fraction, 10, 32)
			if err != nil {
				return time.Time{}, err
			}
			nanoseconds = int64(digits) * int64(math.Pow10(9-len(fraction)))
		}
		return time.Unix(whole, nanoseconds), nil
	case "UnixMs", "UnixUs", "UnixNs":
		number, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return time.Time{}, err
		}
		unit := map[string]int64{"UnixMs": int64(time.Millisecond), "UnixUs": int64(time.Microsecond), "UnixNs": 1}[format]
		if number > math.MaxInt64/unit || number < 0 {
			return time.Time{}, timeError{}
		}
		return time.Unix(0, number*unit), nil
	}
	layout := format
	if named, ok := namedLayouts[format]; ok {
		layout = named
	}
	var moment time.Time
	var err error
	if location != nil {
		moment, err = time.ParseInLocation(layout, value, location)
	} else {
		moment, err = time.Parse(layout, value)
	}
	if err != nil {
		return time.Time{}, err
	}
	if !strings.Contains(layout, "06") { // no year in the layout: the one nearest to now
		if moment.Year() != 0 {
			return time.Time{}, timeError{}
		}
		moment = moment.AddDate(now.Year(), 0, 0)
		if moment.Sub(now) > 182*24*time.Hour {
			moment = moment.AddDate(-1, 0, 0)
		} else if now.Sub(moment) > 182*24*time.Hour {
			moment = moment.AddDate(1, 0, 0)
		}
	}
	return moment, nil
}
