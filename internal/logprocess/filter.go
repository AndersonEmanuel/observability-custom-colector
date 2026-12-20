package logprocess

import (
	"encoding/binary"
	"hash/fnv"
	"regexp"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// dropRule is one Alloy stage.drop: every condition it has must hold. Several rules are an OR.
type dropRule struct {
	expression *regexp.Regexp
	sources    []int
	separator  string
	olderThan  time.Duration
	longerThan int
}

func newDropRule(rule config.DropRule, fields fieldSet) dropRule {
	result := dropRule{expression: rule.Expression, separator: rule.Separator, olderThan: rule.OlderThan, longerThan: rule.LongerThan}
	for _, source := range rule.Sources {
		result.sources = append(result.sources, fields.index[source])
	}
	return result
}

func (processor *Processor) dropped(record otlp.LogRecord, values *fieldValues) bool {
	for _, rule := range processor.dropRules {
		if rule.matches(record, values, processor.now) {
			return true
		}
	}
	return false
}

// matches follows Alloy: length, then age, then the presence of the sources, then the expression
// on the sources joined by the separator, or on the body when there are no sources.
func (rule dropRule) matches(record otlp.LogRecord, values *fieldValues, now func() time.Time) bool {
	if rule.longerThan > 0 && len(record.Body.StringValue) <= rule.longerThan {
		return false
	}
	if rule.olderThan > 0 {
		cutoff := now().Add(-rule.olderThan).UnixNano()
		if cutoff > 0 && uint64(record.TimeUnixNano) >= uint64(cutoff) {
			return false
		}
	}
	if len(rule.sources) == 0 {
		return rule.expression == nil || rule.expression.MatchString(record.Body.StringValue)
	}
	if rule.expression == nil {
		for _, index := range rule.sources {
			if !values.present[index] {
				return false
			}
		}
		return true
	}
	joined := make([]string, 0, len(rule.sources))
	for _, index := range rule.sources {
		if values.present[index] {
			joined = append(joined, values.values[index])
		}
	}
	return rule.expression.MatchString(strings.Join(joined, rule.separator))
}

// occurrences numbers the records of one batch that share a time, so that sampling decides the
// same way when the same records are read again.
type occurrences struct {
	last  otlp.Nanos
	count uint64
}

func (counter *occurrences) next(at otlp.Nanos) uint64 {
	if at != counter.last {
		counter.last, counter.count = at, 0
	}
	counter.count++
	return counter.count
}

// sampled keeps a record with the configured probability, like Alloy's stage.sampling, but with a
// decision derived from the container's identity, the source time and its ordinal at that time
// instead of a random number: the same record read twice gets the same decision. Records at or
// above the minimum level are always kept.
func (processor *Processor) sampled(record otlp.LogRecord, identity identity, sourceTime otlp.Nanos, ordinal uint64) bool {
	sampling := processor.sampling
	if sampling == nil || sampling.Rate >= 1 {
		return true
	}
	if processor.samplingMin > 0 && record.SeverityNumber >= processor.samplingMin {
		return true
	}
	if sampling.Rate <= 0 {
		return false
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(identity.key))
	var buffer [16]byte
	// Put the changing low bytes first so FNV mixes even adjacent ordinals.
	binary.LittleEndian.PutUint64(buffer[:8], ordinal)
	binary.LittleEndian.PutUint64(buffer[8:], uint64(sourceTime))
	_, _ = hash.Write(buffer[:])
	return float64(hash.Sum64()>>11)/float64(uint64(1)<<53) < sampling.Rate
}

// identity is the trusted resource of a container, with a key for its per-container state.
type identity struct {
	key        string
	attributes map[string]string
}

func newIdentity(resource otlp.Resource, needLabels, needKey bool) identity {
	var result identity
	if needLabels {
		result.attributes = make(map[string]string, len(resource.Attributes))
	}
	var key strings.Builder
	for _, attribute := range resource.Attributes {
		if needLabels {
			result.attributes[attribute.Key] = attribute.Value.StringValue
		}
		if !needKey {
			continue
		}
		key.WriteString(attribute.Key)
		key.WriteByte(0)
		key.WriteString(attribute.Value.StringValue)
		key.WriteByte(0)
	}
	result.key = key.String()
	return result
}

// label is the value of a trusted label name for per-label rate limits.
func (identity identity) label(name string) string {
	switch name {
	case "namespace":
		return identity.attributes[namespaceAttribute]
	case "workload":
		return identity.attributes[otlp.WorkloadKey]
	case "pod":
		if pod := identity.attributes[podAttribute]; pod != "" {
			return identity.attributes[namespaceAttribute] + "/" + pod
		}
	case "container":
		if container := identity.attributes[containerAttribute]; container != "" {
			return identity.attributes[namespaceAttribute] + "/" + identity.attributes[podAttribute] + "/" + container
		}
	}
	return ""
}

// profile returns the first profile that selects the container, or nil.
func (processor *Processor) profile(identity identity) *config.LogsProfile {
	for index := range processor.settings.Profiles {
		profile := &processor.settings.Profiles[index]
		if matchesProfile(profile.Namespace, identity.attributes[namespaceAttribute]) &&
			matchesProfile(profile.Workload, identity.attributes[otlp.WorkloadKey]) &&
			matchesProfile(profile.Container, identity.attributes[containerAttribute]) {
			return profile
		}
	}
	return nil
}

func matchesProfile(wanted, actual string) bool { return wanted == "" || wanted == actual }
