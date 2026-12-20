package traces

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"maps"
	"math/bits"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// Bounds of what is kept. The central instance applies the same ones again.
const (
	maxRawAttributes = 128
	maxAttributes    = 32
	maxValue         = 512
	maxName          = 256
	// maxFieldBytes is how much of a received text is copied before cleaning, which keeps far less.
	maxFieldBytes = 4 * maxValue
	// The defaults of COLLECTOR_TRACES_MAX_SPANS_PER_REQUEST and COLLECTOR_TRACES_MAX_RESOURCE_GROUPS.
	defaultMaxSpansPerRequest = 20_000
	defaultMaxResourceGroups  = 256
)

var errTooManySpans = errors.New("too many spans")

// rawSpan is a span as it was received.
type rawSpan struct {
	traceID, spanID, parentID string
	name                      string
	kind                      int
	start, end                otlp.Nanos
	status                    int
	statusMessage             string
	attributes                map[string]string
}

// exception keeps the type and the message of a recorded exception, not its stack trace.
func (span *rawSpan) exception(event string, attributes map[string]string) {
	if event != "exception" {
		return
	}
	for _, key := range []string{"exception.type", "exception.message"} {
		if value := attributes[key]; value != "" {
			span.attributes[key] = value
		}
	}
}

type group struct {
	service, version string
	spans            []otlp.Span
}

type groupKey struct{ service, version string }

// collected is the clean content of one request.
type collected struct {
	groups []*group
	index  map[groupKey]*group
	// spans are kept, invalid ones are malformed and rejected ones belong to a resource group past the
	// limit. received counts every span of the request, against spanLimit.
	spans, invalid, rejected, received int
	invalidParents                     int
	spanLimit, groupLimit              int
}

func newCollected(spanLimit, groupLimit int) *collected {
	return &collected{spanLimit: spanLimit, groupLimit: groupLimit}
}

func (collectedSpans *collected) sampled(basis uint16) (*collected, int) {
	if basis >= 10000 {
		return collectedSpans, 0
	}
	dropped := 0
	for _, group := range collectedSpans.groups {
		spans := group.spans[:0]
		for _, span := range group.spans {
			raw, _ := hex.DecodeString(span.TraceID)
			if len(raw) < 8 {
				dropped++
				continue
			}
			high, _ := bits.Mul64(binary.BigEndian.Uint64(raw[:8]), 10000)
			if high < uint64(basis) {
				spans = append(spans, span)
			} else {
				dropped++
			}
		}
		// The discarded spans must not stay referenced while the kept ones wait for delivery: only
		// the kept ones count against COLLECTOR_TRACES_MAX_PENDING_SPANS.
		clear(group.spans[len(spans):])
		switch {
		case len(spans) == 0:
			spans = nil
		case len(spans) < cap(spans)/4:
			spans = slices.Clone(spans)
		}
		group.spans = spans
	}
	collectedSpans.spans -= dropped
	return collectedSpans, dropped
}

// group starts or finds the spans of one resource. Only the service name and version are kept from
// it: where the pod runs is never taken from the sender. Past the group limit it returns nil, and the
// spans of that resource are rejected: they are never given to another service.
func (collectedSpans *collected) group(resource map[string]string) *group {
	name := cleanText(resource["service.name"], maxName)
	if name == "" || name == "unknown_service" || strings.HasPrefix(name, "unknown_service:") {
		name = ""
	}
	key := groupKey{service: name, version: cleanText(resource["service.version"], 64)}
	if known := collectedSpans.index[key]; known != nil {
		return known
	}
	if len(collectedSpans.groups) >= limitOr(collectedSpans.groupLimit, defaultMaxResourceGroups) {
		return nil
	}
	if collectedSpans.index == nil {
		collectedSpans.index = map[groupKey]*group{}
	}
	result := &group{service: key.service, version: key.version}
	collectedSpans.index[key] = result
	collectedSpans.groups = append(collectedSpans.groups, result)
	return result
}

// next counts one received span before it is decoded, and refuses the request past the span limit.
func (collectedSpans *collected) next() error {
	collectedSpans.received++
	if collectedSpans.received > limitOr(collectedSpans.spanLimit, defaultMaxSpansPerRequest) {
		return errTooManySpans
	}
	return nil
}

// add cleans one span into its group. A nil group is a resource past the group limit.
func (collectedSpans *collected) add(group *group, rawSpan rawSpan) {
	if !validID(rawSpan.traceID, 16) || !validID(rawSpan.spanID, 8) || rawSpan.start == 0 || rawSpan.end < rawSpan.start {
		collectedSpans.invalid++
		return
	}
	if group == nil {
		collectedSpans.rejected++
		return
	}
	parent := ""
	if validID(rawSpan.parentID, 8) {
		parent = strings.ToLower(rawSpan.parentID)
	} else if rawSpan.parentID != "" {
		collectedSpans.invalidParents++
	}
	name := cleanText(withoutQuery(rawSpan.name), maxName)
	if name == "" {
		name = "unnamed"
	}
	kind, status := rawSpan.kind, rawSpan.status
	if kind < 0 || kind > 5 {
		kind = 0
	}
	if status < 0 || status > 2 {
		status = 0
	}
	collectedSpans.spans++
	group.spans = append(group.spans, otlp.Span{
		TraceID: strings.ToLower(rawSpan.traceID), SpanID: strings.ToLower(rawSpan.spanID), ParentSpanID: parent,
		Name: name, Kind: kind, StartTimeUnixNano: rawSpan.start, EndTimeUnixNano: rawSpan.end,
		Attributes: cleanAttributes(rawSpan.attributes),
		Status:     otlp.Status{Code: status, Message: cleanText(rawSpan.statusMessage, maxValue)},
	})
}

func limitOr(value, fallback int) int {
	if value <= 0 {
		return fallback
	}
	return value
}

// boundedText copies at most limit bytes of a received field.
func boundedText(value []byte, limit int) string { return string(value[:min(len(value), limit)]) }

// boundedString cuts a decoded string to at most limit bytes.
func boundedString(value string, limit int) string {
	if len(value) > limit {
		return strings.Clone(value[:limit])
	}
	return value
}

// validID accepts size bytes in hexadecimal, not all zero.
func validID(value string, size int) bool {
	if len(value) != 2*size {
		return false
	}
	raw, err := hex.DecodeString(value)
	return err == nil && slices.ContainsFunc(raw, func(byteValue byte) bool { return byteValue != 0 })
}

var attributeKey = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,128}$`)

// An attribute whose key has one of these parts holds content or credentials, and is dropped.
var sensitiveKeys = []string{
	"header", "cookie", "authorization", "password", "passwd", "secret", "token", "credential",
	"session", "api_key", "apikey", "body", "payload", "url.query", "query.parameter", "bind",
	"command_args", "content", "prompt", "completion", "stacktrace",
}

func cleanAttributes(raw map[string]string) []otlp.Attribute {
	result := []otlp.Attribute{}
	for _, key := range slices.Sorted(maps.Keys(raw)) {
		if len(result) == maxAttributes {
			break
		}
		lower := strings.ToLower(key)
		if lower == "service.name" || lower == "service.namespace" ||
			lower == "service.instance.id" || lower == "log_sentinel.workload" ||
			strings.HasPrefix(lower, "k8s.") {
			continue
		}
		if !attributeKey.MatchString(key) || telemetry.SensitiveName(key) ||
			slices.ContainsFunc(sensitiveKeys, func(part string) bool { return strings.Contains(lower, part) }) {
			continue
		}
		value := raw[key]
		switch lower {
		case "db.statement", "db.query.text":
			value = withoutLiterals(value, raw["db.system"]+raw["db.system.name"])
		default:
			value = withoutQuery(value)
		}
		if value = cleanText(value, maxValue); value != "" {
			result = append(result, otlp.String(key, value))
		}
	}
	return result
}

func cleanText(value string, limit int) string {
	return strings.TrimSpace(telemetry.SanitizeText(value, limit))
}

// withoutQuery cuts the query and fragment of a URL or path, where identifiers and tokens travel.
func withoutQuery(value string) string {
	if end := strings.IndexAny(value, "?#"); end >= 0 && strings.Contains(value[:end], "/") {
		return value[:end]
	}
	return value
}

// withoutLiterals replaces the quoted strings and the numbers of a database statement by "?". The
// arguments of a key-value store are not quoted, so only its command is kept.
func withoutLiterals(statement, system string) string {
	system = strings.ToLower(system)
	if strings.Contains(system, "redis") || strings.Contains(system, "memcached") {
		command := strings.TrimSpace(statement)
		if end := strings.IndexFunc(command, unicode.IsSpace); end >= 0 {
			command = command[:end]
		}
		return command
	}
	var out strings.Builder
	for i := 0; i < len(statement) && out.Len() < 4*maxValue; {
		char := statement[i]
		switch {
		case char == '\'' || char == '"':
			i = afterQuote(statement, i)
			out.WriteByte('?')
		case char == '$' && i+1 < len(statement) && !isDigit(statement[i+1]):
			out.WriteByte('?') // a dollar-quoted string: its end depends on its tag, so stop here
			return out.String()
		case isWord(char):
			start := i
			for i < len(statement) && (isWord(statement[i]) || statement[i] == '.') {
				i++
			}
			if isDigit(char) {
				out.WriteByte('?')
			} else {
				out.WriteString(statement[start:i])
			}
		default:
			out.WriteByte(char)
			i++
		}
	}
	return out.String()
}

// afterQuote returns the position after a quoted string, which ends with the text if never closed.
func afterQuote(text string, start int) int {
	quote := text[start]
	for i := start + 1; i < len(text); i++ {
		switch {
		case text[i] == '\\':
			i++
		case text[i] == quote && i+1 < len(text) && text[i+1] == quote:
			i++
		case text[i] == quote:
			return i + 1
		}
	}
	return len(text)
}

func isDigit(char byte) bool { return char >= '0' && char <= '9' }

func isWord(char byte) bool {
	return isDigit(char) || char == '_' || char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= 0x80
}
