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

	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// Bounds of what is kept. The central instance applies the same ones again.
const (
	maxSpans         = 2_000
	maxGroups        = 64
	maxRawAttributes = 128
	maxAttributes    = 32
	maxValue         = 512
	maxName          = 256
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

// collected is the clean content of one request.
type collected struct {
	groups  []*group
	spans   int
	invalid int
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
		group.spans = spans
	}
	collectedSpans.spans -= dropped
	return collectedSpans, dropped
}

// group starts the spans of one resource. Only the service name and version are kept from it: where
// the pod runs is never taken from the sender.
func (collectedSpans *collected) group(resource map[string]string) *group {
	name := cleanText(resource["service.name"], maxName)
	if name == "" || name == "unknown_service" || strings.HasPrefix(name, "unknown_service:") {
		name = ""
	}
	version := cleanText(resource["service.version"], 64)
	for _, known := range collectedSpans.groups {
		if known.service == name && known.version == version || len(collectedSpans.groups) >= maxGroups {
			return known
		}
	}
	result := &group{service: name, version: version}
	collectedSpans.groups = append(collectedSpans.groups, result)
	return result
}

func (collectedSpans *collected) add(group *group, rawSpan rawSpan) error {
	if collectedSpans.spans >= maxSpans {
		return errTooManySpans
	}
	if !validID(rawSpan.traceID, 16) || !validID(rawSpan.spanID, 8) || rawSpan.start == 0 || rawSpan.end < rawSpan.start {
		collectedSpans.invalid++
		return nil
	}
	parent := ""
	if validID(rawSpan.parentID, 8) {
		parent = strings.ToLower(rawSpan.parentID)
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
	return nil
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
		if !attributeKey.MatchString(key) ||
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
		command, _, _ := strings.Cut(strings.TrimSpace(statement), " ")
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
