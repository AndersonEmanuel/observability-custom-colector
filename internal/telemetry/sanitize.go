package telemetry

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// maxMaskInput bounds the masking work; Kubernetes itself caps event messages at 1 KiB.
const maxMaskInput = 16 * 1024

// Go's regexp is an RE2 engine: linear time on any input.
var secretPatterns = []struct {
	pattern     *regexp.Regexp
	replacement string
}{
	{regexp.MustCompile(`-----BEGIN [A-Z ]*PRIVATE KEY-----(?s:.*?)(?:-----END [A-Z ]*PRIVATE KEY-----|$)`), "[REDACTED]"},
	{regexp.MustCompile(`\b(?:AKIA|ASIA)[0-9A-Z]{16}\b|\bgh[pousr]_[A-Za-z0-9]{20,}`), "[REDACTED]"},
	{regexp.MustCompile(`eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]*)?`), "[REDACTED]"},
	{regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[^\s,;"']+`), "[REDACTED]"},
	// user:password@host in a URL or a connection string.
	{regexp.MustCompile(`://[^\s/@]*@`), "://[REDACTED]@"},
	// DB_PASSWORD=x, "apiKey": "x y", token: x
	{regexp.MustCompile(`(?i)[a-z0-9_.-]*(?:bearer|token|api[_ -]?key|access[_ -]?key|secret|passw(?:or)?d|pwd)` +
		`[a-z0-9_.-]*["']?\s*[:=]\s*(?:"[^"]*"?|'[^']*'?|[^\s,;]+)`), "[REDACTED]"},
	{regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`), "[EMAIL]"},
}

// escapeSequence matches terminal colors and other CSI sequences, common in container logs.
var escapeSequence = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]`)

// SanitizeMessage is SanitizeText with the envelope's limit for an event message.
func SanitizeMessage(message string) string { return SanitizeText(message, MaxMessage) }

// SanitizeText removes control and bidirectional characters, masks common credentials and e-mail
// addresses, and cuts the text to limit bytes of UTF-8.
func SanitizeText(message string, limit int) string {
	text := clean(escapeSequence.ReplaceAllLiteralString(cut(message, maxMaskInput), ""), true)
	for _, secret := range secretPatterns {
		text = secret.pattern.ReplaceAllLiteralString(text, secret.replacement)
	}
	return cut(norm.NFC.String(text), limit)
}

// SanitizeLabel cleans a short single-line value, such as a termination reason.
func SanitizeLabel(value string, limit int) string {
	return cut(clean(cut(value, maxMaskInput), false), limit)
}

func clean(text string, multiline bool) string {
	return strings.Map(func(character rune) rune {
		if multiline && (character == '\t' || character == '\n' || character == '\r') {
			return character
		}
		if unicode.IsControl(character) || unicode.Is(unicode.Bidi_Control, character) {
			return -1
		}
		return character
	}, strings.ToValidUTF8(text, "�"))
}

// cut keeps at most limit bytes without splitting a character.
func cut(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}
