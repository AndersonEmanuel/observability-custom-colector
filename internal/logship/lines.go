package logship

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	// maxRecordBytes bounds one record, also when stack-trace lines are joined.
	maxRecordBytes = 8 * 1024
	levelWindow    = 200 // a level is looked for at the start of a line only
	// maxKeyLines ends a private key that never ends: a 16,384-bit RSA key has about 200 lines.
	maxKeyLines = 256
	// maxKeyLineBytes is longer than any line of a PEM block (64 characters).
	maxKeyLineBytes = 128
)

func severityNumber(level string) int32 {
	switch strings.ToUpper(level) {
	case "TRACE":
		return 1
	case "DEBUG":
		return 5
	case "INFO":
		return 9
	case "WARN", "WARNING":
		return 13
	case "ERROR":
		return 17
	case "FATAL", "CRITICAL", "PANIC":
		return 21
	default:
		return 0
	}
}

// continues recognizes the lines that only make sense after the previous one: indented frames of
// Java, Python, .NET and Go, and the causes of an exception.
func continues(content []byte) bool {
	if len(content) == 0 {
		return false
	}
	if content[0] == ' ' || content[0] == '\t' {
		return true
	}
	for _, prefix := range continuationPrefixes {
		if bytes.HasPrefix(content, prefix) {
			return true
		}
	}
	return false
}

var continuationPrefixes = [][]byte{
	[]byte("Caused by:"), []byte("Suppressed:"), []byte("... "),
	[]byte("During handling of the above exception"), []byte("The above exception was the direct cause"),
	[]byte("--- End of inner exception stack trace ---"), []byte("created by "),
}

var (
	levelWord  = regexp.MustCompile(`\b(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL|CRITICAL|PANIC)\b`)
	levelField = regexp.MustCompile(`(?i)\b(?:level|lvl|severity)=["']?([a-z]{4,8})`)
	// The literals without which the expressions above cannot match: most lines skip both.
	levelWordLiterals  = telemetry.NewLiteralSet(false, "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL", "CRITICAL", "PANIC")
	levelFieldLiterals = telemetry.NewLiteralSet(true, "level=", "lvl=", "severity=")
)

// levelOf finds the level of a JSON, key=value or plain line. Empty means unknown.
func levelOf(content []byte) string {
	if trimmed := bytes.TrimSpace(content); len(trimmed) > 1 && trimmed[0] == '{' {
		var fields struct {
			Level    any `json:"level"`
			Severity any `json:"severity"`
			Lvl      any `json:"lvl"`
		}
		if json.Unmarshal(trimmed, &fields) == nil {
			for _, value := range []any{fields.Level, fields.Severity, fields.Lvl} {
				if text, ok := value.(string); ok && text != "" {
					return telemetry.SanitizeLabel(text, 16)
				}
			}
			return ""
		}
	}
	head := content[:min(len(content), levelWindow)]
	if telemetry.ContainsAny(levelFieldLiterals, head) {
		if match := levelField.FindSubmatch(head); match != nil {
			return string(match[1])
		}
	}
	if !telemetry.ContainsAny(levelWordLiterals, head) {
		return ""
	}
	return string(levelWord.Find(head))
}

// beginsKey finds the header of a PEM private key whose end is not on the same line.
func beginsKey(content []byte) bool {
	return bytes.Contains(content, []byte("-----BEGIN")) && bytes.Contains(content, []byte("PRIVATE KEY-----")) &&
		!bytes.Contains(content, []byte("-----END"))
}

func endsKey(content []byte) bool { return bytes.Contains(content, []byte("-----END")) }

// keyMaterial recognizes what can be inside a PEM block: base64 lines, empty lines and the
// Proc-Type and DEK-Info headers of an encrypted key. Anything else ends a key that has no end line.
func keyMaterial(content []byte) bool {
	trimmed := bytes.TrimSpace(content)
	if len(trimmed) > maxKeyLineBytes {
		return false
	}
	if bytes.HasPrefix(trimmed, []byte("Proc-Type:")) || bytes.HasPrefix(trimmed, []byte("DEK-Info:")) {
		return true
	}
	for _, character := range trimmed {
		if !(character >= 'A' && character <= 'Z' || character >= 'a' && character <= 'z' ||
			character >= '0' && character <= '9' || character == '+' || character == '/' || character == '=') {
			return false
		}
	}
	return true
}
