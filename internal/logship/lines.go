package logship

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	maxRecordBytes = 8 * 1024
	levelWindow    = 200 // a level is looked for at the start of a line only
	beginKey       = "PRIVATE KEY-----"
)

// page is what one read of a container log produced.
type page struct {
	records []otlp.LogRecord
	// last is the timestamp of the last complete line, or zero.
	last time.Time
	// malformed counts the lines without a timestamp.
	malformed int
}

// parse reads kubelet lines ("<RFC 3339 time> <text>") newer than after. Continuation lines, such
// as the frames of a stack trace, join the record they belong to. cut says that the data stopped
// at the size limit, so an unfinished last line is left for the next read.
func parse(data []byte, after time.Time, cut bool) page {
	var result page
	var text strings.Builder
	var at time.Time
	var level string
	inKey := false
	finish := func() {
		if body := strings.TrimRight(telemetry.SanitizeText(text.String(), maxRecordBytes), " \t\r\n"); body != "" {
			result.records = append(result.records, otlp.LogRecord{
				TimeUnixNano:   otlp.Nanos(at.UnixNano()), // #nosec G115 -- after 1970, see below
				SeverityNumber: severityNumber(level), SeverityText: level,
				Body: otlp.Value{StringValue: body},
			})
		}
		text.Reset()
	}
	for len(data) > 0 {
		line, rest, complete := bytes.Cut(data, []byte("\n"))
		if !complete && cut && (result.last.After(after) || result.malformed > 0) {
			break
		}
		data = rest
		stamp, content, _ := bytes.Cut(line, []byte(" "))
		moment, err := time.Parse(time.RFC3339Nano, string(stamp[:min(len(stamp), 64)]))
		if err != nil || moment.Year() < 1971 {
			result.malformed++
			continue
		}
		if !moment.After(after) {
			continue // the API repeats the whole second
		}
		result.last = moment
		if inKey { // the body of a private key, one line at a time
			inKey = !bytes.Contains(content, []byte("-----END"))
			continue
		}
		inKey = bytes.Contains(content, []byte(beginKey)) && !bytes.Contains(content, []byte("-----END"))
		if text.Len() > 0 && continues(content) && text.Len()+len(content) < maxRecordBytes {
			text.WriteByte('\n')
			text.Write(content)
			continue
		}
		finish()
		at, level = moment, levelOf(content)
		text.Write(content[:min(len(content), 2*maxRecordBytes)])
	}
	finish()
	return result
}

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

func filterLevels(records []otlp.LogRecord, minimum string) ([]otlp.LogRecord, int) {
	if minimum == "" {
		return records, 0
	}
	threshold := severityNumber(minimum)
	kept := records[:0]
	filtered := 0
	for _, record := range records {
		if record.SeverityNumber != 0 && record.SeverityNumber < threshold {
			filtered++
			continue
		}
		kept = append(kept, record)
	}
	return kept, filtered
}

// continues recognizes the lines that only make sense after the previous one.
func continues(content []byte) bool {
	return bytes.HasPrefix(content, []byte(" ")) || bytes.HasPrefix(content, []byte("\t")) ||
		bytes.HasPrefix(content, []byte("Caused by:"))
}

var (
	levelWord  = regexp.MustCompile(`\b(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL|CRITICAL|PANIC)\b`)
	levelField = regexp.MustCompile(`(?i)\b(?:level|lvl|severity)=["']?([a-z]{4,8})`)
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
	if match := levelField.FindSubmatch(head); match != nil {
		return string(match[1])
	}
	return string(levelWord.Find(head))
}
