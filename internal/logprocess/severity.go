package logprocess

import (
	"strconv"
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// The OTLP severity numbers of the start of each range, and their texts.
var severityTexts = map[int32]string{1: "TRACE", 5: "DEBUG", 9: "INFO", 13: "WARN", 17: "ERROR", 21: "FATAL"}

// textLevels maps the usual level words, lowercase, to an OTLP severity number.
var textLevels = map[string]int32{
	"trace": 1, "trc": 1,
	"debug": 5, "dbg": 5,
	"info": 9, "inf": 9, "information": 9, "informational": 9, "notice": 9,
	"warn": 13, "wrn": 13, "warning": 13,
	"error": 17, "err": 17, "eror": 17,
	"fatal": 21, "ftl": 21, "critical": 21, "crit": 21, "panic": 21, "alert": 21, "emerg": 21, "emergency": 21,
}

// severityNumber is the OTLP number of a level word, or 0 when it is unknown.
func severityNumber(level string) int32 {
	if len(level) > 16 {
		return 0
	}
	return textLevels[strings.ToLower(strings.TrimSpace(level))]
}

// numericSeverity converts a numeric level of an explicitly chosen convention; they are
// incompatible with one another, so none is guessed.
func numericSeverity(format, level string) int32 {
	if format == "off" || format == "" || len(level) > 4 {
		return 0
	}
	value, err := strconv.Atoi(level)
	if err != nil {
		return 0
	}
	switch format {
	case "otlp":
		if value >= 1 && value <= 24 {
			return int32(value) // #nosec G115 -- from 1 to 24
		}
	case "syslog":
		return map[int]int32{0: 21, 1: 21, 2: 21, 3: 17, 4: 13, 5: 9, 6: 9, 7: 5}[value]
	case "pino":
		return map[int]int32{10: 1, 20: 5, 30: 9, 40: 13, 50: 17, 60: 21}[value]
	}
	return 0
}

// severity sets one consistent severity: the number and a fixed text from it. A level from an
// extracted field wins over the one the reader found. An unknown level keeps no text, so the
// severity cannot carry application text; it reports false when unknown levels are dropped.
func (processor *Processor) severity(record *otlp.LogRecord, values *fieldValues) bool {
	level, number := record.SeverityText, int32(0)
	for _, index := range processor.levelFields {
		if values.present[index] && values.values[index] != "" {
			level = values.values[index]
			number = numericSeverity(processor.settings.Level.NumericFormat, level)
			break
		}
	}
	if number == 0 {
		number = severityNumber(level)
	}
	if number == 0 && level == "" && record.SeverityNumber >= 1 && record.SeverityNumber <= 24 {
		number = record.SeverityNumber
	}
	if number == 0 {
		record.SeverityNumber, record.SeverityText = 0, ""
		return level == "" || processor.settings.Level.KeepUnknown
	}
	record.SeverityNumber, record.SeverityText = number, severityTexts[(number-1)/4*4+1]
	return true
}
