package export

import (
	"encoding/binary"
	"errors"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

func tag(number int, wire byte) []byte {
	var buffer [10]byte
	bytesWritten := binary.PutUvarint(buffer[:], uint64(number<<3)|uint64(wire)) // #nosec G115 -- never negative
	return buffer[:bytesWritten]
}
func fieldBytes(number int, value []byte) []byte {
	buffer := tag(number, 2)
	var length [10]byte
	bytesWritten := binary.PutUvarint(length[:], uint64(len(value)))
	return append(append(buffer, length[:bytesWritten]...), value...)
}
func message(number int, fields ...[]byte) []byte {
	var value []byte
	for _, field := range fields {
		value = append(value, field...)
	}
	return fieldBytes(number, value)
}
func stringField(number int, value string) []byte { return fieldBytes(number, []byte(value)) }
func fixed64(number int, value uint64) []byte {
	buffer := append(tag(number, 1), make([]byte, 8)...)
	binary.LittleEndian.PutUint64(buffer[len(buffer)-8:], value)
	return buffer
}
func varint(number int, value uint64) []byte {
	buffer := tag(number, 0)
	var encodedValue [10]byte
	bytesWritten := binary.PutUvarint(encodedValue[:], value)
	return append(buffer, encodedValue[:bytesWritten]...)
}

func attribute(value otlp.Attribute) []byte {
	return append(stringField(1, value.Key), message(2, stringField(1, value.Value.StringValue))...)
}
func resource(value otlp.Resource) []byte {
	var fields []byte
	for _, resourceAttribute := range value.Attributes {
		fields = append(fields, fieldBytes(1, attribute(resourceAttribute))...)
	}
	return fields
}

func encodeLogs(value otlp.LogsRequest) []byte {
	var result []byte
	for _, resourceLogs := range value.ResourceLogs {
		var scopes []byte
		for _, scope := range resourceLogs.ScopeLogs {
			var records []byte
			for _, record := range scope.LogRecords {
				records = append(records, message(2, encodeLogRecord(record))...)
			}
			scopes = append(scopes, message(2, records)...)
		}
		result = append(result, message(1, message(1, resource(resourceLogs.Resource)), scopes)...)
	}
	return result
}

func hexBytes(value string) ([]byte, error) {
	if len(value)%2 != 0 {
		return nil, errors.New("invalid id")
	}
	result := make([]byte, len(value)/2)
	for i := range result {
		a, ok := hexNibble(value[2*i])
		b, ok2 := hexNibble(value[2*i+1])
		if !ok || !ok2 {
			return nil, errors.New("invalid id")
		}
		result[i] = a<<4 | b
	}
	return result, nil
}
func hexNibble(value byte) (byte, bool) {
	switch {
	case value >= '0' && value <= '9':
		return value - '0', true
	case value >= 'a' && value <= 'f':
		return value - 'a' + 10, true
	case value >= 'A' && value <= 'F':
		return value - 'A' + 10, true
	}
	return 0, false
}
func nonzero(value []byte) bool {
	for _, byteValue := range value {
		if byteValue != 0 {
			return true
		}
	}
	return false
}
func encodeTraces(value otlp.TracesRequest) []byte {
	var result []byte
	for _, resourceSpans := range value.ResourceSpans {
		var scopes []byte
		for _, scope := range resourceSpans.ScopeSpans {
			var spans []byte
			for _, span := range scope.Spans {
				if fields, _ := encodeSpan(span); fields != nil {
					spans = append(spans, message(2, fields)...)
				}
			}
			scopes = append(scopes, message(2, spans)...)
		}
		result = append(result, message(1, message(1, resource(resourceSpans.Resource)), scopes)...)
	}
	return result
}

func countLogs(value otlp.LogsRequest) int {
	count := 0
	for _, resource := range value.ResourceLogs {
		for _, scope := range resource.ScopeLogs {
			count += len(scope.LogRecords)
		}
	}
	return count
}
func countTraces(value otlp.TracesRequest) int {
	count := 0
	for _, resource := range value.ResourceSpans {
		for _, scope := range resource.ScopeSpans {
			count += len(scope.Spans)
		}
	}
	return count
}

// encodeLogRecord returns the fields of one LogRecord message.
func encodeLogRecord(record otlp.LogRecord) []byte {
	var fields []byte
	fields = append(fields, fixed64(1, uint64(record.TimeUnixNano))...)
	if record.SeverityNumber > 0 {
		fields = append(fields, varint(2, uint64(record.SeverityNumber))...)
	}
	if record.SeverityText != "" {
		fields = append(fields, stringField(3, record.SeverityText)...)
	}
	fields = append(fields, message(5, stringField(1, record.Body.StringValue))...)
	for _, item := range record.Attributes {
		fields = append(fields, fieldBytes(6, attribute(item))...)
	}
	if len(record.TraceID) == 32 {
		if decoded, err := hexBytes(record.TraceID); err == nil && nonzero(decoded) {
			fields = append(fields, fieldBytes(9, decoded)...)
		}
	}
	if len(record.SpanID) == 16 {
		if decoded, err := hexBytes(record.SpanID); err == nil && nonzero(decoded) {
			fields = append(fields, fieldBytes(10, decoded)...)
		}
	}
	return fields
}

// encodeSpan returns nil for an invalid trace or span ID and reports a discarded parent ID.
func encodeSpan(span otlp.Span) ([]byte, bool) {
	traceID, err := hexBytes(span.TraceID)
	if err != nil || len(traceID) != 16 || !nonzero(traceID) {
		return nil, false
	}
	spanID, err := hexBytes(span.SpanID)
	if err != nil || len(spanID) != 8 || !nonzero(spanID) {
		return nil, false
	}
	var fields []byte
	fields = append(fields, fieldBytes(1, traceID)...)
	fields = append(fields, fieldBytes(2, spanID)...)
	invalidParent := false
	if span.ParentSpanID != "" && len(span.ParentSpanID) != 16 {
		invalidParent = true
	} else if span.ParentSpanID != "" {
		parent, err := hexBytes(span.ParentSpanID)
		invalidParent = err != nil || !nonzero(parent)
		if !invalidParent {
			fields = append(fields, fieldBytes(4, parent)...)
		}
	}
	fields = append(fields, stringField(5, span.Name)...)
	fields = append(fields, varint(6, uint64(span.Kind))...) // #nosec G115 -- never negative
	fields = append(fields, fixed64(7, uint64(span.StartTimeUnixNano))...)
	fields = append(fields, fixed64(8, uint64(span.EndTimeUnixNano))...)
	for _, spanAttribute := range span.Attributes {
		fields = append(fields, fieldBytes(9, attribute(spanAttribute))...)
	}
	return append(fields, message(15, stringField(2, span.Status.Message), varint(3, uint64(span.Status.Code)))...), invalidParent // #nosec G115 -- never negative
}
