package export

import (
	"encoding/binary"
	"errors"
	"math"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

func tag(number int, wire byte) []byte {
	var b [10]byte
	n := binary.PutUvarint(b[:], uint64(number<<3)|uint64(wire)) // #nosec G115 -- never negative
	return b[:n]
}
func fieldBytes(number int, value []byte) []byte {
	b := tag(number, 2)
	var length [10]byte
	n := binary.PutUvarint(length[:], uint64(len(value)))
	return append(append(b, length[:n]...), value...)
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
	b := append(tag(number, 1), make([]byte, 8)...)
	binary.LittleEndian.PutUint64(b[len(b)-8:], value)
	return b
}
func varint(number int, value uint64) []byte {
	b := tag(number, 0)
	var v [10]byte
	n := binary.PutUvarint(v[:], value)
	return append(b, v[:n]...)
}

func attr(value otlp.Attribute) []byte {
	return append(stringField(1, value.Key), message(2, stringField(1, value.Value.StringValue))...)
}
func resource(value otlp.Resource) []byte {
	var fields []byte
	for _, attribute := range value.Attributes {
		fields = append(fields, fieldBytes(1, attr(attribute))...)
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
				var fields []byte
				fields = append(fields, fixed64(1, uint64(record.TimeUnixNano))...)
				if record.SeverityNumber > 0 {
					fields = append(fields, varint(2, uint64(record.SeverityNumber))...)
				}
				if record.SeverityText != "" {
					fields = append(fields, stringField(3, record.SeverityText)...)
				}
				fields = append(fields, message(5, stringField(1, record.Body.StringValue))...)
				records = append(records, message(2, fields)...)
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
	for _, b := range value {
		if b != 0 {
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
				traceID, err := hexBytes(span.TraceID)
				if err != nil || len(traceID) != 16 || !nonzero(traceID) {
					continue
				}
				spanID, err := hexBytes(span.SpanID)
				if err != nil || len(spanID) != 8 || !nonzero(spanID) {
					continue
				}
				var fields []byte
				fields = append(fields, fieldBytes(1, traceID)...)
				fields = append(fields, fieldBytes(2, spanID)...)
				if span.ParentSpanID != "" {
					parent, err := hexBytes(span.ParentSpanID)
					if err != nil || len(parent) != 8 || !nonzero(parent) {
						continue
					}
					fields = append(fields, fieldBytes(4, parent)...)
				}
				fields = append(fields, stringField(5, span.Name)...)
				fields = append(fields, varint(6, uint64(span.Kind))...) // #nosec G115 -- never negative
				fields = append(fields, fixed64(7, uint64(span.StartTimeUnixNano))...)
				fields = append(fields, fixed64(8, uint64(span.EndTimeUnixNano))...)
				for _, attribute := range span.Attributes {
					fields = append(fields, fieldBytes(9, attr(attribute))...)
				}
				fields = append(fields, message(15, stringField(2, span.Status.Message), varint(3, uint64(span.Status.Code)))...) // #nosec G115 -- never negative
				spans = append(spans, message(2, fields)...)
			}
			scopes = append(scopes, message(2, spans)...)
		}
		result = append(result, message(1, message(1, resource(resourceSpans.Resource)), scopes)...)
	}
	return result
}

type metricGroup struct {
	identity        telemetry.PodIdentity
	pointAttributes []byte
	resource        []byte
	points          map[string][]telemetry.MetricSample
	order           []string
}

func encodeMetrics(samples []telemetry.MetricSample) []byte {
	groups := map[telemetry.PodIdentity]*metricGroup{}
	var order []*metricGroup
	for _, sample := range samples {
		group := groups[sample.Identity]
		if group == nil {
			pod := inventory.Pod{Namespace: sample.Identity.Namespace, Name: sample.Identity.Pod,
				Workload: sample.Identity.Workload, WorkloadKind: sample.WorkloadKind}
			point := otlp.PointAttributes(sample.Identity.Cluster, pod, sample.WorkloadKind)
			var pointAttributes []byte
			for _, attribute := range point {
				pointAttributes = append(pointAttributes, fieldBytes(7, attr(attribute))...)
			}
			resourceAttributes := otlp.ResourceAttributes(sample.Identity.Cluster, pod,
				sample.Identity.Workload, "")
			var resource []byte
			for _, attribute := range resourceAttributes {
				resource = append(resource, fieldBytes(1, attr(attribute))...)
			}
			group = &metricGroup{
				identity: sample.Identity, pointAttributes: pointAttributes, resource: resource,
				points: map[string][]telemetry.MetricSample{},
			}
			groups[sample.Identity] = group
			order = append(order, group)
		}
		names := []string{"k8s.container.memory.usage", "k8s.container.cpu.usage", "k8s.container.restart.count"}
		if sample.MemoryLimitBytes != nil {
			names = append(names, "k8s.container.memory.limit")
		}
		if sample.CPULimitMillicores != nil {
			names = append(names, "k8s.container.cpu.limit")
		}
		for _, name := range names {
			if len(group.points[name]) == 0 {
				group.order = append(group.order, name)
			}
			group.points[name] = append(group.points[name], sample)
		}
	}
	var result []byte
	for _, group := range order {
		var metrics []byte
		for _, name := range group.order {
			samples := group.points[name]
			unit := ""
			var points []byte
			for _, sample := range samples {
				var value []byte
				switch name {
				case "k8s.container.memory.usage":
					unit = "By"
					value = fixed64(6, uint64(sample.MemoryBytes)) // #nosec G115 -- sfixed64 keeps the sign bits
				case "k8s.container.memory.limit":
					unit = "By"
					value = fixed64(6, uint64(*sample.MemoryLimitBytes)) // #nosec G115 -- sfixed64 keeps the sign bits
				case "k8s.container.cpu.usage":
					unit = "{cpu}"
					value = fixed64(4, math.Float64bits(sample.CPUMillicores/1000))
				case "k8s.container.cpu.limit":
					unit = "{cpu}"
					value = fixed64(4, math.Float64bits(*sample.CPULimitMillicores/1000))
				case "k8s.container.restart.count":
					unit = "{restart}"
					value = fixed64(6, uint64(sample.Restarts)) // #nosec G115 -- sfixed64 keeps the sign bits
				}
				point := append([]byte(nil), group.pointAttributes...)
				point = append(point, fieldBytes(7, attr(otlp.String("container", sample.Container)))...)
				point = append(point, fieldBytes(7, attr(otlp.String("k8s.container.name", sample.Container)))...)
				point = append(point, fixed64(3, uint64(sample.Timestamp.UnixNano()))...)
				point = append(point, value...)
				points = append(points, message(1, point)...)
			}
			metrics = append(metrics, message(2, stringField(1, name), stringField(3, unit), message(5, points))...)
		}
		result = append(result, message(1, message(1, group.resource), message(2, metrics))...)
	}
	return result
}
func countLogs(value otlp.LogsRequest) int {
	n := 0
	for _, resource := range value.ResourceLogs {
		for _, scope := range resource.ScopeLogs {
			n += len(scope.LogRecords)
		}
	}
	return n
}
func countTraces(value otlp.TracesRequest) int {
	n := 0
	for _, resource := range value.ResourceSpans {
		for _, scope := range resource.ScopeSpans {
			n += len(scope.Spans)
		}
	}
	return n
}
