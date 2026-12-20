package export

import (
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

func logRequestBody(t *testing.T, request otlp.LogsRequest) []byte {
	t.Helper()
	target := &destination{fragmentLimit: 1 << 20, shards: []*shard{{}}}
	plans, dropped := target.logFragments(groupLogs(request))
	if dropped != 0 || len(plans) != 1 {
		t.Fatalf("got %d fragments, %d dropped logs", len(plans), dropped)
	}
	return target.requestBody([]*fragment{plans[0].fragment})
}

func traceRequestBody(t *testing.T, request otlp.TracesRequest) []byte {
	t.Helper()
	target := &destination{fragmentLimit: 1 << 20, shards: []*shard{{}}}
	plans, dropped, _ := target.traceFragments(request)
	if dropped != 0 || len(plans) > 1 {
		t.Fatalf("got %d fragments, %d oversized spans", len(plans), dropped)
	}
	if len(plans) == 0 {
		return nil
	}
	return target.requestBody([]*fragment{plans[0].fragment})
}

// otlpFieldTables lists every field emitted by the encoders and its protobuf wire type.
// Keeping this table beside the structural test makes an accidental envelope shift fail at
// the message where it happens instead of being accepted as another length-delimited value.
var otlpFieldTables = map[string]map[uint64]uint64{
	"ExportMetricsServiceRequest": {1: 2},
	"ResourceMetrics":             {1: 2, 2: 2, 3: 2},
	"ScopeMetrics":                {1: 2, 2: 2, 3: 2},
	"Metric":                      {1: 2, 2: 2, 3: 2, 5: 2, 7: 2},
	"Gauge":                       {1: 2},
	"Sum":                         {1: 2, 2: 0, 3: 0},
	"NumberDataPoint":             {1: 2, 2: 1, 3: 1, 4: 1, 5: 2, 6: 1, 7: 2, 8: 0},
	"ExportLogsServiceRequest":    {1: 2},
	"ResourceLogs":                {1: 2, 2: 2, 3: 2},
	"ScopeLogs":                   {1: 2, 2: 2, 3: 2},
	"LogRecord":                   {1: 1, 2: 0, 3: 2, 5: 2, 6: 2, 9: 2, 10: 2},
	"ExportTraceServiceRequest":   {1: 2},
	"ResourceSpans":               {1: 2, 2: 2, 3: 2},
	"ScopeSpans":                  {1: 2, 2: 2, 3: 2},
	"Span":                        {1: 2, 2: 2, 4: 2, 5: 2, 6: 0, 7: 1, 8: 1, 9: 2, 15: 2},
	"Status":                      {2: 2, 3: 0},
	"Resource":                    {1: 2},
	"KeyValue":                    {1: 2, 2: 2},
	"AnyValue":                    {1: 2},
}

func validateOTLPMessage(t *testing.T, messageName string, data []byte) []wireField {
	t.Helper()
	fields, err := readWire(data)
	if err != nil {
		t.Fatalf("%s is not protobuf: %v", messageName, err)
	}
	expectedFields, ok := otlpFieldTables[messageName]
	if !ok {
		t.Fatalf("missing expected field table for %s", messageName)
	}
	for _, fieldValue := range fields {
		wireType, known := expectedFields[fieldValue.number]
		if !known {
			t.Fatalf("%s has unexpected field %d", messageName, fieldValue.number)
		}
		if fieldValue.wire != wireType {
			t.Fatalf("%s field %d has wire type %d, want %d", messageName, fieldValue.number, fieldValue.wire, wireType)
		}
	}
	return fields
}

func fieldsWithNumber(t *testing.T, fields []wireField, number uint64) []wireField {
	t.Helper()
	result := []wireField{}
	for _, fieldValue := range fields {
		if fieldValue.number == number {
			result = append(result, fieldValue)
		}
	}
	if len(result) == 0 {
		t.Fatalf("missing field %d", number)
	}
	return result
}

func validateAttribute(t *testing.T, data []byte) {
	fields := validateOTLPMessage(t, "KeyValue", data)
	for _, fieldValue := range fieldsWithNumber(t, fields, 2) {
		validateOTLPMessage(t, "AnyValue", fieldValue.value)
	}
}

func validateResource(t *testing.T, data []byte) {
	for _, fieldValue := range validateOTLPMessage(t, "Resource", data) {
		if fieldValue.number == 1 {
			validateAttribute(t, fieldValue.value)
		}
	}
}

func validateMetricPoint(t *testing.T, data []byte, cumulative bool) {
	fields := validateOTLPMessage(t, "NumberDataPoint", data)
	pointTime := fieldsWithNumber(t, fields, 3)[0].fixed
	if pointTime == 0 {
		t.Fatal("metric point has no positive time_unix_nano")
	}
	if cumulative {
		startTime := fieldsWithNumber(t, fields, 2)[0].fixed
		if startTime == 0 || startTime > pointTime {
			t.Fatalf("metric sum has invalid start_time_unix_nano %d for time_unix_nano %d", startTime, pointTime)
		}
	}
	for _, fieldValue := range fields {
		if fieldValue.number == 7 {
			validateAttribute(t, fieldValue.value)
		}
	}
}

func validateMetric(t *testing.T, data []byte) {
	for _, fieldValue := range validateOTLPMessage(t, "Metric", data) {
		switch fieldValue.number {
		case 5:
			for _, point := range fieldsWithNumber(t, validateOTLPMessage(t, "Gauge", fieldValue.value), 1) {
				validateMetricPoint(t, point.value, false)
			}
		case 7:
			for _, point := range fieldsWithNumber(t, validateOTLPMessage(t, "Sum", fieldValue.value), 1) {
				validateMetricPoint(t, point.value, true)
			}
		}
	}
}

func validateMetricExport(t *testing.T, data []byte) {
	for _, resourceMetric := range validateOTLPMessage(t, "ExportMetricsServiceRequest", data) {
		for _, resourceField := range fieldsWithNumber(t, validateOTLPMessage(t, "ResourceMetrics", resourceMetric.value), 1) {
			validateResource(t, resourceField.value)
		}
		for _, scopeMetric := range fieldsWithNumber(t, validateOTLPMessage(t, "ResourceMetrics", resourceMetric.value), 2) {
			for _, metric := range fieldsWithNumber(t, validateOTLPMessage(t, "ScopeMetrics", scopeMetric.value), 2) {
				validateMetric(t, metric.value)
			}
		}
	}
}

func validateLogsExport(t *testing.T, data []byte) {
	for _, resourceLog := range validateOTLPMessage(t, "ExportLogsServiceRequest", data) {
		resourceFields := validateOTLPMessage(t, "ResourceLogs", resourceLog.value)
		for _, resourceField := range fieldsWithNumber(t, resourceFields, 1) {
			validateResource(t, resourceField.value)
		}
		for _, scopeLog := range fieldsWithNumber(t, resourceFields, 2) {
			for _, record := range fieldsWithNumber(t, validateOTLPMessage(t, "ScopeLogs", scopeLog.value), 2) {
				fields := validateOTLPMessage(t, "LogRecord", record.value)
				for _, item := range fieldsWithNumber(t, fields, 6) {
					validateAttribute(t, item.value)
				}
				if len(field(t, fields, 9).value) != 16 || len(field(t, fields, 10).value) != 8 {
					t.Fatal("wrong binary log ID lengths")
				}
				for _, body := range fields {
					if body.number == 5 {
						validateOTLPMessage(t, "AnyValue", body.value)
					}
				}
			}
		}
	}
}

func validateTracesExport(t *testing.T, data []byte) {
	for _, resourceSpan := range validateOTLPMessage(t, "ExportTraceServiceRequest", data) {
		resourceFields := validateOTLPMessage(t, "ResourceSpans", resourceSpan.value)
		for _, resourceField := range fieldsWithNumber(t, resourceFields, 1) {
			validateResource(t, resourceField.value)
		}
		for _, scopeSpan := range fieldsWithNumber(t, resourceFields, 2) {
			for _, span := range fieldsWithNumber(t, validateOTLPMessage(t, "ScopeSpans", scopeSpan.value), 2) {
				for _, spanField := range validateOTLPMessage(t, "Span", span.value) {
					switch spanField.number {
					case 9:
						validateAttribute(t, spanField.value)
					case 15:
						validateOTLPMessage(t, "Status", spanField.value)
					}
				}
			}
		}
	}
}

func TestOTLPEncodersUseStrictMessageStructures(t *testing.T) {
	memoryLimit, cpuLimit := int64(64), 250.0
	terminationReason := "Error"
	sample := telemetry.MetricSample{
		Timestamp: processStartTime.Add(time.Second), Identity: telemetry.PodIdentity{Cluster: "cluster", Namespace: "namespace", Workload: "workload", Pod: "pod"},
		WorkloadKind: "Deployment", Container: "container", MemoryBytes: 32, MemoryLimitBytes: &memoryLimit, CPUMillicores: 100,
		CPULimitMillicores: &cpuLimit, Phase: "Running", Restarts: 2, LastTerminationReason: &terminationReason,
	}
	validateMetricExport(t, encodeMetrics([]telemetry.MetricSample{sample}, (&cpuCounter{}).update([]telemetry.MetricSample{sample})))
	validateMetricExport(t, encodeWorkloads([]telemetry.WorkloadMetric{{Namespace: "namespace", Name: "workload", Cluster: "cluster", ServiceName: "workload", Kind: "deployments", Desired: 2, Available: 1}}))
	validateMetricExport(t, encodeSelfMetrics([]selfmetrics.Sample{{Name: "cycles_total", Value: 1}, {Name: "cycle_duration_seconds", Value: 0.5}}, "dev"))
	logs := otlp.LogsRequest{ResourceLogs: []otlp.ResourceLogs{{
		Resource: otlp.Resource{Attributes: []otlp.Attribute{otlp.String("service.name", "service")}},
		ScopeLogs: []otlp.ScopeLogs{{LogRecords: []otlp.LogRecord{{
			TimeUnixNano: 10, SeverityNumber: 17, SeverityText: "ERROR", Body: otlp.Value{StringValue: "message"},
			Attributes: []otlp.Attribute{otlp.String("request.id", "42")},
			TraceID:    "00112233445566778899aabbccddeeff", SpanID: "0011223344556677",
		}}}},
	}}}
	validateLogsExport(t, logRequestBody(t, logs))
	traces := otlp.TracesRequest{ResourceSpans: []otlp.ResourceSpans{{
		Resource: otlp.Resource{Attributes: []otlp.Attribute{otlp.String("service.name", "service")}},
		ScopeSpans: []otlp.ScopeSpans{{Spans: []otlp.Span{{
			TraceID: "00112233445566778899aabbccddeeff", SpanID: "0011223344556677", ParentSpanID: "8899aabbccddeeff",
			Name: "operation", Kind: 1, StartTimeUnixNano: 10, EndTimeUnixNano: 20,
			Attributes: []otlp.Attribute{otlp.String("key", "value")}, Status: otlp.Status{Code: 2, Message: "failed"},
		}}}},
	}}}
	validateTracesExport(t, traceRequestBody(t, traces))
}

func TestSecurityInvalidLogIDsDoNotReachProtobuf(t *testing.T) {
	for _, record := range []otlp.LogRecord{
		{TraceID: "00000000000000000000000000000000", SpanID: "0000000000000000"},
		{TraceID: "g0112233445566778899aabbccddeeff", SpanID: "001122334455667z"},
		{TraceID: "abcd", SpanID: "1234"},
	} {
		fields := validateOTLPMessage(t, "LogRecord", encodeLogRecord(record))
		for _, item := range fields {
			if item.number == 9 || item.number == 10 {
				t.Fatal("invalid correlation reached the wire")
			}
		}
	}
}
