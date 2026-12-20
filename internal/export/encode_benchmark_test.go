package export

import (
	"strings"
	"testing"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

func BenchmarkEncode1000Logs(b *testing.B) {
	target := &destination{fragmentLimit: 1 << 20, shards: []*shard{{}}}
	request := logsWith(strings.Repeat("x", 128))
	scope := &request.ResourceLogs[0].ScopeLogs[0]
	record := scope.LogRecords[0]
	record.SeverityNumber, record.SeverityText = 17, "ERROR"
	scope.LogRecords = make([]otlp.LogRecord, 1000)
	for i := range scope.LogRecords {
		scope.LogRecords[i] = record
	}
	b.ReportAllocs()
	for b.Loop() {
		plans, dropped := target.logFragments(groupLogs(request))
		if dropped != 0 || len(plans) != 1 || plans[0].fragment.count != 1000 || len(target.requestBody([]*fragment{plans[0].fragment})) == 0 {
			b.Fatal("invalid batch")
		}
	}
}
