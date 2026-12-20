package telemetry

import "testing"

var benchLines = []string{
	`2026-12-19T22:10:01.123Z INFO benchmark-generator sequence=12345 message="order processed" user_id=42 latency_ms=17`,
	`{"time":"2026-12-19T22:10:01.123Z","level":"info","msg":"request served","path":"/api/orders/123","status":200,"duration_ms":12}`,
}

func BenchmarkSanitizeText(b *testing.B) {
	for i := 0; i < b.N; i++ {
		SanitizeText(benchLines[i%2], 64*1024)
	}
}

func BenchmarkCleanLog(b *testing.B) {
	for i := 0; i < b.N; i++ {
		CleanLog(benchLines[i%2])
	}
}

func BenchmarkMaskSecrets(b *testing.B) {
	for i := 0; i < b.N; i++ {
		MaskSecrets(benchLines[i%2], nil)
	}
}
