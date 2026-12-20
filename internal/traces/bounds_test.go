package traces

import (
	"context"
	"encoding/json"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// allocatedBytes reports the bytes allocated by decoding body.
func allocatedBytes(t *testing.T, body string, out *collected) (uint64, error) {
	t.Helper()
	data := []byte(body)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err := decodeJSON(data, out)
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc, err
}

func TestSecurityJSONDecodingDoesNotMaterializeArrays(t *testing.T) {
	empty := strings.Repeat("{},", 200_000) + "{}"
	for name, body := range map[string]string{
		"resources":            `{"resourceSpans":[` + empty + `]}`,
		"scopes":               `{"resourceSpans":[{"scopeSpans":[` + empty + `]}]}`,
		"resource attributes":  `{"resourceSpans":[{"resource":{"attributes":[` + empty + `]}}]}`,
		"span attributes":      `{"resourceSpans":[{"scopeSpans":[{"spans":[{"attributes":[` + empty + `]}]}]}]}`,
		"events":               `{"resourceSpans":[{"scopeSpans":[{"spans":[{"events":[` + empty + `]}]}]}]}`,
		"event attributes":     `{"resourceSpans":[{"scopeSpans":[{"spans":[{"events":[{"attributes":[` + empty + `]}]}]}]}]}`,
		"spans past the limit": `{"resourceSpans":[{"scopeSpans":[{"spans":[` + empty + `]}]}]}`,
	} {
		allocated, err := allocatedBytes(t, body, newCollected(10, 10))
		if err != nil && name != "spans past the limit" {
			t.Errorf("%s: %v", name, err)
		}
		if allocated > uint64(len(body)) {
			t.Errorf("%s: %d bytes allocated for a body of %d", name, allocated, len(body))
		}
	}
}

func TestJSONKeepsTheLimitsAndTheFieldOrder(t *testing.T) {
	var attributes strings.Builder
	for i := range maxRawAttributes + 5 {
		attributes.WriteString(`{"key":"k` + strings.Repeat("x", i) + `","value":{"stringValue":"v"}},`)
	}
	// scopeSpans before resource, events before attributes, unknown fields and null values.
	body := `{"other":[1,{"a":null}],"resourceSpans":[null,{"scopeSpans":[{"scope":{},"spans":[null,{"events":[{"attributes":[{"key":"exception.type","value":{"stringValue":"IOError"}}],"name":"exception"}],` +
		`"attributes":[` + attributes.String() + `{"key":"last","value":{"stringValue":"v"}}],"traceId":"` + traceID + `","spanId":"` + spanID + `","startTimeUnixNano":"1","endTimeUnixNano":"2"}]}],` +
		`"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"payments"}}]}}]}`
	result := newCollected(10, 10)
	if err := decodeJSON([]byte(body), result); err != nil {
		t.Fatal(err)
	}
	if result.spans != 1 || result.invalid != 1 {
		t.Fatalf("spans %d invalid %d", result.spans, result.invalid)
	}
	var kept *group
	for _, candidate := range result.groups {
		if candidate.service == "payments" {
			kept = candidate
		}
	}
	if kept == nil || len(kept.spans) != 1 {
		t.Fatal("span not in its resource")
	}
	found := false
	for _, attribute := range kept.spans[0].Attributes {
		found = found || attribute.Key == "exception.type"
		if attribute.Key == "last" {
			t.Error("kept an attribute past the limit")
		}
	}
	if !found {
		t.Error("lost the exception")
	}
	for _, invalid := range []string{`[]`, `{"resourceSpans":{}}`, `{"resourceSpans":[1]}`, `{}{}`, `{"resourceSpans":[`, `{"resourceSpans":[{"scopeSpans":[{"spans":[{"kind":"x"}]}]}]}`} {
		if err := decodeJSON([]byte(invalid), newCollected(10, 10)); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
	if err := decodeJSON([]byte(`null`), newCollected(10, 10)); err != nil {
		t.Error(err)
	}
}

func TestSecurityTraceCredentialsAndCommands(t *testing.T) {
	for _, key := range []string{"api-key", "access_key", "private_key", "account_key", "pwd", "bearer", "signature", "sig"} {
		if len(cleanAttributes(map[string]string{key: "opaque"})) != 0 {
			t.Errorf("kept %s", key)
		}
	}
	for _, system := range []string{"redis", "memcached"} {
		for _, space := range []string{" ", "\t", "\n", "\r", "\v", "\f", "\u00a0", "\u2003"} {
			if withoutLiterals("  SET"+space+"customer private", system) != "SET" {
				t.Errorf("kept the arguments after %q", space)
			}
		}
	}
}

func TestSamplingReleasesDiscardedSpans(t *testing.T) {
	result := newCollected(100, 1)
	original := make([]otlp.Span, 100)
	for i := range original {
		original[i].TraceID = strings.Repeat("f", 32)
	}
	original[0].TraceID = traceID
	result.group(nil).spans = original
	result.spans = len(original)
	result.sampled(5000)
	if original[1].TraceID != "" || cap(result.groups[0].spans) > 2 || result.spans != 1 {
		t.Fatal("retained discarded spans")
	}
	result.groups[0].spans = []otlp.Span{{TraceID: strings.Repeat("f", 32)}}
	result.sampled(5000)
	if result.groups[0].spans != nil {
		t.Fatal("retained an empty array")
	}
}

func TestBatchShutdownBoundsAllDeliveries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls, releases := 0, 0
		pending := newBatcher(config.TracesBatch{SendBatchMaxSize: 1}, func(deliveryContext context.Context, _ otlp.TracesRequest) error {
			calls++
			select {
			case <-deliveryContext.Done():
			case <-time.After(time.Minute):
			}
			return errRetry
		})
		go pending.run()
		go func() {
			if err := pending.submit(t.Context(), resourceRequest("test", 4), 4, func() { releases++ }); err != errRetry {
				t.Error(err)
			}
		}()
		synctest.Wait()
		started := time.Now()
		pending.stop()
		if time.Since(started) > shutdownTimeout || calls != 1 || releases != 1 {
			t.Errorf("shutdown %v calls %d releases %d", time.Since(started), calls, releases)
		}
	})
}

func TestBatchShutdownDoesNotWaitForAFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		pending := newBatcher(config.TracesBatch{}, func(context.Context, otlp.TracesRequest) error {
			<-release
			return nil
		})
		go pending.run()
		results := make(chan error, batchQueue+2)
		for range batchQueue + 2 {
			go func() { results <- pending.submit(t.Context(), resourceRequest("test", 1), 1, func() {}) }()
		}
		synctest.Wait() // one delivery runs, the queue is full and one request waits to enqueue
		stopped := make(chan struct{})
		go func() {
			pending.stop()
			close(stopped)
		}()
		synctest.Wait()
		select {
		case err := <-results:
			if err != errRetry {
				t.Errorf("waiting request: %v", err)
			}
		default:
			t.Error("a request still waits to enqueue")
		}
		close(release)
		<-stopped
	})
}

func TestAdmissionDeadlineIncludesSlotAndBatchWait(t *testing.T) {
	for _, batched := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			server := &Server{settings: config.DefaultTracesReceiver(), deliveries: make(chan struct{})}
			if batched {
				pending := newBatcher(config.TracesBatch{}, nil)
				defer pending.cancelDeliveries()
				for range cap(pending.items) {
					pending.items <- nil
				}
				server.batch.Store(pending)
			}
			requestContext, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			start := time.Now()
			err := server.admit(requestContext, inventory.Pod{}, &collected{spans: 1})
			if err != errRetry || time.Since(start) != forwardTimeout || server.pending.Load() != 0 {
				t.Fatalf("batched %v: %v after %v, pending %d", batched, err, time.Since(start), server.pending.Load())
			}
		})
	}
}

func TestSplitBatchRetryTakesPrecedence(t *testing.T) {
	for _, outcomes := range [][]error{{errRejected, errRetry}, {errRetry, errRejected}, {errFailed, errRetry}} {
		pending := newBatcher(config.TracesBatch{SendBatchMaxSize: 1}, func(context.Context, otlp.TracesRequest) error {
			result := outcomes[0]
			outcomes = outcomes[1:]
			return result
		})
		go pending.run()
		requestContext, cancel := context.WithTimeout(t.Context(), time.Second)
		err := pending.submit(requestContext, resourceRequest("service", 2), 2, func() {})
		cancel()
		pending.stop()
		if err != errRetry {
			t.Errorf("split result: %v", err)
		}
	}
}

func TestSecurityJSONFieldRetentionAndNumbers(t *testing.T) {
	original := strings.Repeat("a", 1<<20)
	cut := boundedString(original, maxFieldBytes)
	if len(cut) != maxFieldBytes || unsafe.StringData(cut) == unsafe.StringData(original) {
		t.Error("truncated field retains the original")
	}
	raw := `[{"key":"overflow","value":{"intValue":"9223372036854775808"}},
 {"key":"huge","value":{"doubleValue":"` + original + `"}},
 {"key":"invalid","value":{"intValue":{"data":"hidden"}}},
 {"key":"infinite","value":{"doubleValue":1e999}},
 {"key":"integer","value":{"intValue":"-9223372036854775808"}},
 {"key":"double","value":{"doubleValue":1.5}}]`
	attributes := map[string]string{}
	if err := decodeAttributes(json.NewDecoder(strings.NewReader(raw)), attributes); err != nil {
		t.Fatal(err)
	}
	if len(attributes) != 2 || attributes["integer"] != "-9223372036854775808" || attributes["double"] != "1.5" {
		t.Errorf("kept %d attributes", len(attributes))
	}
}
