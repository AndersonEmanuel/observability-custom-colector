package logship

import (
	"context"
	"io"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

func offLines() config.Logs {
	return config.Logs{LogSource: config.LogSource{MultilineMode: "off"}}
}

func TestStreamsFollowEveryContainerOfTheChosenNamespacesOnly(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "one"), line(time.Second, "two"))
	source.write("sidecar", line(0, "proxy"))
	other := testPod("other", 0, "app")
	other.Namespace = "kube-system"
	transport := &recordingTransport{}
	settings := offLines()
	settings.ExcludeContainers = []string{"side*"}
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app", "sidecar"), other)
	stop := runShipper(t, shipper)
	eventually(t, "two records", func() bool { return len(transport.sent()) == 2 })
	stop()
	if got := transport.bodies(); !slices.Equal(got, []string{"one", "two"}) {
		t.Errorf("got %q", got)
	}
	for _, request := range source.requestList() {
		if !request.Follow || request.Namespace != "shop" || request.Container != "app" || !request.Since.IsZero() {
			t.Errorf("unexpected request %+v", request)
		}
	}
}

func TestEqualTimestampsReconnectsAndOutOfOrderLinesLoseNothingAndRepeatNothing(t *testing.T) {
	source := newKubelet()
	source.closeFollow = true // every answer ends: the reader reconnects again and again
	same := 500 * time.Millisecond
	source.write("app", line(same, "a"), line(same, "b"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport, testPod("pay", 0, "app"))
	stop := runShipper(t, shipper)
	eventually(t, "first two", func() bool { return len(transport.sent()) == 2 })
	// Three more lines with the same timestamp, then stdout and stderr out of order.
	source.write("app", line(same, "c"), line(same, "d"), line(same, "e"),
		line(900*time.Millisecond, "late-stdout"), line(890*time.Millisecond, "early-stderr"),
		line(910*time.Millisecond, "next"))
	eventually(t, "all lines", func() bool { return len(transport.sent()) == 8 })
	time.Sleep(50 * time.Millisecond) // more reconnects: nothing may come twice
	stop()
	want := []string{"a", "b", "c", "d", "e", "late-stdout", "early-stderr", "next"}
	if got := transport.bodies(); !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
	if len(source.requestList()) < 3 {
		t.Error("the stream was not reopened")
	}
}

func TestStackTracesAreJoinedAcrossTimestampedLinesAndALoneLineIsNotHeld(t *testing.T) {
	source := newKubelet()
	source.write("app",
		line(0, "ERROR payment failed"),
		line(1, "java.lang.IllegalStateException: refused"),
		line(1, "\tat Pay.run(Pay.java:10)"),
		line(1, "Caused by: java.io.IOException"),
		line(1, "\t... 3 more"),
		line(2, `{"level":"warn","msg":"slow"}`))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, config.Logs{}, source, transport, testPod("pay", 0, "app"))
	stop := runShipper(t, shipper)
	// The stream stays open after the last line: it is sent after the multiline wait anyway.
	eventually(t, "three records", func() bool { return len(transport.sent()) == 3 })
	stop()
	got := transport.sent()
	if got[0].Body != "ERROR payment failed" || got[0].Level != "ERROR" {
		t.Errorf("first: %+v", got[0])
	}
	if !strings.HasPrefix(got[1].Body, "java.lang.IllegalStateException") || strings.Count(got[1].Body, "\n") != 3 {
		t.Errorf("stack trace: %q", got[1].Body)
	}
	if got[2].Level != "warn" || got[2].Time != uint64(start.Add(2).UnixNano()) {
		t.Errorf("json: %+v", got[2])
	}
}

func TestFirstLineModeAndMaxLines(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "2026 start one"), line(0, "detail"), line(0, "detail"), line(0, "detail"),
		line(0, "2026 start two"), line(0, "detail"))
	transport := &recordingTransport{}
	settings := config.Logs{LogSource: config.LogSource{MultilineMode: "firstline", MultilineMaxLines: 3}}
	settings.MultilineFirstLine = mustCompile(t, `^\d{4} `)
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"))
	stop := runShipper(t, shipper)
	eventually(t, "records", func() bool { return len(transport.sent()) == 3 })
	stop()
	want := []string{"2026 start one\ndetail\ndetail", "detail", "2026 start two\ndetail"}
	if got := transport.bodies(); !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
}

func TestSecurityPrivateKeysAcrossTimestampedLinesNeverLeave(t *testing.T) {
	source := newKubelet()
	payload := "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7"
	source.write("app",
		line(0, "loading key -----BEGIN PRIVATE KEY-----"),
		line(1, payload),
		line(1, payload),
		line(1, "-----END PRIVATE KEY-----"),
		line(2, "after the key"),
		line(3, "-----BEGIN RSA PRIVATE KEY-----"),
		line(3, payload),
		line(4, "an ordinary sentence ends an unterminated key"),
		line(5, "password=hunter2 user=a@b.example"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, config.Logs{}, source, transport, testPod("pay", 0, "app"))
	registry := selfmetrics.New("test")
	shipper.SetSelfMetrics(registry)
	stop := runShipper(t, shipper)
	eventually(t, "records", func() bool { return len(transport.sent()) == 5 })
	stop()
	for _, body := range transport.bodies() {
		if strings.Contains(body, payload[:20]) || strings.Contains(body, "hunter2") || strings.Contains(body, "a@b.example") {
			t.Errorf("secret sent: %q", body)
		}
	}
	if got := transport.bodies(); got[0] != "loading key [REDACTED]" || got[1] != "after the key" ||
		got[3] != "an ordinary sentence ends an unterminated key" {
		t.Errorf("got %q", got)
	}
}

func TestSecurityTerminalEscapesCannotHideAPrivateKey(t *testing.T) {
	source := newKubelet()
	payload := "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7"
	source.write("app",
		line(0, "-----BEGIN \x1b[1mPRIVATE KEY-----"),
		line(1, payload),
		line(1, "-----END PRIVATE KEY-----"),
		line(2, "first"),
		line(3, "-----BE\x1b[0mGIN RSA PRIVATE‎ KEY-----"),
		line(3, payload),
		line(3, "-----END RSA PRIVATE KEY-----"),
		line(4, "second"),
		line(5, "-----BEGIN EC PRIVATE KEY-----"),
		line(5, payload[:20]+"\x1b[0m"+payload[20:]),
		line(5, payload),
		line(5, "-----END EC PRIVATE KEY-----"),
		line(6, "third"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport, testPod("pay", 0, "app"))
	stop := runShipper(t, shipper)
	eventually(t, "records", func() bool { return len(transport.sent()) >= 6 })
	time.Sleep(20 * time.Millisecond)
	stop()
	got := transport.bodies()
	for _, body := range got {
		if strings.Contains(body, payload[:20]) || strings.Contains(body, payload[20:]) {
			t.Errorf("key material sent: %q", got)
			break
		}
	}
	if len(got) != 6 || got[1] != "first" || got[3] != "second" || got[5] != "third" {
		t.Errorf("got %q", got)
	}
}

func TestSecurityOversizedLinesAreCutAndFutureTimestampsDoNotMoveThePosition(t *testing.T) {
	source := newKubelet()
	future := time.Now().Add(48 * time.Hour).UTC().Format(time.RFC3339Nano)
	source.write("app", line(0, strings.Repeat("x", 3<<20)), future+" from the future\n", line(1, "after"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport, testPod("pay", 0, "app"))
	registry := selfmetrics.New("test")
	shipper.SetSelfMetrics(registry)
	stop := runShipper(t, shipper)
	eventually(t, "records", func() bool { return len(transport.sent()) == 3 })
	stop()
	got := transport.sent()
	if len(got[0].Body) != maxRecordBytes || !strings.HasPrefix(got[1].Body, future) || got[2].Body != "after" {
		t.Errorf("got %d %q %q", len(got[0].Body), got[1].Body, got[2].Body)
	}
	if at, _ := shipper.store.get(identity("prod-a", testPod("pay", 0), "app")); !at.last.Equal(start.Add(1)) {
		t.Errorf("position %v", at.last)
	}
}

func TestLevelsProcessorAndInvalidTargets(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "DEBUG noise"), line(1, "plain"), line(2, "ERROR kept"), line(3, "drop me"))
	transport := &recordingTransport{}
	settings := offLines()
	settings.MinLevel = "info"
	bad := testPod("bad", 0, "app")
	bad.UID = "../x"
	twin := testPod("pay", 0, "app") // the same UID twice identifies neither
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"), bad, testPod("ok", 0, "app"), twin)
	shipper.SetProcessor(dropping{"drop me"})
	stop := runShipper(t, shipper)
	eventually(t, "records", func() bool { return len(transport.sent()) == 2 })
	time.Sleep(20 * time.Millisecond)
	stop()
	if got := transport.bodies(); !slices.Equal(got, []string{"plain", "ERROR kept"}) {
		t.Errorf("got %q", got)
	}
	for _, request := range source.requestList() {
		if request.Pod != "ok" {
			t.Errorf("read %s", request.Pod)
		}
	}
	shipper.SetProcessor(nil)
	if _, ok := shipper.processor.(keepRecords); !ok {
		t.Error("nil processor")
	}
}

type dropping struct{ text string }

func (filter dropping) Process(records []otlp.LogRecord, resource otlp.Resource) []otlp.LogRecord {
	if len(resource.Attributes) == 0 {
		return nil
	}
	return slices.DeleteFunc(records, func(item otlp.LogRecord) bool { return item.Body.StringValue == filter.text })
}

func TestTheEndOfACrashedRunIsReadBeforeTheNewRun(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "first run"))
	transport := &recordingTransport{}
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{testPod("pay", 0, "app")})
	shipper := newTestShipper(t, offLines(), source, transport)
	shipper.pods = pods
	registry := selfmetrics.New("test")
	shipper.SetSelfMetrics(registry)
	stop := runShipper(t, shipper)
	eventually(t, "first run", func() bool { return len(transport.sent()) == 1 })
	// The container crashed twice: its last words are only in the previous run.
	source.mu.Lock()
	source.previous["app"] = []string{line(0, "first run"), line(time.Second, "panic: out of memory")}
	source.current["app"] = []string{line(2*time.Second, "second run")}
	source.mu.Unlock()
	pods.Set([]inventory.Pod{testPod("pay", 2, "app")})
	eventually(t, "both runs", func() bool { return len(transport.sent()) == 3 })
	stop()
	if got := transport.bodies(); !slices.Equal(got, []string{"first run", "panic: out of memory", "second run"}) {
		t.Errorf("got %q", got)
	}
	var previous kube.LogRequest
	for _, request := range source.requestList() {
		if request.Previous {
			previous = request
		}
	}
	if previous.MaxBytes != previousMaxBytes || previous.Follow {
		t.Errorf("previous request %+v", previous)
	}
	if !strings.Contains(render(t, registry), "log_sentinel_collector_log_missed_restarts_total 1") {
		t.Error("the missed restart was not counted")
	}
}

func TestSecurityANewRunStartsWithoutThePreviousRunsPosition(t *testing.T) {
	source := newKubelet()
	payload := "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7"
	run := []string{line(0, "first"), line(time.Second, "-----BEGIN PRIVATE KEY-----"), line(time.Second, payload)}
	source.write("app", run...)
	transport := &recordingTransport{}
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{testPod("pay", 0, "app")})
	shipper := newTestShipper(t, offLines(), source, transport)
	shipper.pods = pods
	stop := runShipper(t, shipper)
	eventually(t, "first run", func() bool { return len(transport.sent()) == 2 })
	// The run crashed inside a key. The new run starts with a word that looks like key material,
	// repeats the last timestamp of the old run and has a clock set back.
	source.mu.Lock()
	source.previous["app"] = run
	source.current["app"] = []string{line(1500*time.Millisecond, "Started"), line(time.Second, "same second"),
		line(500*time.Millisecond, "clock corrected"), line(2*time.Second, "now ready")}
	source.mu.Unlock()
	pods.Set([]inventory.Pod{testPod("pay", 1, "app")})
	eventually(t, "the new run", func() bool { return slices.Contains(transport.bodies(), "now ready") })
	time.Sleep(20 * time.Millisecond)
	stop()
	want := []string{"first", "[REDACTED]", "Started", "same second", "clock corrected", "now ready"}
	if got := transport.bodies(); !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
	if at, _ := shipper.store.get(identity("prod-a", testPod("pay", 1), "app")); at.restarts != 1 || at.inKey || !at.last.Equal(start.Add(2*time.Second)) {
		t.Errorf("position %+v", at)
	}
}

func render(t *testing.T, registry *selfmetrics.Registry) string {
	t.Helper()
	var text strings.Builder
	if err := registry.Render(&text); err != nil {
		t.Fatal(err)
	}
	return text.String()
}

func TestEveryContainerGetsItsTurnWhenStreamsAreScarce(t *testing.T) {
	source := newKubelet()
	var pods []inventory.Pod
	for index := range 4 {
		name := "pay-" + strconv.Itoa(index)
		pods = append(pods, testPod(name, 0, "c"+strconv.Itoa(index)))
		source.write("c"+strconv.Itoa(index), line(0, name))
	}
	transport := &recordingTransport{}
	settings := offLines()
	settings.MaxStreams = 1
	shipper := newTestShipper(t, settings, source, transport, pods...)
	registry := selfmetrics.New("test")
	shipper.SetSelfMetrics(registry)
	stop := runShipper(t, shipper)
	eventually(t, "every container", func() bool { return len(transport.sent()) == 4 })
	if source.openStreams() > 1 {
		t.Error("more streams than allowed")
	}
	stop()
	if !strings.Contains(render(t, registry), "log_streams_rotated_total") {
		t.Error("rotation not counted")
	}
}

func TestSecurityForbiddenStreamsAreRetriedAfterAWhile(t *testing.T) {
	source := newKubelet()
	forbidden := &kube.Error{Resource: "pods/log", Reason: "http_403"}
	source.failures["app"] = []error{forbidden, forbidden, &kube.Error{Resource: "pods/log", Reason: "http_404"},
		&kube.Error{Resource: "pods/log", Reason: "timeout"}}
	source.write("app", line(0, "after the RoleBinding was repaired"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport, testPod("pay", 0, "app"))
	registry := selfmetrics.New("test")
	shipper.SetSelfMetrics(registry)
	stop := runShipper(t, shipper)
	eventually(t, "the line", func() bool { return len(transport.sent()) == 1 })
	stop()
	text := render(t, registry)
	if !strings.Contains(text, `log_stream_failures_total{reason="forbidden"} 2`) ||
		!strings.Contains(text, `log_stream_failures_total{reason="not_found"} 1`) {
		t.Errorf("metrics:\n%s", text)
	}
}

func TestStreamsEndWithTheirContainerAndNoGoroutineIsLeft(t *testing.T) {
	before := runtime.NumGoroutine()
	source := newKubelet()
	source.write("app", line(0, "one"))
	pods := &inventory.Inventory{}
	pods.Set([]inventory.Pod{testPod("pay", 0, "app"), testPod("cart", 0, "app")})
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport)
	shipper.pods = pods
	stop := runShipper(t, shipper)
	eventually(t, "two streams", func() bool { return source.openStreams() == 2 })
	pods.Set([]inventory.Pod{testPod("cart", 0, "app")})
	eventually(t, "one stream", func() bool { return source.openStreams() == 1 })
	pods.Set(nil)
	eventually(t, "no stream", func() bool { return source.openStreams() == 0 })
	stop()
	noLeak(t, before)
}

// pacedSource sends its lines a millisecond apart on the first request, then stays silent.
type pacedSource struct {
	lines    []string
	mu       sync.Mutex
	requests int
}

func (source *pacedSource) Logs(requestContext context.Context, _ kube.LogRequest) (io.ReadCloser, error) {
	source.mu.Lock()
	defer source.mu.Unlock()
	source.requests++
	var lines []string
	if source.requests == 1 {
		lines = source.lines
	}
	reader, writer := io.Pipe()
	go func() {
		for _, item := range lines {
			time.Sleep(time.Millisecond)
			if _, err := writer.Write([]byte(item)); err != nil {
				return
			}
		}
		<-requestContext.Done()
		_ = writer.CloseWithError(context.Canceled)
	}()
	return reader, nil
}

func (source *pacedSource) count() int {
	source.mu.Lock()
	defer source.mu.Unlock()
	return source.requests
}

func TestAStreamIsReopenedAtItsMaximumAgeAndWhenSilent(t *testing.T) {
	source := &pacedSource{}
	for index := range rotationMinimumSamples + 10 {
		source.lines = append(source.lines, line(time.Duration(index)*time.Millisecond, "line"))
	}
	transport := &recordingTransport{}
	settings := offLines()
	settings.RotationDetection = "always"
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"))
	shipper.timing.rotationMinimumGap = time.Millisecond
	registry := selfmetrics.New("test")
	shipper.SetSelfMetrics(registry)
	stop := runShipper(t, shipper)
	eventually(t, "a stall", func() bool { return strings.Contains(render(t, registry), "log_stream_stalls_total") })
	eventually(t, "a new stream", func() bool { return source.count() >= 2 })
	stop()
	if got := len(transport.sent()); got != len(source.lines) {
		t.Errorf("sent %d of %d", got, len(source.lines))
	}
	// Without the check, the maximum age ends a silent stream.
	silent := newKubelet()
	shipper = newTestShipper(t, offLines(), silent, transport, testPod("pay", 0, "app"))
	shipper.timing.streamMaxAge = 10 * time.Millisecond
	stop = runShipper(t, shipper)
	eventually(t, "reopened streams", func() bool { return len(silent.requestList()) >= 3 })
	stop()
}

func mustCompile(t *testing.T, pattern string) *regexp.Regexp {
	t.Helper()
	compiled, err := regexp.Compile(pattern)
	if err != nil {
		t.Fatal(err)
	}
	return compiled
}

type versions struct {
	*kubelet
	major, minor int
	err          error
	asked        int
	mu           sync.Mutex
}

func (source *versions) ServerVersion(context.Context) (int, int, error) {
	source.mu.Lock()
	defer source.mu.Unlock()
	source.asked++
	return source.major, source.minor, source.err
}

func TestRotationCheckFollowsTheKubernetesVersion(t *testing.T) {
	for _, test := range []struct {
		mode         string
		major, minor int
		err          error
		want         bool
	}{
		{"auto", 1, 28, nil, true}, {"auto", 1, 29, nil, false}, {"auto", 2, 0, nil, false},
		{"auto", 0, 0, io.EOF, true}, {"always", 1, 31, nil, true}, {"disabled", 1, 20, nil, false},
	} {
		source := &versions{kubelet: newKubelet(), major: test.major, minor: test.minor, err: test.err}
		check := &rotationCheck{mode: test.mode, source: source}
		check.enabled(t.Context())
		check.lookup.Wait()
		if got := check.enabled(t.Context()); got != test.want {
			t.Errorf("%+v: got %v", test, got)
		}
		if test.mode == "auto" && source.asked != 1 {
			t.Errorf("%+v: asked %d times", test, source.asked)
		}
	}
	if (&rotationCheck{mode: "auto"}).enabled(t.Context()) {
		t.Error("a source without a version needs no check")
	}
}

func TestHighRateStreamLosesNothing(t *testing.T) {
	const total = 50_000
	lines := make([]string, 0, total)
	for index := range total {
		lines = append(lines, line(time.Duration(index)*time.Microsecond, "line-"+strconv.Itoa(index)))
	}
	source := newKubelet()
	source.write("app", lines...)
	transport := &recordingTransport{}
	settings := offLines()
	settings.BufferMaxBytes = 1 << 20
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"))
	stop := runShipper(t, shipper)
	eventually(t, "every line", func() bool { return len(transport.sent()) >= total })
	stop()
	got := transport.sent()
	if len(got) != total {
		t.Fatalf("sent %d", len(got))
	}
	for index, item := range got {
		if item.Body != "line-"+strconv.Itoa(index) {
			t.Fatalf("record %d is %q", index, item.Body)
		}
	}
	if transport.batches >= total/10 {
		t.Errorf("%d batches: records were not batched", transport.batches)
	}
}

func TestShutdownDrainsAndARestartResumesFromTheSavedPosition(t *testing.T) {
	directory := t.TempDir()
	source := newKubelet()
	source.write("app", line(0, "one"), line(time.Second, "two"))
	transport := &recordingTransport{}
	settings := config.Logs{LogSource: config.LogSource{PositionsDirectory: directory}}
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"))
	shipper.timing.multilineWait = time.Hour // "two" stays in the reader until the shutdown
	stop := runShipper(t, shipper)
	eventually(t, "one", func() bool { return len(transport.sent()) == 1 })
	stop()
	if got := transport.bodies(); !slices.Equal(got, []string{"one", "two"}) {
		t.Fatalf("drain: got %q", got)
	}
	source.write("app", line(2*time.Second, "three"))
	shipper = newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"))
	stop = runShipper(t, shipper)
	eventually(t, "three", func() bool { return len(transport.sent()) == 3 })
	time.Sleep(30 * time.Millisecond)
	stop()
	if got := transport.bodies(); !slices.Equal(got, []string{"one", "two", "three"}) {
		t.Errorf("restart: got %q", got)
	}
	last := source.requestList()[len(source.requestList())-1]
	if !last.Since.Equal(start.Add(time.Second)) {
		t.Errorf("resumed from %v", last.Since)
	}
}

func TestTailFromEndSkipsTheHistory(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "old"))
	transport := &recordingTransport{}
	settings := offLines()
	settings.TailFromEnd = true
	shipper := newTestShipper(t, settings, source, transport, testPod("pay", 0, "app"))
	stop := runShipper(t, shipper)
	eventually(t, "a request", func() bool { return len(source.requestList()) > 0 })
	source.write("app", time.Now().Add(time.Second).UTC().Format(time.RFC3339Nano)+" new\n")
	time.Sleep(20 * time.Millisecond)
	stop()
	if got := transport.bodies(); len(got) > 0 && slices.Contains(got, "old") {
		t.Errorf("got %q", got)
	}
	if request := source.requestList()[0]; request.Since.IsZero() {
		t.Error("no sinceTime")
	}
}

func TestInvalidSettingsDoNotStart(t *testing.T) {
	source := newKubelet()
	settings := config.Logs{LogSource: config.LogSource{MultilineMode: "firstline"}}
	shipper := newTestShipper(t, settings, source, &recordingTransport{}, testPod("pay", 0, "app"))
	done := make(chan struct{})
	go func() { shipper.Run(t.Context(), time.Second); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("started without a first-line pattern")
	}
	if _, err := New("c", config.Logs{LogSource: config.LogSource{PositionsDirectory: string([]byte{0})}}, nil, source, nil, nil); err == nil {
		t.Error("an unusable positions directory was accepted")
	}
}
