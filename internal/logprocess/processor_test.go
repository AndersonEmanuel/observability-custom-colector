package logprocess

import (
	"encoding/json"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// processorContract is the hook of internal/logship; logship declares the same interface.
type processorContract interface {
	Process(records []otlp.LogRecord, resource otlp.Resource) []otlp.LogRecord
}

var _ processorContract = (*Processor)(nil)

var shopResource = otlp.Resource{Attributes: []otlp.Attribute{
	otlp.String(namespaceAttribute, "shop"), otlp.String(podAttribute, "api-1"),
	otlp.String(otlp.WorkloadKey, "api"), otlp.String(containerAttribute, "main"),
}}

func defaults() config.LogsProcessing {
	return config.LogsProcessing{
		JSON:  config.JSONExtraction{MaxDepth: 8, MaxFields: 128},
		Level: config.LevelSettings{Fields: []string{"level", "severity", "lvl"}, NumericFormat: "off", KeepUnknown: true},
	}
}

func regexExtraction(expression, source string) config.RegexExtraction {
	return config.RegexExtraction{Expression: regexp.MustCompile(expression), Source: source}
}

func record(body string) otlp.LogRecord {
	return otlp.LogRecord{TimeUnixNano: otlp.Nanos(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).UnixNano()), Body: otlp.Value{StringValue: body}}
}

func bodies(records []otlp.LogRecord) []string {
	result := make([]string, len(records))
	for index, item := range records {
		result[index] = item.Body.StringValue
	}
	return result
}

func TestDefaultsCleanNormalizeAndMask(t *testing.T) {
	processor := New(defaults())
	input := []otlp.LogRecord{record("\x1b[31mred\x1b[0m password=hunter2"), record("   "), {Body: otlp.Value{StringValue: "x"}, SeverityText: "warning", SeverityNumber: 13}, {Body: otlp.Value{StringValue: "y"}, SeverityText: "chatty"}}
	output := processor.Process(input, shopResource)
	if len(output) != 3 || output[0].Body.StringValue != "red [REDACTED]" {
		t.Fatalf("%q", bodies(output))
	}
	if output[1].SeverityText != "WARN" || output[1].SeverityNumber != 13 {
		t.Fatalf("%+v", output[1])
	}
	if output[2].SeverityText != "" || output[2].SeverityNumber != 0 {
		t.Fatalf("unknown level kept its text: %+v", output[2])
	}
	counts := processor.Counts()
	if counts.Received != 4 || counts.Kept != 3 || counts.Dropped[reasonEmpty] != 1 || counts.SecretsRedacted["assignment"] != 1 {
		t.Fatalf("%+v", counts)
	}
	if processor.Process(nil, shopResource) != nil {
		t.Fatal("nil in, nil out")
	}
}

func TestJSONExtractionLevelTimestampAndOutput(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "msg"}, {Name: "level", Source: "level"}, {Name: "time", Source: "ts"}, {Name: "user", Source: "request.user.id"}, {Name: "ok", Source: "ok"}}
	settings.OutputSource = "message"
	settings.Timestamp = config.TimestampSettings{Source: "time", Formats: []string{"RFC3339Nano"}, ActionOnFailure: "fudge", ActionOnDuplicate: "fudge"}
	settings.DropRules = []config.DropRule{{Sources: []string{"user", "ok"}, Separator: ";", Expression: regexp.MustCompile(`^bot;true$`)}}
	processor := New(settings)
	input := []otlp.LogRecord{
		record(`{"msg":"paid \u001b[1mmail a@b.io","level":"warn","ts":"2026-12-02T08:00:00Z","request":{"user":{"id":7}},"ok":true,"list":[{"msg":"no"}]}`),
		record(`{"msg":"same time","level":"error","ts":"2026-12-02T08:00:00Z"}`),
		record(`{"msg":"bot","request":{"user":{"id":"bot"}},"ok":true}`),
		record(`{"msg":"null level","level":null}`),
	}
	output := processor.Process(input, shopResource)
	if strings.Join(bodies(output), "|") != "paid mail [EMAIL]|same time|null level" {
		t.Fatalf("%q", bodies(output))
	}
	first := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	if output[0].TimeUnixNano != otlp.Nanos(first.UnixNano()) || output[1].TimeUnixNano != otlp.Nanos(first.UnixNano()+1) {
		t.Fatalf("times %d %d", output[0].TimeUnixNano, output[1].TimeUnixNano)
	}
	if output[0].SeverityText != "WARN" || output[1].SeverityNumber != 17 {
		t.Fatalf("%+v", output)
	}
	if processor.Counts().Dropped[reasonDropRule] != 1 {
		t.Fatalf("%+v", processor.Counts())
	}
}

func TestJSONMalformedKeptOrDropped(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "msg"}}
	settings.OutputSource = "message"
	kept := New(settings).Process([]otlp.LogRecord{record("plain text"), record(`{"msg":"a"} trailing`), record(`{"msg":`)}, shopResource)
	if len(kept) != 3 || kept[0].Body.StringValue != "plain text" {
		t.Fatalf("%q", bodies(kept))
	}
	settings.JSON.DropMalformed = true
	processor := New(settings)
	if output := processor.Process([]otlp.LogRecord{record("plain"), record(`{"msg":"good"}`)}, shopResource); len(output) != 1 || output[0].Body.StringValue != "good" {
		t.Fatalf("%q", bodies(output))
	}
	if counts := processor.Counts(); counts.Dropped[reasonMalformed] != 1 || counts.ParseFailures[formatJSON] != 1 {
		t.Fatalf("%+v", counts)
	}
}

func TestSecurityNestedCredentialPathIsRedacted(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "credentials.value"}, {Name: "nested", Source: "auth.password.current"}}
	settings.OutputSource = "message"
	settings.Attributes = []config.FieldMapping{{Name: "inner", Source: "nested"}}
	output := New(settings).Process([]otlp.LogRecord{record(`{"credentials":{"value":"super-secret-value"},"auth":{"password":{"current":"other-secret-value"}}}`)}, shopResource)
	if len(output) != 1 || output[0].Body.StringValue != "[REDACTED]" {
		t.Fatalf("%q", bodies(output))
	}
	for _, attribute := range output[0].Attributes {
		if strings.Contains(attribute.Value.StringValue, "secret-value") {
			t.Fatalf("attribute %q kept a credential", attribute.Key)
		}
	}
}

func TestSecurityReplacementCannotGrowBeyondTheMaskingBound(t *testing.T) {
	settings := defaults()
	settings.Replace = &config.Replacement{Expression: regexp.MustCompile(`.`), Value: strings.Repeat("y", 128)}
	processor := New(settings)
	body := strings.Repeat("x", 8*1024)
	processor.Process([]otlp.LogRecord{record(body)}, shopResource) // warm up
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	output := processor.Process([]otlp.LogRecord{record(body)}, shopResource)
	runtime.ReadMemStats(&after)
	if len(output) != 1 {
		t.Fatalf("%d records", len(output))
	}
	if output[0].Body.StringValue != "[REDACTED]" {
		t.Fatalf("body of %d bytes", len(output[0].Body.StringValue))
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; !raceEnabled && allocated > 256*1024 {
		t.Fatalf("one 8 KiB record allocated %d bytes", allocated)
	}
	// A replacement that stays within the bound is applied.
	settings.Replace = &config.Replacement{Expression: regexp.MustCompile(`\s{2,}`), Value: " "}
	if output := New(settings).Process([]otlp.LogRecord{record("a    b")}, shopResource); output[0].Body.StringValue != "a b" {
		t.Fatalf("%q", output[0].Body.StringValue)
	}
}

func TestSensitiveFieldsAreRedactedWhenDecoded(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "auth.password"}, {Name: "note", Source: "note"}}
	settings.OutputSource = "message"
	output := New(settings).Process([]otlp.LogRecord{record(`{"auth":{"password":"pass"}}`)}, shopResource)
	if output[0].Body.StringValue != "[REDACTED]" {
		t.Fatalf("%q", output[0].Body.StringValue)
	}
	settings.OutputSource = "note"
	// Decoding escapes can reveal a credential that the raw text hid; the final masking sees it.
	output = New(settings).Process([]otlp.LogRecord{record(`{"note":"Authorization: Bearer abc"}`)}, shopResource)
	if strings.Contains(output[0].Body.StringValue, "abc") {
		t.Fatalf("%q", output[0].Body.StringValue)
	}
}

func TestLogfmtAndRegexChained(t *testing.T) {
	settings := defaults()
	settings.Logfmt.Fields = []config.FieldMapping{{Name: "level", Source: "lvl"}, {Name: "message", Source: "msg"}, {Name: "empty", Source: "flag"}}
	settings.Regex = regexExtraction(`status=(?P<status>\d{3})`, "message")
	settings.OutputSource = "message"
	settings.DropRules = []config.DropRule{{Sources: []string{"status"}, Expression: regexp.MustCompile(`^200$`), Separator: ";"}, {Sources: []string{"empty"}, Separator: ";"}}
	processor := New(settings)
	input := []otlp.LogRecord{
		record(`lvl=info msg="GET / status=200"`),
		record(`lvl=ERROR msg="GET /x status=500 \"quoted\""`),
		record(`lvl=debug flag msg=x`),
		record(`lvl=warn msg="unterminated`),
		record(`=novalue`),
	}
	output := processor.Process(input, shopResource)
	if strings.Join(bodies(output), "|") != `GET /x status=500 "quoted"|lvl=warn msg="unterminated|=novalue` {
		t.Fatalf("%q", bodies(output))
	}
	if output[0].SeverityText != "ERROR" || output[1].SeverityText != "WARN" {
		t.Fatalf("%+v", output)
	}
	counts := processor.Counts()
	if counts.ParseFailures[formatLogfmt] != 2 || counts.Dropped[reasonDropRule] != 2 {
		t.Fatalf("%+v", counts)
	}
}

func TestParserOrderFollowsSources(t *testing.T) {
	settings := defaults()
	settings.Regex = regexExtraction(`^(?P<payload>\{.*\})$`, "")
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "msg"}}
	settings.JSON.Source = "payload"
	settings.OutputSource = "message"
	processor := New(settings)
	if len(processor.parsers) != 2 || processor.parsers[0].format() != formatRegex {
		t.Fatalf("order %v", processor.parsers)
	}
	if output := processor.Process([]otlp.LogRecord{record(`{"msg":"inner"}`)}, shopResource); output[0].Body.StringValue != "inner" {
		t.Fatalf("%q", bodies(output))
	}
}

func TestNumericLevels(t *testing.T) {
	cases := []struct {
		format, value string
		want          int32
	}{
		{"pino", "30", 9}, {"pino", "60", 21}, {"pino", "35", 0}, {"syslog", "3", 17}, {"syslog", "7", 5},
		{"otlp", "14", 14}, {"otlp", "25", 0}, {"off", "30", 0}, {"pino", "x", 0}, {"pino", "12345", 0},
	}
	for _, item := range cases {
		if got := numericSeverity(item.format, item.value); got != item.want {
			t.Errorf("%s %s: %d", item.format, item.value, got)
		}
	}
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "level", Source: "level"}}
	settings.Level.NumericFormat = "pino"
	settings.Level.KeepUnknown = false
	output := New(settings).Process([]otlp.LogRecord{record(`{"level":50}`), record(`{"level":"verbose"}`), record("no level")}, shopResource)
	if len(output) != 2 || output[0].SeverityText != "ERROR" || output[1].SeverityNumber != 0 {
		t.Fatalf("%+v", output)
	}
}

func TestTimestampFormatsAndActions(t *testing.T) {
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	location, _ := time.LoadLocation("America/Sao_Paulo")
	cases := []struct {
		format, value string
		want          time.Time
	}{
		{"Unix", "1700000000", time.Unix(1700000000, 0)},
		{"Unix", "1700000000.5", time.Unix(1700000000, 500000000)},
		{"UnixMs", "1700000000123", time.UnixMilli(1700000000123)},
		{"UnixUs", "1700000000123456", time.UnixMicro(1700000000123456)},
		{"UnixNs", "1700000000123456789", time.Unix(0, 1700000000123456789)},
		{"RFC3339", "2026-01-01T10:00:00Z", time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)},
		{"2006-01-02 15:04:05", "2026-01-01 10:00:00", time.Date(2026, 1, 1, 13, 0, 0, 0, time.UTC)},
		{"Jan _2 15:04:05", "Dec 31 23:00:00", time.Date(2025, 12, 31, 23, 0, 0, 0, location)},
	}
	for _, item := range cases {
		got, err := parseTime(item.format, item.value, location, now)
		if err != nil || !got.Equal(item.want) {
			t.Errorf("%s %s: %v %v", item.format, item.value, got, err)
		}
	}
	for _, item := range [][2]string{{"Unix", "1.1234567890"}, {"Unix", "x"}, {"Unix", "1."}, {"Unix", "1.x"}, {"UnixMs", "99999999999999999"}, {"UnixMs", "-1"}, {"UnixNs", "x"}, {"RFC3339", "x"}, {"Jan _2 2006", "Jan  2 2026"}} {
		if _, err := parseTime(item[0], item[1], nil, now); err == nil && item[0] != "Jan _2 2006" {
			t.Errorf("%v accepted", item)
		}
	}
	if _, err := parseTime("Jan _2 15:04", "Jun  2 10:00", nil, time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Error(err)
	}
	if moment, _ := parseTime("Jan _2 15:04", "Dec 30 10:00", nil, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)); moment.Year() != 2025 {
		t.Errorf("year %d", moment.Year())
	}
	if moment, _ := parseTime("Jan _2 15:04", "Jan  1 10:00", nil, time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)); moment.Year() != 2027 {
		t.Errorf("year %d", moment.Year())
	}

	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "time", Source: "t"}}
	settings.Timestamp = config.TimestampSettings{Source: "time", Formats: []string{"UnixMs", "RFC3339"}, ActionOnFailure: "fudge", ActionOnDuplicate: "keep"}
	processor := New(settings)
	input := []otlp.LogRecord{record(`{"t":"bad"}`), record(`{"t":"1000"}`), record(`{"t":"1000"}`), record(`{"t":"bad"}`), record(`{}`), record(`{"t":"1970-01-01T00:00:00Z"}`), record(`{"t":"` + strings.Repeat("9", 70) + `"}`)}
	output := processor.Process(input, shopResource)
	original := input[0].TimeUnixNano
	want := []otlp.Nanos{original, 1000000000, 1000000000, 1000000001, original, 1000000002, 1000000003}
	for index, item := range output {
		if item.TimeUnixNano != want[index] {
			t.Errorf("record %d: %d, want %d", index, item.TimeUnixNano, want[index])
		}
	}
	if processor.Counts().ParseFailures[formatTimestamp] != 4 {
		t.Errorf("%+v", processor.Counts())
	}
	settings.Timestamp.ActionOnFailure = "skip"
	processor = New(settings)
	output = processor.Process([]otlp.LogRecord{record(`{"t":"5"}`), record(`{"t":"bad"}`)}, shopResource)
	if output[1].TimeUnixNano != original {
		t.Errorf("skip changed the time: %d", output[1].TimeUnixNano)
	}
}

func TestTimestampStateIsBounded(t *testing.T) {
	settings := defaults()
	settings.Regex = regexExtraction(`(?P<time>\d+)`, "")
	settings.Timestamp = config.TimestampSettings{Source: "time", Formats: []string{"Unix"}, ActionOnFailure: "fudge", ActionOnDuplicate: "fudge"}
	processor := New(settings)
	for index := 0; index < maxTimestampStreams+5; index++ {
		resource := otlp.Resource{Attributes: []otlp.Attribute{otlp.String(podAttribute, strings.Repeat("p", index%7)+string(rune('a'+index%26))+strings.Repeat("x", index/26))}}
		processor.Process([]otlp.LogRecord{record("1")}, resource)
	}
	if len(processor.timestamp.streams) > maxTimestampStreams {
		t.Fatalf("%d streams", len(processor.timestamp.streams))
	}
}

func TestDropRules(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	settings := defaults()
	settings.DropRules = []config.DropRule{
		{Expression: regexp.MustCompile(`healthz`), Separator: ";"},
		{OlderThan: time.Hour, LongerThan: 3, Separator: ";"},
	}
	processor := New(settings)
	processor.now = func() time.Time { return now }
	recent := record("recent long line")
	recent.TimeUnixNano = otlp.Nanos(now.UnixNano())
	output := processor.Process([]otlp.LogRecord{record("GET /healthz"), record("old long line"), record("old"), recent}, shopResource)
	if strings.Join(bodies(output), "|") != "old|recent long line" {
		t.Fatalf("%q", bodies(output))
	}
}

func TestSamplingIsDeterministic(t *testing.T) {
	settings := defaults()
	settings.Sampling = &config.Sampling{Rate: 0.5, KeepMinimumLevel: "warn"}
	input := func() []otlp.LogRecord {
		var records []otlp.LogRecord
		for index := 0; index < 1000; index++ {
			item := record("line")
			item.TimeUnixNano += otlp.Nanos(index / 3)
			records = append(records, item)
		}
		records = append(records, otlp.LogRecord{Body: otlp.Value{StringValue: "kept"}, SeverityText: "ERROR"})
		return records
	}
	first := New(settings).Process(input(), shopResource)
	second := New(settings).Process(input(), shopResource)
	if len(first) != len(second) || len(first) < 400 || len(first) > 600 || first[len(first)-1].Body.StringValue != "kept" {
		t.Fatalf("%d %d", len(first), len(second))
	}
	for index := range first {
		if first[index].TimeUnixNano != second[index].TimeUnixNano {
			t.Fatal("different decisions")
		}
	}
	settings.Sampling = &config.Sampling{Rate: 0}
	if output := New(settings).Process(input(), shopResource); len(output) != 0 {
		t.Fatalf("rate 0 kept %d", len(output))
	}
	settings.Sampling = &config.Sampling{Rate: 1}
	if output := New(settings).Process(input(), shopResource); len(output) != 1001 {
		t.Fatalf("rate 1 kept %d", len(output))
	}
}

func TestRateLimitDropAndWait(t *testing.T) {
	settings := defaults()
	settings.Limit = &config.RateLimit{Rate: 1, Burst: 2, Drop: true, MaxDistinctLabels: 10000}
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	processor := New(settings)
	processor.now = func() time.Time { return clock }
	if output := processor.Process([]otlp.LogRecord{record("a"), record("b"), record("c")}, shopResource); len(output) != 2 {
		t.Fatalf("%q", bodies(output))
	}
	clock = clock.Add(time.Second)
	if output := processor.Process([]otlp.LogRecord{record("d"), record("e")}, shopResource); len(output) != 1 {
		t.Fatalf("%q", bodies(output))
	}

	settings.Limit = &config.RateLimit{Rate: 2, Burst: 1, MaxDistinctLabels: 10000}
	processor = New(settings)
	var waited time.Duration
	processor.now = func() time.Time { return clock }
	processor.sleep = func(duration time.Duration, _ <-chan struct{}) bool { waited += duration; return true }
	if output := processor.Process([]otlp.LogRecord{record("a"), record("b"), record("c")}, shopResource); len(output) != 3 {
		t.Fatalf("backpressure dropped: %q", bodies(output))
	}
	if waited != 1500*time.Millisecond || processor.Counts().RateLimitWait != waited {
		t.Fatalf("waited %v, counted %v", waited, processor.Counts().RateLimitWait)
	}

	settings.Limit = &config.RateLimit{Rate: 0.01, Burst: 1, MaxDistinctLabels: 10000}
	processor = New(settings)
	processor.now = func() time.Time { return clock }
	if output := processor.Process([]otlp.LogRecord{record("a"), record("b")}, shopResource); len(output) != 1 || processor.Counts().Dropped[reasonLimit] != 1 {
		t.Fatalf("a wait beyond the bound must drop: %q", bodies(output))
	}
}

func TestRateLimitByLabel(t *testing.T) {
	settings := defaults()
	settings.Limit = &config.RateLimit{Rate: 1, Burst: 1, Drop: true, ByLabelName: "pod", MaxDistinctLabels: 4}
	processor := New(settings)
	other := otlp.Resource{Attributes: []otlp.Attribute{otlp.String(namespaceAttribute, "shop"), otlp.String(podAttribute, "api-2")}}
	if len(processor.Process([]otlp.LogRecord{record("a"), record("b")}, shopResource)) != 1 || len(processor.Process([]otlp.LogRecord{record("a")}, other)) != 1 {
		t.Fatal("buckets are per pod")
	}
	if len(processor.Process([]otlp.LogRecord{record("a"), record("b")}, otlp.Resource{})) != 2 {
		t.Fatal("records without the label are not limited")
	}
	for _, name := range []string{"namespace", "workload", "container"} {
		if (identity{attributes: map[string]string{}}).label(name) != "" || newIdentity(shopResource, true, false).label(name) == "" {
			t.Errorf("label %s", name)
		}
	}
}

func TestSecurityRateLimiterCardinalityBound(t *testing.T) {
	limiter := newLimiter(config.RateLimit{Rate: 1, Burst: 1, Drop: true, ByLabelName: "pod", MaxDistinctLabels: 10})
	now := time.Now()
	for index := 0; index < 10000; index++ {
		limiter.reserve(strings.Repeat("x", index%50)+string(rune(index)), now)
		if size := len(limiter.current) + len(limiter.previous); size > 10 {
			t.Fatalf("%d buckets", size)
		}
	}
	single := newLimiter(config.RateLimit{Rate: 1, Burst: 1, Drop: true, ByLabelName: "pod", MaxDistinctLabels: 1})
	for index := 0; index < 100; index++ {
		single.reserve(string(rune('a'+index%26)), now)
		if size := len(single.current) + len(single.previous); size > 1 {
			t.Fatalf("%d buckets", size)
		}
	}
	// A label of the previous generation keeps its bucket when it comes back.
	kept := newLimiter(config.RateLimit{Rate: 1, Burst: 1, Drop: true, ByLabelName: "pod", MaxDistinctLabels: 4})
	kept.reserve("a", now)
	kept.reserve("b", now)
	kept.reserve("c", now)
	if _, ok := kept.reserve("a", now); ok {
		t.Fatal("bucket of a was forgotten")
	}
}

func TestCloseReleasesWaits(t *testing.T) {
	processor := New(defaults())
	processor.Close()
	processor.Close()
	if sleepUnlessClosed(time.Hour, processor.closed) {
		t.Fatal("waited after close")
	}
	if !sleepUnlessClosed(time.Millisecond, make(chan struct{})) {
		t.Fatal("short wait")
	}
}

func TestProfiles(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "msg"}}
	settings.Logfmt.Fields = []config.FieldMapping{{Name: "text", Source: "msg"}}
	settings.Profiles = []config.LogsProfile{
		{Namespace: "shop", Workload: "batch", Action: "drop"},
		{Namespace: "shop", Container: "main", Format: "logfmt", OutputSource: "text", Action: "keep"},
	}
	processor := New(settings)
	batch := otlp.Resource{Attributes: []otlp.Attribute{otlp.String(namespaceAttribute, "shop"), otlp.String(otlp.WorkloadKey, "batch")}}
	if output := processor.Process([]otlp.LogRecord{record("x")}, batch); len(output) != 0 {
		t.Fatal("drop profile")
	}
	output := processor.Process([]otlp.LogRecord{record(`msg=hello`), record(`{"msg":"json"}`)}, shopResource)
	if strings.Join(bodies(output), "|") != `hello|{"msg":"json"}` {
		t.Fatalf("%q", bodies(output))
	}
	if processor.Counts().Dropped[reasonProfile] != 1 {
		t.Fatalf("%+v", processor.Counts())
	}
}

func TestOptionalMasking(t *testing.T) {
	settings := defaults()
	settings.Redactions = []*regexp.Regexp{regexp.MustCompile(`cust-\d+`)}
	settings.Replace = &config.Replacement{Expression: regexp.MustCompile(`\s+`), Value: " "}
	settings.Luhn = &config.LuhnMasking{MinimumLength: 13, Delimiters: " -", Replacement: "**REDACTED**"}
	processor := New(settings)
	output := processor.Process([]otlp.LogRecord{record("card 4111 1111 1111 1111   for cust-42, order 4111111111111112")}, shopResource)
	if output[0].Body.StringValue != "card **REDACTED** for [REDACTED], order 4111111111111112" {
		t.Fatalf("%q", output[0].Body.StringValue)
	}
	counts := processor.Counts()
	if counts.SecretsRedacted[categoryLuhn] != 1 || counts.SecretsRedacted[categoryCustom] != 1 {
		t.Fatalf("%+v", counts)
	}
}

func TestSecurityMalformedNestedJSON(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "a.b"}}
	settings.JSON.DropMalformed = true
	processor := New(settings)
	deep := strings.Repeat(`{"a":`, 10000) + "1" + strings.Repeat("}", 10000)
	deepArray := `{"a":` + strings.Repeat("[", 5000) + strings.Repeat("]", 5000) + "}"
	var many strings.Builder
	many.WriteString("{")
	for index := 0; index < 2000; index++ {
		many.WriteString(`"k` + strings.Repeat("x", index%10) + `":1,`)
	}
	many.WriteString(`"a":{"b":"found"}}`)
	huge := `{"a":{"b":"` + strings.Repeat("y", 1<<20) + `"}}`
	output := processor.Process([]otlp.LogRecord{record(deep), record(deepArray), record(many.String()), record(huge), record(`{"a":{"b":{"c":1}}}`), record(`{"a":"\ud800"}`)}, shopResource)
	// Only the documents within the bounds remain: the complex value is not extracted, the huge
	// one is cut by the cleaning to the masking bound and so becomes malformed.
	if len(output) != 2 {
		t.Fatalf("%d records kept", len(output))
	}
	for _, item := range output {
		if len(item.Body.StringValue) > 16*1024 {
			t.Fatal("body over the bound")
		}
	}
	if processor.Counts().Dropped[reasonMalformed] != 4 {
		t.Fatalf("%+v", processor.Counts())
	}
}

func TestSecuritySeverityCannotExposeCredentials(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "level", Source: "level"}}
	output := New(settings).Process([]otlp.LogRecord{
		record(`{"level":"AKIAABCDEFGHIJKLMNOP"}`),
		{Body: otlp.Value{StringValue: "x"}, SeverityText: "password=hunter2"},
	}, shopResource)
	for _, item := range output {
		if item.SeverityText != "" {
			t.Fatalf("severity text %q", item.SeverityText)
		}
	}
}

func TestSecurityLogfmtAndRegexInputs(t *testing.T) {
	settings := defaults()
	settings.Logfmt.Fields = []config.FieldMapping{{Name: "message", Source: "msg"}}
	settings.Regex = regexExtraction(`(a+)+(?P<tail>b)`, "")
	settings.OutputSource = "message"
	processor := New(settings)
	start := time.Now()
	pairs := strings.Repeat("k=v ", 100000) + "msg=late"
	escapes := `msg="` + strings.Repeat(`\"`, 50000)
	redos := strings.Repeat("a", 100000) + "c"
	osc := "\x1b]" + strings.Repeat("x", 100000) + " visible"
	output := processor.Process([]otlp.LogRecord{record(pairs), record(escapes), record(redos), record(osc)}, shopResource)
	if time.Since(start) > 5*time.Second {
		t.Fatal("processing is not linear")
	}
	if len(output) != 4 || output[0].Body.StringValue == "late" {
		t.Fatalf("pairs past the bound must not be read: %d", len(output))
	}
	for _, item := range output {
		if len(item.Body.StringValue) > 16*1024 || strings.ContainsRune(item.Body.StringValue, 0x1b) {
			t.Fatal("unbounded or uncleaned body")
		}
	}
}

func TestLogAttributeProjectionAndCorrelation(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "user", Source: "user"}, {Name: "trace_id", Source: "trace"}, {Name: "spanId", Source: "span"}, {Name: "message", Source: "msg"}}
	settings.OutputSource = "message"
	settings.StaticAttributes = []config.FieldMapping{{Name: "team", Source: "shop"}}
	settings.Attributes = []config.FieldMapping{{Name: "user.id", Source: "user"}}
	output := New(settings).Process([]otlp.LogRecord{record(`{"user":42,"trace":"00112233445566778899AABBCCDDEEFF","span":"ffeeddccbbaa9988","msg":"paid"}`), record("plain")}, shopResource)
	first := output[0]
	if len(first.Attributes) != 2 || first.Attributes[0] != otlp.String("team", "shop") || first.Attributes[1] != otlp.String("user.id", "42") || first.Body.StringValue != "paid" {
		t.Fatal("wrong attribute projection")
	}
	encoded, err := json.Marshal(first)
	if err != nil || !strings.Contains(string(encoded), `"traceId":"00112233445566778899aabbccddeeff"`) || !strings.Contains(string(encoded), `"spanId":"ffeeddccbbaa9988"`) {
		t.Fatal("wrong JSON correlation")
	}
	if len(output[1].Attributes) != 1 || output[1].TraceID != "" || output[1].SpanID != "" {
		t.Fatal("attributes carried over")
	}
}

func TestSecurityLogAttributesAndInvalidCorrelation(t *testing.T) {
	settings := defaults()
	for _, name := range []string{"service.name", "service_name", "k8s.pod.name", "log_sentinel.workload", "tenant", "bad\nkey", strings.Repeat("a", 100000), "region"} {
		settings.JSON.Fields = append(settings.JSON.Fields, config.FieldMapping{Name: name, Source: "fake"})
	}
	settings.JSON.Fields = append(settings.JSON.Fields, config.FieldMapping{Name: "message", Source: "msg"}, config.FieldMapping{Name: "note", Source: "note"}, config.FieldMapping{Name: "alias", Source: "password"}, config.FieldMapping{Name: "trace_id", Source: "trace"}, config.FieldMapping{Name: "span_id", Source: "span"})
	settings.OutputSource = "message"
	settings.Redactions = []*regexp.Regexp{regexp.MustCompile("secretword")}
	resource := otlp.Resource{Attributes: []otlp.Attribute{otlp.String("region", "trusted")}}
	processor := New(settings)
	for _, trace := range []string{"short", "00000000000000000000000000000000", "g0112233445566778899aabbccddeeff"} {
		input := record(`{"fake":"spoof","trace":"` + trace + `","span":"0000000000000000","msg":"ok","note":"x\u0001\n\u202e secretword a\u0040b.io","password":"hunter2"}`)
		output := processor.Process([]otlp.LogRecord{input}, resource)[0]
		encoded, _ := json.Marshal(output)
		if len(output.Attributes) != 3 || output.TraceID != "" || output.SpanID != "" || !strings.Contains(string(encoded), "[EMAIL]") {
			t.Fatal("invalid correlation or missing masking")
		}
		for _, word := range []string{"spoof", "secretword", "hunter2", "trace_id", "span_id", "traceId", "spanId", `\n`, `\u0001`, "\u202e"} {
			if strings.Contains(string(encoded), word) {
				t.Fatal("untrusted data in metadata")
			}
		}
	}
}

func TestSecurityLogAttributeBounds(t *testing.T) {
	settings := defaults()
	for index := range 20 {
		name := "field" + strconv.Itoa(index)
		settings.JSON.Fields = append(settings.JSON.Fields, config.FieldMapping{Name: name, Source: name})
	}
	processor := New(settings)
	for _, value := range []string{"a", strings.Repeat("界", 200)} {
		fields := map[string]string{}
		for _, mapping := range settings.JSON.Fields {
			fields[mapping.Name] = value
		}
		body, _ := json.Marshal(fields)
		output := processor.Process([]otlp.LogRecord{record(string(body))}, shopResource)[0]
		total := 0
		for _, attribute := range output.Attributes {
			text := attribute.Value.StringValue
			if !utf8.ValidString(text) || len(text) > 512 {
				t.Fatal("invalid attribute truncation")
			}
			total += len(text) + len(attribute.Key)
		}
		if total > 2048 || len(output.Attributes) > 16 || len(output.Attributes) == 0 || value == "a" && len(output.Attributes) != 16 {
			t.Fatal("attribute bounds")
		}
	}
}

func TestSecurityJSONDottedKeysCannotSubstituteNestedFields(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "message", Source: "request.id"}}
	settings.OutputSource = "message"
	input := record(`{"request":{"id":"expected"},"request.id":"forged","":{"request":{"id":"forged"}}}`)
	output := New(settings).Process([]otlp.LogRecord{input}, shopResource)
	if len(output) != 1 || output[0].Body.StringValue != "expected" {
		t.Fatal("nested field replaced")
	}
}

func TestTinyRateDropsInsteadOfOverflowingWait(t *testing.T) {
	limiter := newLimiter(config.RateLimit{Rate: 1e-12, Burst: 1})
	now := time.Now()
	limiter.reserve("", now)
	if wait, ok := limiter.reserve("", now); ok || wait != 0 {
		t.Fatalf("wait %v accepted %t", wait, ok)
	}
}

func TestGlobalLimitNeedsNoIdentity(t *testing.T) {
	settings := defaults()
	settings.Limit = &config.RateLimit{Rate: 1, Burst: 1}
	if New(settings).needsIdentity {
		t.Fatal("global limit reads resource")
	}
}

func TestPreparedSamplingWithRepeatedApplicationTime(t *testing.T) {
	settings := defaults()
	settings.JSON.Fields = []config.FieldMapping{{Name: "time", Source: "time"}}
	settings.Timestamp = config.TimestampSettings{Source: "time", Formats: []string{"RFC3339Nano"}, ActionOnDuplicate: "keep"}
	settings.Sampling = &config.Sampling{Rate: 0.5}
	process := New(settings).Prepare(shopResource, 0)
	kept := 0
	for i := range 256 {
		item := record(`{"time":"2026-12-02T08:00:00Z"}`)
		item.TimeUnixNano += otlp.Nanos(i)
		kept += len(process([]otlp.LogRecord{item}, 1))
	}
	if kept < 80 || kept > 176 {
		t.Fatalf("kept %d of 256", kept)
	}
}
