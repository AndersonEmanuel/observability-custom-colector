package config

import (
	"maps"
	"strings"
	"testing"
	"time"
)

func logsEnvironment(values map[string]string) map[string]string {
	environment := restEnvironment()
	maps.Copy(environment, map[string]string{
		"COLLECTOR_CENTRAL_OTLP_URL": "https://logs.example:4318/", "COLLECTOR_LOGS_ENABLED": "true",
		"COLLECTOR_LOGS_NAMESPACES": "shop",
	})
	maps.Copy(environment, values)
	return environment
}

func TestLogsProcessingDefaults(t *testing.T) {
	settings, err := loadMap(logsEnvironment(nil))
	if err != nil {
		t.Fatal(err)
	}
	processing := settings.Logs.Processing
	if processing.JSON.MaxDepth != 8 || processing.JSON.MaxFields != 128 || processing.Level.NumericFormat != "off" ||
		!processing.Level.KeepUnknown || strings.Join(processing.Level.Fields, ",") != "level,severity,lvl" ||
		processing.Limit != nil || processing.Sampling != nil || processing.Luhn != nil || len(processing.DropRules) != 0 {
		t.Fatalf("%+v", processing)
	}
}

func TestLogsProcessingFullSettings(t *testing.T) {
	settings, err := loadMap(logsEnvironment(map[string]string{
		"COLLECTOR_LOGS_JSON_FIELDS":                             "message=msg, level, user=request.user.id",
		"COLLECTOR_LOGS_JSON_SOURCE":                             "payload",
		"COLLECTOR_LOGS_JSON_DROP_MALFORMED":                     "true",
		"COLLECTOR_LOGS_LOGFMT_FIELDS":                           "status=code",
		"COLLECTOR_LOGS_REGEX_EXPRESSION":                        `^(?P<payload>\{.*\})$`,
		"COLLECTOR_LOGS_LEVEL_FIELDS":                            "level",
		"COLLECTOR_LOGS_LEVEL_NUMERIC_FORMAT":                    "pino",
		"COLLECTOR_LOGS_KEEP_UNKNOWN_LEVEL":                      "false",
		"COLLECTOR_LOGS_TIMESTAMP_SOURCE":                        "user",
		"COLLECTOR_LOGS_TIMESTAMP_FORMAT":                        "RFC3339",
		"COLLECTOR_LOGS_TIMESTAMP_FALLBACK_FORMATS":              "UnixMs,2006-01-02 15:04:05",
		"COLLECTOR_LOGS_TIMESTAMP_LOCATION":                      "America/Sao_Paulo",
		"COLLECTOR_LOGS_TIMESTAMP_ACTION_ON_FAILURE":             "skip",
		"COLLECTOR_LOGS_TIMESTAMP_ACTION_ON_DUPLICATE_TIMESTAMP": "keep",
		"COLLECTOR_LOGS_OUTPUT_SOURCE":                           "message",
		"COLLECTOR_LOGS_DROP_EXPRESSION":                         "healthz",
		"COLLECTOR_LOGS_DROP_0_SOURCE":                           "level,status",
		"COLLECTOR_LOGS_DROP_0_VALUE":                            "debug 200",
		"COLLECTOR_LOGS_DROP_0_SEPARATOR":                        " ",
		"COLLECTOR_LOGS_DROP_3_OLDER_THAN":                       "24h",
		"COLLECTOR_LOGS_DROP_3_LONGER_THAN":                      "4KB",
		"COLLECTOR_LOGS_LIMIT_RATE":                              "100.5",
		"COLLECTOR_LOGS_LIMIT_BURST":                             "200",
		"COLLECTOR_LOGS_LIMIT_DROP":                              "true",
		"COLLECTOR_LOGS_LIMIT_BY_LABEL_NAME":                     "pod",
		"COLLECTOR_LOGS_LIMIT_MAX_DISTINCT_LABELS":               "500",
		"COLLECTOR_LOGS_SAMPLING_RATE":                           "0",
		"COLLECTOR_LOGS_SAMPLING_KEEP_MIN_LEVEL":                 "warn",
		"COLLECTOR_LOGS_REDACT_0_EXPRESSION":                     `cust-\d+`,
		"COLLECTOR_LOGS_REDACT_3_EXPRESSION":                     `ssn \d{9}`,
		"COLLECTOR_LOGS_REPLACE_EXPRESSION":                      `\s{2,}`,
		"COLLECTOR_LOGS_REPLACE_VALUE":                           " ",
		"COLLECTOR_LOGS_LUHN_ENABLED":                            "true",
		"COLLECTOR_LOGS_LUHN_MIN_LENGTH":                         "15",
		"COLLECTOR_LOGS_LUHN_DELIMITERS":                         " -",
		"COLLECTOR_LOGS_LUHN_REPLACEMENT":                        "[CARD]",
		"COLLECTOR_LOGS_PROFILE_0_NAMESPACE":                     "shop",
		"COLLECTOR_LOGS_PROFILE_0_WORKLOAD":                      "batch",
		"COLLECTOR_LOGS_PROFILE_0_ACTION":                        "drop",
		"COLLECTOR_LOGS_PROFILE_2_CONTAINER":                     "api",
		"COLLECTOR_LOGS_PROFILE_2_FORMAT":                        "logfmt",
		"COLLECTOR_LOGS_PROFILE_2_OUTPUT_SOURCE":                 "status",
	}))
	if err != nil {
		t.Fatal(err)
	}
	processing := settings.Logs.Processing
	if len(processing.JSON.Fields) != 3 || processing.JSON.Fields[1] != (FieldMapping{"level", "level"}) || processing.JSON.Source != "payload" || !processing.JSON.DropMalformed {
		t.Errorf("json %+v", processing.JSON)
	}
	if processing.Timestamp.Location == nil || len(processing.Timestamp.Formats) != 3 || processing.Timestamp.ActionOnFailure != "skip" || processing.Timestamp.ActionOnDuplicate != "keep" {
		t.Errorf("timestamp %+v", processing.Timestamp)
	}
	if len(processing.DropRules) != 3 || processing.DropRules[1].Separator != " " || !processing.DropRules[1].Expression.MatchString("debug 200") || processing.DropRules[2].OlderThan != 24*time.Hour || processing.DropRules[2].LongerThan != 4096 {
		t.Errorf("drop %+v", processing.DropRules)
	}
	if *processing.Limit != (RateLimit{Rate: 100.5, Burst: 200, Drop: true, ByLabelName: "pod", MaxDistinctLabels: 500}) {
		t.Errorf("limit %+v", processing.Limit)
	}
	if processing.Sampling.Rate != 0 || processing.Sampling.KeepMinimumLevel != "warn" {
		t.Errorf("sampling %+v", processing.Sampling)
	}
	if len(processing.Redactions) != 2 || processing.Replace.Value != " " || *processing.Luhn != (LuhnMasking{15, " -", "[CARD]"}) {
		t.Errorf("masking %+v %+v", processing.Replace, processing.Luhn)
	}
	if len(processing.Profiles) != 2 || processing.Profiles[1].Format != "logfmt" || processing.Profiles[1].Action != "keep" {
		t.Errorf("profiles %+v", processing.Profiles)
	}
}

func TestLogsProcessingRefusesInvalidSettings(t *testing.T) {
	json := map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "message=msg"}
	cases := []struct {
		name   string
		values map[string]string
	}{
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "bad name=msg"}},
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a=b..c"}},
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a,,b"}},
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": strings.Repeat("a,", 40) + "a"}},
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a=x.y.z", "COLLECTOR_LOGS_JSON_MAX_DEPTH": "2"}},
		{"COLLECTOR_LOGS_JSON_MAX_DEPTH", map[string]string{"COLLECTOR_LOGS_JSON_MAX_DEPTH": "100"}},
		{"COLLECTOR_LOGS_JSON_MAX_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_MAX_FIELDS": "x"}},
		{"COLLECTOR_LOGS_JSON_DROP_MALFORMED", map[string]string{"COLLECTOR_LOGS_JSON_DROP_MALFORMED": "true"}},
		{"COLLECTOR_LOGS_JSON_DROP_MALFORMED", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a", "COLLECTOR_LOGS_JSON_DROP_MALFORMED": "yes"}},
		{"COLLECTOR_LOGS_JSON_SOURCE", map[string]string{"COLLECTOR_LOGS_JSON_SOURCE": "x"}},
		{"COLLECTOR_LOGS_JSON_SOURCE", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a", "COLLECTOR_LOGS_JSON_SOURCE": "a"}},
		{"COLLECTOR_LOGS_JSON_SOURCE", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a", "COLLECTOR_LOGS_JSON_SOURCE": "missing"}},
		{"COLLECTOR_LOGS_SOURCE", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a", "COLLECTOR_LOGS_JSON_SOURCE": "b", "COLLECTOR_LOGS_LOGFMT_FIELDS": "b", "COLLECTOR_LOGS_LOGFMT_SOURCE": "a"}},
		{"COLLECTOR_LOGS_LOGFMT_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a", "COLLECTOR_LOGS_LOGFMT_FIELDS": "a"}},
		{"COLLECTOR_LOGS_LOGFMT_FIELDS", map[string]string{"COLLECTOR_LOGS_LOGFMT_FIELDS": `a=b"c`}},
		{"COLLECTOR_LOGS_REGEX_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REGEX_EXPRESSION": `(a`}},
		{"COLLECTOR_LOGS_REGEX_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REGEX_EXPRESSION": `(a)`}},
		{"COLLECTOR_LOGS_REGEX_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REGEX_EXPRESSION": strings.Repeat("a", 600)}},
		{"COLLECTOR_LOGS_REGEX_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REGEX_EXPRESSION": strings.Repeat("(a)", 33)}},
		{"COLLECTOR_LOGS_REGEX_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REGEX_EXPRESSION": `(?P<a>x)(?P<a>y)`}},
		{"COLLECTOR_LOGS_LEVEL_FIELDS", map[string]string{"COLLECTOR_LOGS_LEVEL_FIELDS": "level"}},
		{"COLLECTOR_LOGS_LEVEL_NUMERIC_FORMAT", map[string]string{"COLLECTOR_LOGS_LEVEL_NUMERIC_FORMAT": "guess"}},
		{"COLLECTOR_LOGS_KEEP_UNKNOWN_LEVEL", map[string]string{"COLLECTOR_LOGS_KEEP_UNKNOWN_LEVEL": "no"}},
		{"COLLECTOR_LOGS_TIMESTAMP_FORMAT", map[string]string{"COLLECTOR_LOGS_TIMESTAMP_FORMAT": "RFC3339"}},
		{"COLLECTOR_LOGS_TIMESTAMP_FORMAT", merge(json, map[string]string{"COLLECTOR_LOGS_TIMESTAMP_SOURCE": "message"})},
		{"COLLECTOR_LOGS_TIMESTAMP_FORMAT", merge(json, map[string]string{"COLLECTOR_LOGS_TIMESTAMP_SOURCE": "message", "COLLECTOR_LOGS_TIMESTAMP_FORMAT": "nonsense"})},
		{"COLLECTOR_LOGS_TIMESTAMP_FALLBACK_FORMATS", merge(json, map[string]string{"COLLECTOR_LOGS_TIMESTAMP_SOURCE": "message", "COLLECTOR_LOGS_TIMESTAMP_FORMAT": "Unix", "COLLECTOR_LOGS_TIMESTAMP_FALLBACK_FORMATS": "x"})},
		{"COLLECTOR_LOGS_TIMESTAMP_FALLBACK_FORMATS", merge(json, map[string]string{"COLLECTOR_LOGS_TIMESTAMP_SOURCE": "message", "COLLECTOR_LOGS_TIMESTAMP_FORMAT": "Unix", "COLLECTOR_LOGS_TIMESTAMP_FALLBACK_FORMATS": "Unix,Unix,Unix,Unix,Unix,Unix,Unix,Unix,Unix"})},
		{"COLLECTOR_LOGS_TIMESTAMP_LOCATION", merge(json, map[string]string{"COLLECTOR_LOGS_TIMESTAMP_SOURCE": "message", "COLLECTOR_LOGS_TIMESTAMP_FORMAT": "Unix", "COLLECTOR_LOGS_TIMESTAMP_LOCATION": "Mars/Base"})},
		{"COLLECTOR_LOGS_TIMESTAMP_ACTION_ON_FAILURE", merge(json, map[string]string{"COLLECTOR_LOGS_TIMESTAMP_SOURCE": "message", "COLLECTOR_LOGS_TIMESTAMP_FORMAT": "Unix", "COLLECTOR_LOGS_TIMESTAMP_ACTION_ON_FAILURE": "drop"})},
		{"COLLECTOR_LOGS_OUTPUT_SOURCE", map[string]string{"COLLECTOR_LOGS_OUTPUT_SOURCE": "message"}},
		{"COLLECTOR_LOGS_DROP_VALUE", map[string]string{"COLLECTOR_LOGS_DROP_VALUE": "x"}},
		{"COLLECTOR_LOGS_DROP_1_VALUE", merge(json, map[string]string{"COLLECTOR_LOGS_DROP_1_SOURCE": "message", "COLLECTOR_LOGS_DROP_1_VALUE": "x", "COLLECTOR_LOGS_DROP_1_EXPRESSION": "y"})},
		{"COLLECTOR_LOGS_DROP_SOURCE", map[string]string{"COLLECTOR_LOGS_DROP_SOURCE": "missing"}},
		{"COLLECTOR_LOGS_DROP_SEPARATOR", merge(json, map[string]string{"COLLECTOR_LOGS_DROP_SOURCE": "message", "COLLECTOR_LOGS_DROP_SEPARATOR": "|"})},
		{"COLLECTOR_LOGS_DROP_OLDER_THAN", map[string]string{"COLLECTOR_LOGS_DROP_OLDER_THAN": "-1h"}},
		{"COLLECTOR_LOGS_DROP_LONGER_THAN", map[string]string{"COLLECTOR_LOGS_DROP_LONGER_THAN": "4GB"}},
		{"COLLECTOR_LOGS_DROP_LONGER_THAN", map[string]string{"COLLECTOR_LOGS_DROP_LONGER_THAN": "0B"}},
		{"COLLECTOR_LOGS_DROP_2_SEPARATOR", map[string]string{"COLLECTOR_LOGS_DROP_2_SEPARATOR": ";"}},
		{"COLLECTOR_LOGS_LIMIT_RATE", map[string]string{"COLLECTOR_LOGS_LIMIT_BURST": "10"}},
		{"COLLECTOR_LOGS_LIMIT_RATE", map[string]string{"COLLECTOR_LOGS_LIMIT_RATE": "NaN", "COLLECTOR_LOGS_LIMIT_BURST": "10"}},
		{"COLLECTOR_LOGS_LIMIT_RATE", map[string]string{"COLLECTOR_LOGS_LIMIT_RATE": "0", "COLLECTOR_LOGS_LIMIT_BURST": "10"}},
		{"COLLECTOR_LOGS_LIMIT_BURST", map[string]string{"COLLECTOR_LOGS_LIMIT_RATE": "1", "COLLECTOR_LOGS_LIMIT_BURST": "0"}},
		{"COLLECTOR_LOGS_LIMIT_BY_LABEL_NAME", map[string]string{"COLLECTOR_LOGS_LIMIT_RATE": "1", "COLLECTOR_LOGS_LIMIT_BURST": "1", "COLLECTOR_LOGS_LIMIT_BY_LABEL_NAME": "pod"}},
		{"COLLECTOR_LOGS_LIMIT_BY_LABEL_NAME", map[string]string{"COLLECTOR_LOGS_LIMIT_RATE": "1", "COLLECTOR_LOGS_LIMIT_BURST": "1", "COLLECTOR_LOGS_LIMIT_DROP": "true", "COLLECTOR_LOGS_LIMIT_BY_LABEL_NAME": "user_id"}},
		{"COLLECTOR_LOGS_LIMIT_MAX_DISTINCT_LABELS", map[string]string{"COLLECTOR_LOGS_LIMIT_RATE": "1", "COLLECTOR_LOGS_LIMIT_BURST": "1", "COLLECTOR_LOGS_LIMIT_MAX_DISTINCT_LABELS": "5"}},
		{"COLLECTOR_LOGS_LIMIT_DROP", map[string]string{"COLLECTOR_LOGS_LIMIT_DROP": "true"}},
		{"COLLECTOR_LOGS_SAMPLING_RATE", map[string]string{"COLLECTOR_LOGS_SAMPLING_RATE": "1.5"}},
		{"COLLECTOR_LOGS_SAMPLING_RATE", map[string]string{"COLLECTOR_LOGS_SAMPLING_RATE": "Inf"}},
		{"COLLECTOR_LOGS_SAMPLING_KEEP_MIN_LEVEL", map[string]string{"COLLECTOR_LOGS_SAMPLING_KEEP_MIN_LEVEL": "warn"}},
		{"COLLECTOR_LOGS_REDACT_1_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REDACT_1_EXPRESSION": "a*"}},
		{"COLLECTOR_LOGS_REPLACE_EXPRESSION", map[string]string{"COLLECTOR_LOGS_REPLACE_EXPRESSION": "x?"}},
		{"COLLECTOR_LOGS_REPLACE_VALUE", map[string]string{"COLLECTOR_LOGS_REPLACE_VALUE": "x"}},
		{"COLLECTOR_LOGS_REPLACE_VALUE", map[string]string{"COLLECTOR_LOGS_REPLACE_EXPRESSION": "x", "COLLECTOR_LOGS_REPLACE_VALUE": strings.Repeat("y", 200)}},
		{"COLLECTOR_LOGS_LUHN_MIN_LENGTH", map[string]string{"COLLECTOR_LOGS_LUHN_MIN_LENGTH": "13"}},
		{"COLLECTOR_LOGS_LUHN_DELIMITERS", map[string]string{"COLLECTOR_LOGS_LUHN_ENABLED": "true", "COLLECTOR_LOGS_LUHN_DELIMITERS": "1"}},
		{"COLLECTOR_LOGS_LUHN_DELIMITERS", map[string]string{"COLLECTOR_LOGS_LUHN_ENABLED": "true", "COLLECTOR_LOGS_LUHN_DELIMITERS": "·"}},
		{"COLLECTOR_LOGS_LUHN_REPLACEMENT", map[string]string{"COLLECTOR_LOGS_LUHN_ENABLED": "true", "COLLECTOR_LOGS_LUHN_REPLACEMENT": "x1"}},
		{"COLLECTOR_LOGS_PROFILE_0_NAMESPACE", map[string]string{"COLLECTOR_LOGS_PROFILE_0_ACTION": "drop"}},
		{"COLLECTOR_LOGS_PROFILE_0_ACTION", map[string]string{"COLLECTOR_LOGS_PROFILE_0_NAMESPACE": "shop", "COLLECTOR_LOGS_PROFILE_0_ACTION": "drop", "COLLECTOR_LOGS_PROFILE_0_FORMAT": "plain"}},
		{"COLLECTOR_LOGS_PROFILE_0_FORMAT", map[string]string{"COLLECTOR_LOGS_PROFILE_0_NAMESPACE": "shop"}},
		{"COLLECTOR_LOGS_PROFILE_0_FORMAT", map[string]string{"COLLECTOR_LOGS_PROFILE_0_NAMESPACE": "shop", "COLLECTOR_LOGS_PROFILE_0_FORMAT": "json"}},
		{"COLLECTOR_LOGS_PROFILE_1_NAMESPACE", map[string]string{"COLLECTOR_LOGS_PROFILE_0_NAMESPACE": "shop", "COLLECTOR_LOGS_PROFILE_0_ACTION": "drop", "COLLECTOR_LOGS_PROFILE_1_NAMESPACE": "shop", "COLLECTOR_LOGS_PROFILE_1_ACTION": "drop"}},
		{"COLLECTOR_LOGS_PROFILE_0_OUTPUT_SOURCE", map[string]string{"COLLECTOR_LOGS_PROFILE_0_NAMESPACE": "shop", "COLLECTOR_LOGS_PROFILE_0_OUTPUT_SOURCE": "x"}},
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "a\xff"}},
		{"COLLECTOR_LOGS_JSON_FIELDS", map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": strings.Repeat("a", 5000)}},
	}
	for _, item := range cases {
		_, err := loadMap(logsEnvironment(item.values))
		if err == nil || !strings.Contains(err.Error(), strings.TrimSuffix(item.name, "SOURCE")) {
			t.Errorf("%v: got %v", item.values, err)
		}
	}
}

func TestLogsProcessingNeedsLogs(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_SAMPLING_RATE"] = "0.5"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_SAMPLING_RATE") {
		t.Fatalf("got %v", err)
	}
	environment["COLLECTOR_LOGS_SAMPLING_RATE"] = " "
	if _, err := loadMap(logsEnvironment(map[string]string{"COLLECTOR_LOGS_SAMPLING_RATE": " "})); err != nil {
		t.Fatalf("an empty value is the default: %v", err)
	}
}

func merge(first, second map[string]string) map[string]string {
	result := maps.Clone(first)
	maps.Copy(result, second)
	return result
}

func TestSecurityLogAttributeSettings(t *testing.T) {
	settings, err := loadMap(logsEnvironment(map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "user", "COLLECTOR_LOGS_ATTRIBUTES": "user.id=user", "COLLECTOR_LOGS_STATIC_ATTRIBUTES": "region=west"}))
	if err != nil || settings.Logs.Processing.Attributes[0].Name != "user.id" || settings.Logs.Processing.StaticAttributes[0].Source != "west" {
		t.Fatal("valid attribute settings refused")
	}
	for variable, values := range map[string][]string{
		"COLLECTOR_LOGS_STATIC_ATTRIBUTES": {"service.name=spoof", "k8s_pod_name=spoof", "a", "a=bad\nvalue", "a=" + strings.Repeat("a", 513), "a=x,a=y"},
		"COLLECTOR_LOGS_ATTRIBUTES":        {"bad name=user", "name=missing", "service.name=user", strings.Repeat("a", 65) + "=user"},
	} {
		for _, value := range values {
			_, err := loadMap(logsEnvironment(map[string]string{"COLLECTOR_LOGS_JSON_FIELDS": "user", variable: value}))
			if err == nil || !strings.Contains(err.Error(), variable) || strings.Contains(err.Error(), "spoof") {
				t.Fatal("unsafe setting or error")
			}
		}
	}
}

func TestThreeParserCycle(t *testing.T) {
	environment := logsEnvironment(map[string]string{
		"COLLECTOR_LOGS_JSON_FIELDS":      "message",
		"COLLECTOR_LOGS_LOGFMT_FIELDS":    "payload",
		"COLLECTOR_LOGS_REGEX_EXPRESSION": "(?P<detail>.+)",
		"COLLECTOR_LOGS_JSON_SOURCE":      "detail",
		"COLLECTOR_LOGS_REGEX_SOURCE":     "payload",
		"COLLECTOR_LOGS_LOGFMT_SOURCE":    "message",
	})
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_JSON_SOURCE") || strings.Contains(err.Error(), "detail") {
		t.Errorf("cycle: %v", err)
	}
	delete(environment, "COLLECTOR_LOGS_LOGFMT_SOURCE")
	if _, err := loadMap(environment); err != nil {
		t.Fatal(err)
	}
}
