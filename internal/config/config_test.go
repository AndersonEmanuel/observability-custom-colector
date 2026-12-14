package config

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func restEnv() map[string]string {
	return map[string]string{
		"COLLECTOR_CLUSTER_NAME":          "prod",
		"COLLECTOR_KUBERNETES_NAMESPACES": "shop, payments,shop",
		"COLLECTOR_CENTRAL_URL":           "https://central/",
		"COLLECTOR_CENTRAL_TOKEN_FILE":    "/run/secrets/collector/central-token",
	}
}

func kafkaEnv() map[string]string {
	return map[string]string{
		"COLLECTOR_CLUSTER_NAME":            "prod",
		"COLLECTOR_KUBERNETES_NAMESPACES":   "shop",
		"COLLECTOR_KAFKA_BOOTSTRAP_SERVERS": "kafka:9093, other:9093",
		"COLLECTOR_KAFKA_USERNAME":          "collector-prod",
		"COLLECTOR_KAFKA_PASSWORD_FILE":     "/run/secrets/kafka/password",
	}
}

func loadMap(env map[string]string) (Settings, error) {
	names := make([]string, 0, len(env))
	for name := range env {
		names = append(names, name)
	}
	return load(func(name string) (string, bool) { value, ok := env[name]; return value, ok }, names)
}

func TestLoadDefaults(t *testing.T) {
	s, err := loadMap(restEnv())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(s.Namespaces, []string{"shop", "payments"}) || s.REST.URL != "https://central" {
		t.Fatalf("unexpected settings: %+v", s)
	}
	if s.SamplingInterval != time.Minute || s.BufferFor != 15*time.Minute ||
		s.MaxCacheItems != 10_000 || s.MaxBatchItems != 1_000 || s.Kafka != nil ||
		s.KubeAPIURL != defaultKubeAPIURL || !s.MetricsEnabled {
		t.Fatalf("unexpected defaults: %+v", s)
	}
	s, err = loadMap(kafkaEnv())
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Kafka.Brokers) != 2 || s.Kafka.Mechanism != "SCRAM-SHA-512" || s.Kafka.AllowPlaintext {
		t.Fatalf("unexpected Kafka settings: %+v", s.Kafka)
	}
}

func TestLoadNamesTheInvalidVariable(t *testing.T) {
	cases := []struct {
		base        func() map[string]string
		name, value string
	}{
		{restEnv, "COLLECTOR_CLUSTER_NAME", ""},
		{restEnv, "COLLECTOR_CLUSTER_NAME", "../etc"},
		{restEnv, "COLLECTOR_KUBERNETES_NAMESPACES", " , "},
		{restEnv, "COLLECTOR_KUBERNETES_NAMESPACES", "Not_A_Name"},
		{restEnv, "COLLECTOR_METRICS_INTERVAL", "14s"},
		{restEnv, "COLLECTOR_METRICS_INTERVAL", "nope"},
		{restEnv, "COLLECTOR_METRICS_MAX_OBJECTS", "0"},
		{restEnv, "COLLECTOR_DELIVERY_BATCH_SIZE", "10001"},
		{restEnv, "COLLECTOR_DELIVERY_MAX_AGE", ""},
		{restEnv, "COLLECTOR_KUBERNETES_URL", "ftp://kube"},
		{restEnv, "COLLECTOR_CENTRAL_URL", ""},
		{restEnv, "COLLECTOR_CENTRAL_URL", "https://user:hunter2@central"},
		{restEnv, "COLLECTOR_CENTRAL_URL", "https://central?token=hunter2"},
		{restEnv, "COLLECTOR_CENTRAL_TOKEN_FILE", ""},
		{kafkaEnv, "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", ""},
		{kafkaEnv, "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", "kafka"},
		{kafkaEnv, "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", "kafka:99999"},
		{kafkaEnv, "COLLECTOR_KAFKA_SASL_MECHANISM", "PLAIN"},
		{kafkaEnv, "COLLECTOR_KAFKA_ALLOW_PLAINTEXT", "maybe"},
		{kafkaEnv, "COLLECTOR_KAFKA_USERNAME", ""},
		{kafkaEnv, "COLLECTOR_KAFKA_PASSWORD_FILE", ""},
	}
	for _, c := range cases {
		env := c.base()
		env[c.name] = c.value
		_, err := loadMap(env)
		if err == nil || !strings.Contains(err.Error(), c.name) {
			t.Errorf("%s=%q: got %v", c.name, c.value, err)
		}
		if err != nil && strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: the error shows the value", c.name)
		}
	}
}

func TestLoadLogsAndTraces(t *testing.T) {
	signals := map[string]string{
		"COLLECTOR_CENTRAL_OTLP_URL": "https://logs.example:4318/", "COLLECTOR_LOGS_ENABLED": "true",
		"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_LOGS_NAMESPACES": "shop",
		"COLLECTOR_TRACES_NAMESPACES": "shop,payments",
	}
	env := restEnv()
	maps.Copy(env, signals)
	s, err := loadMap(env)
	if err != nil {
		t.Fatal(err)
	}
	if s.OTLP.URL != "https://logs.example:4318" || s.OTLP.TokenPath != s.REST.TokenPath ||
		!slices.Equal(s.Logs.Namespaces, []string{"shop"}) || s.Logs.MaxCycleBytes != 4<<20 ||
		len(s.Traces.Namespaces) != 2 || s.Traces.Port != 4318 {
		t.Errorf("got %+v %+v %+v", s.OTLP, s.Logs, s.Traces)
	}
	if s, err := loadMap(restEnv()); err != nil || s.OTLP != nil || s.Logs != nil || s.Traces != nil {
		t.Errorf("logs and traces must be off by default: %+v %v", s, err)
	}
	for name, value := range map[string]string{
		"COLLECTOR_LOGS_NAMESPACES": "kube-system", "COLLECTOR_LOGS_ENABLED": "yes", "COLLECTOR_TRACES_NAMESPACES": "shop,../etc",
		"COLLECTOR_CENTRAL_OTLP_URL": "", "COLLECTOR_LOGS_MAX_SIZE": "1KB", "COLLECTOR_TRACES_PORT": "80",
	} {
		env := restEnv()
		maps.Copy(env, signals)
		env[name] = value
		if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%q: got %v", name, value, err)
		}
	}
	env = kafkaEnv() // Kafka has no bearer token to share
	env["COLLECTOR_LOGS_ENABLED"], env["COLLECTOR_CENTRAL_OTLP_URL"] = "true", "https://logs"
	if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE") {
		t.Errorf("got %v", err)
	}
	env = restEnv()
	env["COLLECTOR_CENTRAL_OTLP_URL"] = "https://logs"
	if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), "no effect") {
		t.Errorf("got %v", err)
	}
}

func TestLoadRefusesBothDeliveries(t *testing.T) {
	env := restEnv()
	maps.Copy(env, kafkaEnv())
	if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("got %v", err)
	}
}

func TestLoadRefusesACAWithPlaintextKafka(t *testing.T) {
	env := kafkaEnv()
	env["COLLECTOR_KAFKA_ALLOW_PLAINTEXT"] = "true"
	if _, err := loadMap(env); err != nil {
		t.Fatal(err)
	}
	env["COLLECTOR_KAFKA_CA_FILE"] = "/ca.crt"
	if _, err := loadMap(env); err == nil {
		t.Fatal("a CA that would be ignored was accepted")
	}
}

func TestReadSecret(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ReadSecret(path); err == nil {
		t.Error("a missing file was accepted")
	}
	write("s3cret\n")
	if secret, err := ReadSecret(path); err != nil || secret != "s3cret" {
		t.Errorf("got %q, %v", secret, err)
	}
	for _, content := range []string{"", " \n", "s3cret\nX-Header: 1", strings.Repeat("x", maxSecretBytes+1)} {
		write(content)
		if _, err := ReadSecret(path); err == nil || strings.Contains(err.Error(), "s3cret") {
			t.Errorf("content of %d bytes: got %v", len(content), err)
		}
	}
}

func TestExportSettingsAndErrors(t *testing.T) {
	env := restEnv()
	env["COLLECTOR_LOGS_ENABLED"] = "true"
	env["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
	env["COLLECTOR_LOGS_EXPORT_URL"] = "http://loki:3100/otlp/v1/logs"
	s, err := loadMap(env)
	if err != nil || s.Export == nil || s.Export.AuthPath != "" {
		t.Fatalf("optional auth: %+v %v", s.Export, err)
	}
	for _, name := range []string{"COLLECTOR_LOGS_EXPORT_URL", "COLLECTOR_TRACES_EXPORT_URL"} {
		bad := restEnv()
		bad[name] = "https://destination"
		if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
	bad := maps.Clone(env)
	bad["COLLECTOR_EXPORT_TENANT"] = "bad\nvalue"
	if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_TENANT") || strings.Contains(err.Error(), "bad") {
		t.Errorf("tenant: %v", err)
	}
	bad = maps.Clone(env)
	bad["COLLECTOR_EXPORT_ALLOW_EXTERNAL"] = "maybe"
	if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_ALLOW_EXTERNAL") {
		t.Errorf("external: %v", err)
	}
}

func TestLoadResources(t *testing.T) {
	env := restEnv()
	if s, err := loadMap(env); err != nil || s.Resources != nil {
		t.Fatalf("resources must be off by default: %+v, %v", s.Resources, err)
	}
	env["COLLECTOR_RESOURCES_ENABLED"] = "true"
	env["COLLECTOR_RESOURCES_KINDS"] = "Routes, services,,routes"
	s, err := loadMap(env)
	if err != nil || !slices.Equal(s.Resources.Kinds, []string{"routes", "services"}) || s.Resources.Interval != 5*time.Minute {
		t.Fatalf("%+v, %v", s.Resources, err)
	}
	env["COLLECTOR_RESOURCES_KINDS"], env["COLLECTOR_RESOURCES_INTERVAL"] = "all", "3600s"
	if s, err = loadMap(env); err != nil || len(s.Resources.Kinds) != 17 || s.Resources.Interval != time.Hour {
		t.Fatalf("%+v, %v", s.Resources, err)
	}
	for _, c := range []struct{ kinds, interval, want string }{
		{"secrets", "300s", "COLLECTOR_RESOURCES_KINDS"},
		{" , ", "300s", "COLLECTOR_RESOURCES_KINDS"},
		{"all", "59s", "COLLECTOR_RESOURCES_INTERVAL"},
		{"all", "3601s", "COLLECTOR_RESOURCES_INTERVAL"},
		{"all", "300", "COLLECTOR_RESOURCES_INTERVAL"},
	} {
		env["COLLECTOR_RESOURCES_KINDS"], env["COLLECTOR_RESOURCES_INTERVAL"] = c.kinds, c.interval
		if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q every %q: %v", c.kinds, c.interval, err)
		}
	}
}

func TestVolumeUsageSettings(t *testing.T) {
	const urlName, caName = "COLLECTOR_RESOURCES_VOLUME_USAGE_URL", "COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE"
	load := func(changes ...string) (Settings, error) {
		env := restEnv()
		env["COLLECTOR_RESOURCES_ENABLED"] = "true"
		for i := 0; i < len(changes); i += 2 {
			env[changes[i]] = changes[i+1]
		}
		return loadMap(env)
	}
	s, err := load(urlName, "https://thanos.example:9092/")
	if err != nil || s.Resources.VolumeUsageURL != "https://thanos.example:9092" || s.Resources.VolumeUsageCAPath != defaultServiceCAPath {
		t.Fatalf("%+v, %v", s, err)
	}
	for _, c := range []struct {
		want    string
		changes []string
	}{
		{"https", []string{urlName, "http://thanos.example"}},
		{"credentials", []string{urlName, "https://user:hunter2@thanos.example"}},
		{"persistentvolumeclaims", []string{urlName, "https://thanos.example", "COLLECTOR_RESOURCES_KINDS", "routes"}},
		{"no effect", []string{caName, "/ca.crt"}},
		{"COLLECTOR_RESOURCES_ENABLED=true", []string{urlName, "https://thanos.example", "COLLECTOR_RESOURCES_ENABLED", "false"}},
	} {
		if _, err := load(c.changes...); err == nil || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%v gave %v", c.changes, err)
		}
	}
}

func TestLegacyNamesAreRefusedInTableOrder(t *testing.T) {
	env := restEnv()
	for _, item := range legacyNames {
		env[item.old] = "secret-value"
	}
	_, err := loadMap(env)
	if err == nil || strings.Contains(err.Error(), "secret-value") {
		t.Fatalf("legacy settings: %v", err)
	}
	previous := -1
	for _, item := range legacyNames {
		if !strings.Contains(err.Error(), item.old) || !strings.Contains(err.Error(), item.new) {
			t.Errorf("missing replacement %s: %v", item.old, err)
		}
		position := strings.Index(err.Error(), item.old)
		if position <= previous {
			t.Errorf("legacy order changed at %s", item.old)
		}
		previous = position
	}
}

func TestLegacyExportURLWithCredentialsNamesReplacementWithoutValue(t *testing.T) {
	env := restEnv()
	env["COLLECTOR_EXPORT_LOGS_URL"] = "https://user:hunter2@loki.example/v1/logs"
	_, err := loadMap(env)
	if err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_URL") ||
		strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("legacy export URL: %v", err)
	}
}

func TestStrictDurationsAndSizes(t *testing.T) {
	cases := []struct{ name, value string }{
		{"COLLECTOR_METRICS_INTERVAL", "14s"}, {"COLLECTOR_METRICS_INTERVAL", "301s"}, {"COLLECTOR_DELIVERY_MAX_AGE", "59s"}, {"COLLECTOR_DELIVERY_MAX_AGE", "86401s"},
		{"COLLECTOR_RESOURCES_INTERVAL", "59s"}, {"COLLECTOR_RESOURCES_INTERVAL", "3601s"}, {"COLLECTOR_LOGS_MAX_SIZE", "255KB"}, {"COLLECTOR_LOGS_MAX_SIZE", "65537KB"},
		{"COLLECTOR_METRICS_INTERVAL", "60"}, {"COLLECTOR_METRICS_INTERVAL", "1.5m"}, {"COLLECTOR_METRICS_INTERVAL", "-5s"}, {"COLLECTOR_METRICS_INTERVAL", "+60s"}, {"COLLECTOR_METRICS_INTERVAL", "s"}, {"COLLECTOR_METRICS_INTERVAL", "1MB"}, {"COLLECTOR_METRICS_INTERVAL", "1ms"}, {"COLLECTOR_LOGS_MAX_SIZE", "4096"}, {"COLLECTOR_LOGS_MAX_SIZE", "+4MB"}, {"COLLECTOR_METRICS_INTERVAL", "5 m"},
		{"COLLECTOR_METRICS_INTERVAL", "999999999999999999999999999999s"}, {"COLLECTOR_METRICS_INTERVAL", ""}, {"COLLECTOR_LOGS_MAX_SIZE", ""},
	}
	for _, c := range cases {
		env := restEnv()
		env[c.name] = c.value
		if strings.Contains(c.name, "LOGS_") {
			env["COLLECTOR_LOGS_ENABLED"] = "true"
			env["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		}
		if strings.Contains(c.name, "RESOURCES_") {
			env["COLLECTOR_RESOURCES_ENABLED"] = "true"
		}
		_, err := loadMap(env)
		if err == nil || !strings.Contains(err.Error(), c.name) || !strings.Contains(err.Error(), "example") {
			t.Errorf("%s=%q: %v", c.name, c.value, err)
		}
	}
	for _, c := range []struct{ name, value string }{{"COLLECTOR_METRICS_INTERVAL", "15s"}, {"COLLECTOR_METRICS_INTERVAL", "5m"}, {"COLLECTOR_DELIVERY_MAX_AGE", "1m"}, {"COLLECTOR_DELIVERY_MAX_AGE", "24h"}, {"COLLECTOR_LOGS_MAX_SIZE", "256KB"}, {"COLLECTOR_LOGS_MAX_SIZE", "64MB"}} {
		env := restEnv()
		env[c.name] = c.value
		if strings.Contains(c.name, "LOGS_") {
			env["COLLECTOR_LOGS_ENABLED"] = "true"
			env["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		}
		if _, err := loadMap(env); err != nil {
			t.Errorf("boundary %s=%s: %v", c.name, c.value, err)
		}
	}
}

func TestIntegerBounds(t *testing.T) {
	for _, c := range []struct {
		name, value string
	}{
		{"COLLECTOR_METRICS_MAX_OBJECTS", "0"}, {"COLLECTOR_METRICS_MAX_OBJECTS", "100001"},
		{"COLLECTOR_DELIVERY_BATCH_SIZE", "0"}, {"COLLECTOR_DELIVERY_BATCH_SIZE", "10001"},
		{"COLLECTOR_TRACES_PORT", "1023"}, {"COLLECTOR_TRACES_PORT", "65536"},
	} {
		env := restEnv()
		env[c.name] = c.value
		if strings.Contains(c.name, "TRACES_") {
			env["COLLECTOR_TRACES_ENABLED"] = "true"
			env["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		}
		if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), c.name) {
			t.Errorf("%s=%s: %v", c.name, c.value, err)
		}
	}
	tooMany := make([]string, 1001)
	for index := range tooMany {
		tooMany[index] = "n" + strconv.Itoa(index)
	}
	env := restEnv()
	env["COLLECTOR_KUBERNETES_NAMESPACES"] = strings.Join(tooMany, ",")
	if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), "COLLECTOR_KUBERNETES_NAMESPACES") {
		t.Errorf("namespace limit: %v", err)
	}
}

func TestSwitchesAndNamespaceDefaults(t *testing.T) {
	env := restEnv()
	env["COLLECTOR_LOGS_ENABLED"] = "true"
	env["COLLECTOR_TRACES_ENABLED"] = "true"
	env["COLLECTOR_CENTRAL_OTLP_URL"] = "https://logs"
	s, err := loadMap(env)
	if err != nil || !slices.Equal(s.Logs.Namespaces, s.Namespaces) || !slices.Equal(s.Traces.Namespaces, s.Namespaces) {
		t.Fatalf("all monitored namespaces: %+v %v", s, err)
	}
	for _, name := range []string{"COLLECTOR_LOGS_ENABLED", "COLLECTOR_TRACES_ENABLED", "COLLECTOR_RESOURCES_ENABLED"} {
		env := restEnv()
		env[name] = "maybe"
		if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("switch %s: %v", name, err)
		}
	}
	for _, name := range []string{"COLLECTOR_LOGS_NAMESPACES", "COLLECTOR_LOGS_MAX_SIZE", "COLLECTOR_TRACES_NAMESPACES", "COLLECTOR_TRACES_PORT", "COLLECTOR_RESOURCES_KINDS", "COLLECTOR_RESOURCES_INTERVAL"} {
		env := restEnv()
		env[name] = "shop"
		if _, err := loadMap(env); err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "ENABLED") {
			t.Errorf("off switch %s: %v", name, err)
		}
	}
}

func TestUnknownNamesAreWarnedWithoutValues(t *testing.T) {
	env := restEnv()
	env["COLLECTOR_UNKNOWN\n_NAME"] = "must-not-show"
	for i := 0; i < 25; i++ {
		env["COLLECTOR_UNKNOWN_"+string(rune('A'+i))] = "secret"
	}
	s, err := loadMap(env)
	if err != nil || len(s.UnknownNames) != 20 || strings.Contains(strings.Join(s.UnknownNames, " "), "secret") || strings.Contains(s.UnknownNames[0], "\n") {
		t.Fatalf("warnings: %v %+v", err, s.UnknownNames)
	}
}

// The documentation and the code must name the same settings.
func TestEverySettingIsDocumented(t *testing.T) {
	readme, err := os.ReadFile("../../docs/README.md")
	if err != nil {
		t.Fatal(err)
	}
	for name := range knownNames {
		if !strings.Contains(string(readme), "| `"+name+"` | `"+property(name)) {
			t.Errorf("%s has no line in the settings tables", name)
		}
	}
	for _, item := range legacyNames {
		if !knownNames[item.new] || knownNames[item.old] {
			t.Errorf("%s -> %s", item.old, item.new)
		}
	}
}

// property is the start of the Spring style name: COLLECTOR_LOGS_MAX_SIZE is logs.max-size.
func property(name string) string {
	group, _, _ := strings.Cut(strings.TrimPrefix(name, "COLLECTOR_"), "_")
	return strings.ToLower(group) + "."
}

func standaloneEnv() map[string]string {
	return map[string]string{
		"COLLECTOR_CLUSTER_NAME":          "prod",
		"COLLECTOR_KUBERNETES_NAMESPACES": "shop",
		"COLLECTOR_METRICS_EXPORT_URL":    "https://mimir.example/otlp/v1/metrics",
	}
}

func TestStandaloneRulesAndAcceptedNeighbours(t *testing.T) {
	cases := []struct {
		name    string
		bad     func(map[string]string)
		accept  func(map[string]string)
		message string
	}{
		{"logs need their export URL", func(e map[string]string) { e["COLLECTOR_LOGS_ENABLED"] = "true" },
			func(e map[string]string) {
				e["COLLECTOR_LOGS_ENABLED"] = "true"
				e["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
			}, "COLLECTOR_LOGS_ENABLED"},
		{"traces need their export URL", func(e map[string]string) { e["COLLECTOR_TRACES_ENABLED"] = "true" },
			func(e map[string]string) {
				e["COLLECTOR_TRACES_ENABLED"] = "true"
				e["COLLECTOR_TRACES_EXPORT_URL"] = "https://tempo.example/v1/traces"
			}, "COLLECTOR_TRACES_ENABLED"},
		{"central OTLP URL is refused", func(e map[string]string) { e["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central" },
			func(e map[string]string) {}, "COLLECTOR_CENTRAL_OTLP_URL"},
		{"central OTLP token is refused", func(e map[string]string) { e["COLLECTOR_CENTRAL_OTLP_TOKEN_FILE"] = "/token" },
			func(e map[string]string) {}, "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE"},
		{"central token is refused", func(e map[string]string) { e["COLLECTOR_CENTRAL_TOKEN_FILE"] = "/token" },
			func(e map[string]string) {}, "COLLECTOR_CENTRAL_TOKEN_FILE"},
		{"resources are refused", func(e map[string]string) { e["COLLECTOR_RESOURCES_ENABLED"] = "true" },
			func(e map[string]string) {}, "COLLECTOR_RESOURCES_ENABLED"},
		{"delivery batch size is refused", func(e map[string]string) { e["COLLECTOR_DELIVERY_BATCH_SIZE"] = "10" },
			func(e map[string]string) {}, "COLLECTOR_DELIVERY_BATCH_SIZE"},
		{"delivery max age is refused", func(e map[string]string) { e["COLLECTOR_DELIVERY_MAX_AGE"] = "1m" },
			func(e map[string]string) {}, "COLLECTOR_DELIVERY_MAX_AGE"},
		{"metrics export is refused when metrics are off", func(e map[string]string) {
			e["COLLECTOR_METRICS_ENABLED"] = "false"
		}, func(e map[string]string) {
			e["COLLECTOR_METRICS_ENABLED"] = "false"
			delete(e, "COLLECTOR_METRICS_EXPORT_URL")
			e["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
			e["COLLECTOR_LOGS_ENABLED"] = "true"
		}, "COLLECTOR_METRICS_EXPORT_URL"},
		{"written metrics need their export URL", func(e map[string]string) {
			delete(e, "COLLECTOR_METRICS_EXPORT_URL")
			e["COLLECTOR_METRICS_ENABLED"] = "true"
		}, func(e map[string]string) {}, "COLLECTOR_METRICS_ENABLED"},
		{"unwritten metrics are off without a destination", func(e map[string]string) {
			delete(e, "COLLECTOR_METRICS_EXPORT_URL")
		}, func(e map[string]string) {
			delete(e, "COLLECTOR_METRICS_EXPORT_URL")
			e["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
			e["COLLECTOR_LOGS_ENABLED"] = "true"
		}, "REST, Kafka or an export URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := standaloneEnv()
			tc.bad(bad)
			if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), tc.message) || strings.Contains(err.Error(), "https://") {
				t.Fatalf("bad neighbour: %v", err)
			}
			good := standaloneEnv()
			tc.accept(good)
			if _, err := loadMap(good); err != nil {
				t.Fatalf("accepted neighbour: %v", err)
			}
		})
	}
}

func TestMetricsSwitchEffectiveValue(t *testing.T) {
	logsOnly := func() map[string]string {
		e := standaloneEnv()
		delete(e, "COLLECTOR_METRICS_EXPORT_URL")
		e["COLLECTOR_LOGS_ENABLED"] = "true"
		e["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
		return e
	}
	for name, tc := range map[string]struct {
		env    map[string]string
		value  string
		wanted bool
	}{
		"alone with a URL, not written":   {standaloneEnv(), "", true},
		"alone with a URL, true":          {standaloneEnv(), "true", true},
		"alone without a URL, unwritten":  {logsOnly(), "", false},
		"alone without a URL, false":      {logsOnly(), "false", false},
		"central over Kafka, not written": {kafkaEnv(), "", true},
		"central over Kafka, false":       {kafkaEnv(), "false", false},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.value != "" {
				tc.env["COLLECTOR_METRICS_ENABLED"] = tc.value
			}
			s, err := loadMap(tc.env)
			if err != nil || s.MetricsEnabled != tc.wanted {
				t.Fatalf("enabled=%v err=%v", s.MetricsEnabled, err)
			}
		})
	}
}

func TestStandaloneErrorsDoNotContainURLCredentials(t *testing.T) {
	env := standaloneEnv()
	env["COLLECTOR_METRICS_EXPORT_URL"] = "https://user:hunter2@mimir.example/metrics"
	if _, err := loadMap(env); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("got %v", err)
	}
}
