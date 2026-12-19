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

func restEnvironment() map[string]string {
	return map[string]string{
		"COLLECTOR_CLUSTER_NAME":          "prod",
		"COLLECTOR_KUBERNETES_NAMESPACES": "shop, payments,shop",
		"COLLECTOR_CENTRAL_URL":           "https://central/",
		"COLLECTOR_CENTRAL_TOKEN_FILE":    "/run/secrets/collector/central-token",
	}
}

func kafkaEnvironment() map[string]string {
	return map[string]string{
		"COLLECTOR_CLUSTER_NAME":            "prod",
		"COLLECTOR_KUBERNETES_NAMESPACES":   "shop",
		"COLLECTOR_KAFKA_BOOTSTRAP_SERVERS": "kafka:9093, other:9093",
		"COLLECTOR_KAFKA_USERNAME":          "collector-prod",
		"COLLECTOR_KAFKA_PASSWORD_FILE":     "/run/secrets/kafka/password",
	}
}

func loadMap(environment map[string]string) (Settings, error) {
	names := make([]string, 0, len(environment))
	for name := range environment {
		names = append(names, name)
	}
	return load(func(name string) (string, bool) { value, ok := environment[name]; return value, ok }, names)
}

func TestLoadDefaults(t *testing.T) {
	settings, err := loadMap(restEnvironment())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(settings.Namespaces, []string{"shop", "payments"}) || settings.REST.URL != "https://central" {
		t.Fatalf("unexpected settings: %+v", settings)
	}
	if settings.SamplingInterval != time.Minute || settings.BufferFor != 15*time.Minute ||
		settings.MaxCacheItems != 10_000 || settings.MaxBatchItems != 1_000 || settings.Kafka != nil ||
		settings.KubeAPIURL != defaultKubeAPIURL || !settings.MetricsEnabled {
		t.Fatalf("unexpected defaults: %+v", settings)
	}
	settings, err = loadMap(kafkaEnvironment())
	if err != nil {
		t.Fatal(err)
	}
	if len(settings.Kafka.Brokers) != 2 || settings.Kafka.Mechanism != "SCRAM-SHA-512" || settings.Kafka.AllowPlaintext {
		t.Fatalf("unexpected Kafka settings: %+v", settings.Kafka)
	}
}

func TestLoadNamesTheInvalidVariable(t *testing.T) {
	cases := []struct {
		base        func() map[string]string
		name, value string
	}{
		{restEnvironment, "COLLECTOR_CLUSTER_NAME", ""},
		{restEnvironment, "COLLECTOR_CLUSTER_NAME", "../etc"},
		{restEnvironment, "COLLECTOR_KUBERNETES_NAMESPACES", " , "},
		{restEnvironment, "COLLECTOR_KUBERNETES_NAMESPACES", "Not_A_Name"},
		{restEnvironment, "COLLECTOR_METRICS_INTERVAL", "14s"},
		{restEnvironment, "COLLECTOR_METRICS_INTERVAL", "nope"},
		{restEnvironment, "COLLECTOR_METRICS_MAX_OBJECTS", "0"},
		{restEnvironment, "COLLECTOR_DELIVERY_BATCH_SIZE", "10001"},
		{restEnvironment, "COLLECTOR_DELIVERY_MAX_AGE", ""},
		{restEnvironment, "COLLECTOR_KUBERNETES_URL", "ftp://kube"},
		{restEnvironment, "COLLECTOR_CENTRAL_URL", ""},
		{restEnvironment, "COLLECTOR_CENTRAL_URL", "https://user:hunter2@central"},
		{restEnvironment, "COLLECTOR_CENTRAL_URL", "https://central?token=hunter2"},
		{restEnvironment, "COLLECTOR_CENTRAL_TOKEN_FILE", ""},
		{kafkaEnvironment, "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", ""},
		{kafkaEnvironment, "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", "kafka"},
		{kafkaEnvironment, "COLLECTOR_KAFKA_BOOTSTRAP_SERVERS", "kafka:99999"},
		{kafkaEnvironment, "COLLECTOR_KAFKA_SASL_MECHANISM", "PLAIN"},
		{kafkaEnvironment, "COLLECTOR_KAFKA_ALLOW_PLAINTEXT", "maybe"},
		{kafkaEnvironment, "COLLECTOR_KAFKA_USERNAME", ""},
		{kafkaEnvironment, "COLLECTOR_KAFKA_PASSWORD_FILE", ""},
	}
	for _, testCase := range cases {
		environment := testCase.base()
		environment[testCase.name] = testCase.value
		_, err := loadMap(environment)
		if err == nil || !strings.Contains(err.Error(), testCase.name) {
			t.Errorf("%s=%q: got %v", testCase.name, testCase.value, err)
		}
		if err != nil && strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: the error shows the value", testCase.name)
		}
	}
}

func TestLoadLogsAndTraces(t *testing.T) {
	signals := map[string]string{
		"COLLECTOR_CENTRAL_OTLP_URL": "https://logs.example:4318/", "COLLECTOR_LOGS_ENABLED": "true",
		"COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_LOGS_NAMESPACES": "shop",
		"COLLECTOR_TRACES_NAMESPACES": "shop,payments",
	}
	environment := restEnvironment()
	maps.Copy(environment, signals)
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	if settings.OTLP.URL != "https://logs.example:4318" || settings.OTLP.TokenPath != settings.REST.TokenPath ||
		!slices.Equal(settings.Logs.Namespaces, []string{"shop"}) || settings.Logs.MaxCycleBytes != 4<<20 ||
		len(settings.Traces.Namespaces) != 2 || settings.Traces.Port != 4318 {
		t.Errorf("got %+v %+v %+v", settings.OTLP, settings.Logs, settings.Traces)
	}
	if settings, err := loadMap(restEnvironment()); err != nil || settings.OTLP != nil || settings.Logs != nil || settings.Traces != nil {
		t.Errorf("logs and traces must be off by default: %+v %v", settings, err)
	}
	for name, value := range map[string]string{
		"COLLECTOR_LOGS_NAMESPACES": "kube-system", "COLLECTOR_LOGS_ENABLED": "yes", "COLLECTOR_TRACES_NAMESPACES": "shop,../etc",
		"COLLECTOR_CENTRAL_OTLP_URL": "", "COLLECTOR_LOGS_MAX_SIZE": "1KB", "COLLECTOR_TRACES_PORT": "80",
	} {
		environment := restEnvironment()
		maps.Copy(environment, signals)
		environment[name] = value
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=%q: got %v", name, value, err)
		}
	}
	environment = kafkaEnvironment() // Kafka has no bearer token to share
	environment["COLLECTOR_LOGS_ENABLED"], environment["COLLECTOR_CENTRAL_OTLP_URL"] = "true", "https://logs"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE") {
		t.Errorf("got %v", err)
	}
	environment = restEnvironment()
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://logs"
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "no effect") {
		t.Errorf("got %v", err)
	}
}

func TestLoadTraceAndLogExtensionSettings(t *testing.T) {
	environment := restEnvironment()
	maps.Copy(environment, map[string]string{
		"COLLECTOR_LOGS_ENABLED": "true", "COLLECTOR_TRACES_ENABLED": "true", "COLLECTOR_CENTRAL_OTLP_URL": "https://central",
		"COLLECTOR_LOGS_EXCLUDE_CONTAINERS": "istio-proxy,debug-*", "COLLECTOR_LOGS_EXCLUDE_PODS": "noisy-*",
		"COLLECTOR_LOGS_MIN_LEVEL": "warn", "COLLECTOR_TRACES_GRPC_PORT": "4319",
		"COLLECTOR_TRACES_SAMPLING_PERCENT": "12.34", "COLLECTOR_TRACES_TOKEN_FILE": "/run/secrets/traces",
	})
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(settings.Logs.ExcludeContainers, []string{"istio-proxy", "debug-*"}) ||
		!slices.Equal(settings.Logs.ExcludePods, []string{"noisy-*"}) || settings.Logs.MinLevel != "warn" ||
		settings.Traces.GRPCPort != 4319 || settings.Traces.SamplingPercent != 1234 || settings.Traces.TokenPath == "" {
		t.Fatalf("settings=%+v %+v", settings.Logs, settings.Traces)
	}
	for name, value := range map[string]string{
		"COLLECTOR_LOGS_MIN_LEVEL": "notice", "COLLECTOR_LOGS_EXCLUDE_PODS": "bad/name", "COLLECTOR_TRACES_GRPC_PORT": "4318",
		"COLLECTOR_TRACES_SAMPLING_PERCENT": "100.001",
	} {
		bad := maps.Clone(environment)
		bad[name] = value
		if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func FuzzSamplingPercent(f *testing.F) {
	for _, value := range []string{"0", "12.34", "100"} {
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value string) {
		lookup := lookup(func(name string) (string, bool) { return value, name == "COLLECTOR_TRACES_SAMPLING_PERCENT" })
		percent, err := lookup.samplingPercent("COLLECTOR_TRACES_SAMPLING_PERCENT")
		if err == nil && percent > 10000 {
			t.Fatal("sampling percentage out of bounds")
		}
	})
}

func TestLoadRefusesBothDeliveries(t *testing.T) {
	environment := restEnvironment()
	maps.Copy(environment, kafkaEnvironment())
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "not both") {
		t.Fatalf("got %v", err)
	}
}

func TestLoadRefusesACAWithPlaintextKafka(t *testing.T) {
	environment := kafkaEnvironment()
	environment["COLLECTOR_KAFKA_ALLOW_PLAINTEXT"] = "true"
	if _, err := loadMap(environment); err != nil {
		t.Fatal(err)
	}
	environment["COLLECTOR_KAFKA_CA_FILE"] = "/ca.crt"
	if _, err := loadMap(environment); err == nil {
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
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central/otlp"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
	environment["COLLECTOR_LOGS_EXPORT_URL"] = "http://loki:3100/otlp/v1/logs"
	settings, err := loadMap(environment)
	if err != nil || settings.Export == nil || settings.Export.AuthPath != "" {
		t.Fatalf("optional auth: %+v %v", settings.Export, err)
	}
	for _, name := range []string{"COLLECTOR_LOGS_EXPORT_URL", "COLLECTOR_TRACES_EXPORT_URL"} {
		bad := restEnvironment()
		bad[name] = "https://destination"
		if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
	bad := maps.Clone(environment)
	bad["COLLECTOR_EXPORT_TENANT"] = "bad\nvalue"
	if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_TENANT") || strings.Contains(err.Error(), "bad") {
		t.Errorf("tenant: %v", err)
	}
	bad = maps.Clone(environment)
	bad["COLLECTOR_EXPORT_ALLOW_EXTERNAL"] = "maybe"
	if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), "COLLECTOR_EXPORT_ALLOW_EXTERNAL") {
		t.Errorf("external: %v", err)
	}
}

func TestExportSettingsPerSignal(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_TRACES_ENABLED"] = "true"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
	environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://logs"
	environment["COLLECTOR_TRACES_EXPORT_URL"] = "https://traces"
	environment["COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE"] = "/run/logs/auth"
	environment["COLLECTOR_LOGS_EXPORT_TENANT"] = "logs-tenant"
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	if settings.Export.LogsAuthorizationPath != "/run/logs/auth" || settings.Export.LogsTenant != "logs-tenant" {
		t.Fatalf("logs settings: %+v", settings.Export)
	}
	if len(settings.Export.Destinations[0]) != 1 || settings.Export.Destinations[0][0].AuthorizationSetting != "COLLECTOR_LOGS_EXPORT_AUTHORIZATION_FILE" {
		t.Fatalf("authorization setting: %+v", settings.Export.Destinations[0])
	}
	for _, name := range []string{"COLLECTOR_METRICS_EXPORT_AUTHORIZATION_FILE", "COLLECTOR_TRACES_EXPORT_TENANT"} {
		bad := maps.Clone(restEnvironment())
		bad[name] = "value"
		if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestExportIndexedDestinationsAndValidation(t *testing.T) {
	base := restEnvironment()
	base["COLLECTOR_LOGS_ENABLED"] = "true"
	base["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
	base["COLLECTOR_EXPORT_TENANT"] = "shared"
	base["COLLECTOR_LOGS_EXPORT_TENANT"] = "logs"
	base["COLLECTOR_LOGS_EXPORT_0_URL"] = "https://loki-team/v1/logs"
	base["COLLECTOR_LOGS_EXPORT_1_URL"] = "https://loki-central/v1/logs"
	base["COLLECTOR_LOGS_EXPORT_1_TENANT"] = "central"
	settings, err := loadMap(base)
	if err != nil {
		t.Fatal(err)
	}
	if len(settings.Export.Destinations[0]) != 2 || settings.Export.Destinations[0][0].Tenant != "logs" || settings.Export.Destinations[0][1].Tenant != "central" {
		t.Fatalf("destinations=%+v", settings.Export.Destinations[0])
	}
	cases := []struct {
		name          string
		values        map[string]string
		errorContains string
	}{
		{"gap", map[string]string{"COLLECTOR_LOGS_EXPORT_0_URL": "https://one", "COLLECTOR_LOGS_EXPORT_2_URL": "https://two"}, "COLLECTOR_LOGS_EXPORT_2_URL"},
		{"mixed", map[string]string{"COLLECTOR_LOGS_EXPORT_URL": "https://one", "COLLECTOR_LOGS_EXPORT_0_URL": "https://two"}, "COLLECTOR_LOGS_EXPORT_0_URL"},
		{"orphan", map[string]string{"COLLECTOR_LOGS_EXPORT_0_TENANT": "team"}, "COLLECTOR_LOGS_EXPORT_0_TENANT"},
		{"duplicate", map[string]string{"COLLECTOR_LOGS_EXPORT_0_URL": "https://same", "COLLECTOR_LOGS_EXPORT_1_URL": "https://same"}, "COLLECTOR_LOGS_EXPORT_1_URL and COLLECTOR_LOGS_EXPORT_0_URL"},
		{"too many", map[string]string{"COLLECTOR_LOGS_EXPORT_4_URL": "https://four"}, "destination indexes stop at 3"},
		{"too many unknown", map[string]string{"COLLECTOR_LOGS_EXPORT_4_UNKNOWN": "value"}, "destination indexes stop at 3"},
		{"unknown indexed property", map[string]string{"COLLECTOR_LOGS_EXPORT_0_UNKNOWN": "value"}, "unknown collector settings"},
	}
	for _, testCase := range cases {
		environment := maps.Clone(restEnvironment())
		environment["COLLECTOR_LOGS_ENABLED"] = "true"
		environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		for name, value := range testCase.values {
			environment[name] = value
		}
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), testCase.errorContains) {
			t.Errorf("%s: %v", testCase.name, err)
		}
	}
}

func TestExportDestinationSubSettingsUseFallbackChain(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central/otlp"
	environment["COLLECTOR_LOGS_EXPORT_0_URL"] = "https://logs-one"
	environment["COLLECTOR_LOGS_EXPORT_1_URL"] = "https://logs-two"
	environment["COLLECTOR_EXPORT_TIMEOUT"] = "20s"
	environment["COLLECTOR_EXPORT_RETRY_ENABLED"] = "true"
	environment["COLLECTOR_EXPORT_COMPRESSION"] = "gzip"
	environment["COLLECTOR_EXPORT_QUEUE_MAX_SIZE"] = "8MB"
	environment["COLLECTOR_EXPORT_ALLOW_EXTERNAL"] = "true"
	environment["COLLECTOR_LOGS_EXPORT_TIMEOUT"] = "30s"
	environment["COLLECTOR_LOGS_EXPORT_1_TIMEOUT"] = "40s"
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	first, second := settings.Export.Destinations[0][0], settings.Export.Destinations[0][1]
	if first.Timeout != 30*time.Second || second.Timeout != 40*time.Second || !first.RetryEnabled || first.RetryInitialInterval != 500*time.Millisecond || first.Compression != "gzip" || first.QueueMaxSize != 8<<20 || first.Senders != 1 || !first.AllowExternal {
		t.Fatalf("fallback destinations=%+v %+v", first, second)
	}
}

func TestExportDeliveryDefaults(t *testing.T) {
	environment := standaloneEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_LOGS_EXPORT_URL"] = "http://loki:3100/otlp/v1/logs"
	settings, err := loadMap(environment)
	if err != nil {
		t.Fatal(err)
	}
	destination := settings.Export.Destinations[0][0]
	if destination.Timeout != 10*time.Second || !destination.RetryEnabled || destination.RetryInitialInterval != 500*time.Millisecond || destination.RetryMaxInterval != 5*time.Minute || destination.RetryMaxElapsedTime != 0 || destination.Compression != "gzip" || destination.Senders != 1 {
		t.Fatalf("delivery defaults=%+v", destination)
	}
}

func TestSecurityDestinationSubSettingValidationNamesVariable(t *testing.T) {
	for _, testCase := range []struct{ name, variable, value string }{
		{"timeout", "COLLECTOR_LOGS_EXPORT_0_TIMEOUT", "0s"},
		{"retry enabled", "COLLECTOR_LOGS_EXPORT_0_RETRY_ENABLED", "maybe"},
		{"compression", "COLLECTOR_LOGS_EXPORT_0_COMPRESSION", "brotli"},
		{"queue", "COLLECTOR_LOGS_EXPORT_0_QUEUE_MAX_SIZE", "1KB"},
		{"allow external", "COLLECTOR_LOGS_EXPORT_0_ALLOW_EXTERNAL", "yes"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			environment := restEnvironment()
			environment["COLLECTOR_LOGS_ENABLED"] = "true"
			environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central/otlp"
			environment["COLLECTOR_LOGS_EXPORT_0_URL"] = "https://logs"
			environment[testCase.variable] = testCase.value
			_, err := loadMap(environment)
			if err == nil || !strings.Contains(err.Error(), testCase.variable) || strings.Contains(err.Error(), testCase.value) {
				t.Fatalf("error=%v", err)
			}
		})
	}
}

func TestSecurityDestinationMutualTLSPairNames(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central/otlp"
	environment["COLLECTOR_LOGS_EXPORT_0_URL"] = "https://logs"
	environment["COLLECTOR_LOGS_EXPORT_0_CLIENT_KEY_FILE"] = "/secret/key"
	_, err := loadMap(environment)
	if err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_0_CLIENT_KEY_FILE") || !strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_0_CLIENT_CERTIFICATE_FILE") {
		t.Fatalf("error=%v", err)
	}
}

func TestSecurityIndexedExportURLErrorDoesNotRevealValue(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
	environment["COLLECTOR_LOGS_EXPORT_0_URL"] = "https://user:secret-value@loki"
	_, err := loadMap(environment)
	if err == nil || !strings.Contains(err.Error(), "COLLECTOR_LOGS_EXPORT_0_URL") || strings.Contains(err.Error(), "secret-value") {
		t.Fatalf("error=%v", err)
	}
}

func TestLoadResources(t *testing.T) {
	environment := restEnvironment()
	if settings, err := loadMap(environment); err != nil || settings.Resources != nil {
		t.Fatalf("resources must be off by default: %+v, %v", settings.Resources, err)
	}
	environment["COLLECTOR_RESOURCES_ENABLED"] = "true"
	environment["COLLECTOR_RESOURCES_KINDS"] = "Routes, services,,routes"
	settings, err := loadMap(environment)
	if err != nil || !slices.Equal(settings.Resources.Kinds, []string{"routes", "services"}) || settings.Resources.Interval != 5*time.Minute {
		t.Fatalf("%+v, %v", settings.Resources, err)
	}
	environment["COLLECTOR_RESOURCES_KINDS"], environment["COLLECTOR_RESOURCES_INTERVAL"] = "all", "3600s"
	if settings, err = loadMap(environment); err != nil || len(settings.Resources.Kinds) != 17 || settings.Resources.Interval != time.Hour {
		t.Fatalf("%+v, %v", settings.Resources, err)
	}
	for _, testCase := range []struct{ kinds, interval, want string }{
		{"secrets", "300s", "COLLECTOR_RESOURCES_KINDS"},
		{" , ", "300s", "COLLECTOR_RESOURCES_KINDS"},
		{"all", "59s", "COLLECTOR_RESOURCES_INTERVAL"},
		{"all", "3601s", "COLLECTOR_RESOURCES_INTERVAL"},
		{"all", "300", "COLLECTOR_RESOURCES_INTERVAL"},
	} {
		environment["COLLECTOR_RESOURCES_KINDS"], environment["COLLECTOR_RESOURCES_INTERVAL"] = testCase.kinds, testCase.interval
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%q every %q: %v", testCase.kinds, testCase.interval, err)
		}
	}
}

func TestVolumeUsageSettings(t *testing.T) {
	const urlName, caName = "COLLECTOR_RESOURCES_VOLUME_USAGE_URL", "COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE"
	load := func(changes ...string) (Settings, error) {
		environment := restEnvironment()
		environment["COLLECTOR_RESOURCES_ENABLED"] = "true"
		for i := 0; i < len(changes); i += 2 {
			environment[changes[i]] = changes[i+1]
		}
		return loadMap(environment)
	}
	settings, err := load(urlName, "https://thanos.example:9092/")
	if err != nil || settings.Resources.VolumeUsageURL != "https://thanos.example:9092" || settings.Resources.VolumeUsageCAPath != defaultServiceCAPath {
		t.Fatalf("%+v, %v", settings, err)
	}
	for _, testCase := range []struct {
		want    string
		changes []string
	}{
		{"https", []string{urlName, "http://thanos.example"}},
		{"credentials", []string{urlName, "https://user:hunter2@thanos.example"}},
		{"persistentvolumeclaims", []string{urlName, "https://thanos.example", "COLLECTOR_RESOURCES_KINDS", "routes"}},
		{"no effect", []string{caName, "/ca.crt"}},
		{"COLLECTOR_RESOURCES_ENABLED=true", []string{urlName, "https://thanos.example", "COLLECTOR_RESOURCES_ENABLED", "false"}},
	} {
		if _, err := load(testCase.changes...); err == nil || !strings.Contains(err.Error(), testCase.want) || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%v gave %v", testCase.changes, err)
		}
	}
}

func TestLegacyNamesAreRefusedInTableOrder(t *testing.T) {
	environment := restEnvironment()
	for _, item := range legacyNames {
		environment[item.old] = "secret-value"
	}
	_, err := loadMap(environment)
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
	environment := restEnvironment()
	environment["COLLECTOR_EXPORT_LOGS_URL"] = "https://user:hunter2@loki.example/v1/logs"
	_, err := loadMap(environment)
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
	for _, testCase := range cases {
		environment := restEnvironment()
		environment[testCase.name] = testCase.value
		if strings.Contains(testCase.name, "LOGS_") {
			environment["COLLECTOR_LOGS_ENABLED"] = "true"
			environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		}
		if strings.Contains(testCase.name, "RESOURCES_") {
			environment["COLLECTOR_RESOURCES_ENABLED"] = "true"
		}
		_, err := loadMap(environment)
		if err == nil || !strings.Contains(err.Error(), testCase.name) || !strings.Contains(err.Error(), "example") {
			t.Errorf("%s=%q: %v", testCase.name, testCase.value, err)
		}
	}
	for _, testCase := range []struct{ name, value string }{{"COLLECTOR_METRICS_INTERVAL", "15s"}, {"COLLECTOR_METRICS_INTERVAL", "5m"}, {"COLLECTOR_DELIVERY_MAX_AGE", "1m"}, {"COLLECTOR_DELIVERY_MAX_AGE", "24h"}, {"COLLECTOR_LOGS_MAX_SIZE", "256KB"}, {"COLLECTOR_LOGS_MAX_SIZE", "64MB"}} {
		environment := restEnvironment()
		environment[testCase.name] = testCase.value
		if strings.Contains(testCase.name, "LOGS_") {
			environment["COLLECTOR_LOGS_ENABLED"] = "true"
			environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		}
		if _, err := loadMap(environment); err != nil {
			t.Errorf("boundary %s=%s: %v", testCase.name, testCase.value, err)
		}
	}
}

func TestIntegerBounds(t *testing.T) {
	for _, testCase := range []struct {
		name, value string
	}{
		{"COLLECTOR_METRICS_MAX_OBJECTS", "0"}, {"COLLECTOR_METRICS_MAX_OBJECTS", "100001"},
		{"COLLECTOR_DELIVERY_BATCH_SIZE", "0"}, {"COLLECTOR_DELIVERY_BATCH_SIZE", "10001"},
		{"COLLECTOR_TRACES_PORT", "1023"}, {"COLLECTOR_TRACES_PORT", "65536"},
	} {
		environment := restEnvironment()
		environment[testCase.name] = testCase.value
		if strings.Contains(testCase.name, "TRACES_") {
			environment["COLLECTOR_TRACES_ENABLED"] = "true"
			environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central"
		}
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), testCase.name) {
			t.Errorf("%s=%s: %v", testCase.name, testCase.value, err)
		}
	}
	tooMany := make([]string, 1001)
	for index := range tooMany {
		tooMany[index] = "n" + strconv.Itoa(index)
	}
	environment := restEnvironment()
	environment["COLLECTOR_KUBERNETES_NAMESPACES"] = strings.Join(tooMany, ",")
	if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), "COLLECTOR_KUBERNETES_NAMESPACES") {
		t.Errorf("namespace limit: %v", err)
	}
}

func TestSwitchesAndNamespaceDefaults(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_LOGS_ENABLED"] = "true"
	environment["COLLECTOR_TRACES_ENABLED"] = "true"
	environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://logs"
	settings, err := loadMap(environment)
	if err != nil || !slices.Equal(settings.Logs.Namespaces, settings.Namespaces) || !slices.Equal(settings.Traces.Namespaces, settings.Namespaces) {
		t.Fatalf("all monitored namespaces: %+v %v", settings, err)
	}
	for _, name := range []string{"COLLECTOR_LOGS_ENABLED", "COLLECTOR_TRACES_ENABLED", "COLLECTOR_RESOURCES_ENABLED"} {
		environment := restEnvironment()
		environment[name] = "maybe"
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("switch %s: %v", name, err)
		}
	}
	for _, name := range []string{"COLLECTOR_LOGS_NAMESPACES", "COLLECTOR_LOGS_MAX_SIZE", "COLLECTOR_TRACES_NAMESPACES", "COLLECTOR_TRACES_PORT", "COLLECTOR_RESOURCES_KINDS", "COLLECTOR_RESOURCES_INTERVAL"} {
		environment := restEnvironment()
		environment[name] = "shop"
		if _, err := loadMap(environment); err == nil || !strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "ENABLED") {
			t.Errorf("off switch %s: %v", name, err)
		}
	}
}

func TestSecurityUnknownNamesFailWithoutValues(t *testing.T) {
	environment := restEnvironment()
	environment["COLLECTOR_UNKNOWN\n_NAME"] = "must-not-show"
	for i := 0; i < 25; i++ {
		environment["COLLECTOR_UNKNOWN_"+string(rune('A'+i))] = "secret"
	}
	_, err := loadMap(environment)
	if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "\n") {
		t.Fatalf("error: %v", err)
	}
}

func TestServiceLinkNamesAreIgnored(t *testing.T) {
	environment := restEnvironment()
	for _, name := range []string{"COLLECTOR_SERVICE_HOST", "COLLECTOR_SERVICE_PORT", "COLLECTOR_SERVICE_PORT_4318_TCP", "COLLECTOR_PORT", "COLLECTOR_PORT_4318_TCP"} {
		environment[name] = "cluster-value"
	}
	if _, err := loadMap(environment); err != nil {
		t.Fatal(err)
	}
}

// The documentation and the code must name the same settings.
func TestEverySettingIsDocumented(t *testing.T) {
	readme, err := os.ReadFile("../../docs/README.md")
	if err != nil {
		t.Fatal(err)
	}
	operatorReadme, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	for name := range knownNames {
		if !strings.Contains(string(readme), "| `"+name+"` | `"+property(name)) {
			t.Errorf("%s has no line in the settings tables", name)
		}
		if !strings.Contains(string(operatorReadme), "| `"+name+"` | `"+property(name)) {
			t.Errorf("%s has no line in README.md settings tables", name)
		}
	}
	for _, item := range legacyNames {
		if !knownNames[item.new] || knownNames[item.old] {
			t.Errorf("%s -> %s", item.old, item.new)
		}
		if !strings.Contains(string(operatorReadme), "| `"+item.old+"` | `"+item.new+"` |") {
			t.Errorf("%s -> %s has no line in README.md", item.old, item.new)
		}
	}
}

// property is the start of the Spring style name: COLLECTOR_LOGS_MAX_SIZE is logs.max-size.
func property(name string) string {
	group, _, _ := strings.Cut(strings.TrimPrefix(name, "COLLECTOR_"), "_")
	return strings.ToLower(group) + "."
}

func standaloneEnvironment() map[string]string {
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
		{"logs need their export URL", func(environment map[string]string) { environment["COLLECTOR_LOGS_ENABLED"] = "true" },
			func(environment map[string]string) {
				environment["COLLECTOR_LOGS_ENABLED"] = "true"
				environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
			}, "COLLECTOR_LOGS_ENABLED"},
		{"traces need their export URL", func(environment map[string]string) { environment["COLLECTOR_TRACES_ENABLED"] = "true" },
			func(environment map[string]string) {
				environment["COLLECTOR_TRACES_ENABLED"] = "true"
				environment["COLLECTOR_TRACES_EXPORT_URL"] = "https://tempo.example/v1/traces"
			}, "COLLECTOR_TRACES_ENABLED"},
		{"central OTLP URL is refused", func(environment map[string]string) { environment["COLLECTOR_CENTRAL_OTLP_URL"] = "https://central" },
			func(environment map[string]string) {}, "COLLECTOR_CENTRAL_OTLP_URL"},
		{"central OTLP token is refused", func(environment map[string]string) { environment["COLLECTOR_CENTRAL_OTLP_TOKEN_FILE"] = "/token" },
			func(environment map[string]string) {}, "COLLECTOR_CENTRAL_OTLP_TOKEN_FILE"},
		{"central token is refused", func(environment map[string]string) { environment["COLLECTOR_CENTRAL_TOKEN_FILE"] = "/token" },
			func(environment map[string]string) {}, "COLLECTOR_CENTRAL_TOKEN_FILE"},
		{"resources are refused", func(environment map[string]string) { environment["COLLECTOR_RESOURCES_ENABLED"] = "true" },
			func(environment map[string]string) {}, "COLLECTOR_RESOURCES_ENABLED"},
		{"delivery batch size is refused", func(environment map[string]string) { environment["COLLECTOR_DELIVERY_BATCH_SIZE"] = "10" },
			func(environment map[string]string) {}, "COLLECTOR_DELIVERY_BATCH_SIZE"},
		{"delivery max age is refused", func(environment map[string]string) { environment["COLLECTOR_DELIVERY_MAX_AGE"] = "1m" },
			func(environment map[string]string) {}, "COLLECTOR_DELIVERY_MAX_AGE"},
		{"metrics export is refused when metrics are off", func(environment map[string]string) {
			environment["COLLECTOR_METRICS_ENABLED"] = "false"
		}, func(environment map[string]string) {
			environment["COLLECTOR_METRICS_ENABLED"] = "false"
			delete(environment, "COLLECTOR_METRICS_EXPORT_URL")
			environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
			environment["COLLECTOR_LOGS_ENABLED"] = "true"
		}, "COLLECTOR_METRICS_EXPORT_URL"},
		{"written metrics need their export URL", func(environment map[string]string) {
			delete(environment, "COLLECTOR_METRICS_EXPORT_URL")
			environment["COLLECTOR_METRICS_ENABLED"] = "true"
		}, func(environment map[string]string) {}, "COLLECTOR_METRICS_ENABLED"},
		{"unwritten metrics are off without a destination", func(environment map[string]string) {
			delete(environment, "COLLECTOR_METRICS_EXPORT_URL")
		}, func(environment map[string]string) {
			delete(environment, "COLLECTOR_METRICS_EXPORT_URL")
			environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
			environment["COLLECTOR_LOGS_ENABLED"] = "true"
		}, "REST, Kafka or an export URL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := standaloneEnvironment()
			tc.bad(bad)
			if _, err := loadMap(bad); err == nil || !strings.Contains(err.Error(), tc.message) || strings.Contains(err.Error(), "https://") {
				t.Fatalf("bad neighbour: %v", err)
			}
			good := standaloneEnvironment()
			tc.accept(good)
			if _, err := loadMap(good); err != nil {
				t.Fatalf("accepted neighbour: %v", err)
			}
		})
	}
}

func TestMetricsSwitchEffectiveValue(t *testing.T) {
	logsOnly := func() map[string]string {
		environment := standaloneEnvironment()
		delete(environment, "COLLECTOR_METRICS_EXPORT_URL")
		environment["COLLECTOR_LOGS_ENABLED"] = "true"
		environment["COLLECTOR_LOGS_EXPORT_URL"] = "https://loki.example/v1/logs"
		return environment
	}
	for name, tc := range map[string]struct {
		environment map[string]string
		value       string
		wanted      bool
	}{
		"alone with a URL, not written":   {standaloneEnvironment(), "", true},
		"alone with a URL, true":          {standaloneEnvironment(), "true", true},
		"alone without a URL, unwritten":  {logsOnly(), "", false},
		"alone without a URL, false":      {logsOnly(), "false", false},
		"central over Kafka, not written": {kafkaEnvironment(), "", true},
		"central over Kafka, false":       {kafkaEnvironment(), "false", false},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.value != "" {
				tc.environment["COLLECTOR_METRICS_ENABLED"] = tc.value
			}
			settings, err := loadMap(tc.environment)
			if err != nil || settings.MetricsEnabled != tc.wanted {
				t.Fatalf("enabled=%v err=%v", settings.MetricsEnabled, err)
			}
		})
	}
}

func TestStandaloneErrorsDoNotContainURLCredentials(t *testing.T) {
	environment := standaloneEnvironment()
	environment["COLLECTOR_METRICS_EXPORT_URL"] = "https://user:hunter2@mimir.example/metrics"
	if _, err := loadMap(environment); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("got %v", err)
	}
}
