package kube

import (
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// readUsage asks a server for the usage of the claim shop/data.
func readUsage(t *testing.T, handler http.HandlerFunc) *Resources {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	tokenPath, caPath := filepath.Join(dir, "token"), filepath.Join(dir, "ca")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	for path, content := range map[string][]byte{tokenPath: []byte("secret-token\n"), caPath: certificate} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	client := &Client{tokenPath: tokenPath}
	if err := client.ReadVolumeUsage(server.URL, caPath); err != nil {
		t.Fatal(err)
	}
	state := &Resources{VolumeUsage: map[ObjectKey]VolumeUsage{}, Claims: []Claim{
		{ResourceMeta: ResourceMeta{Name: "data", Namespace: "shop"}},
	}}
	client.volumeUsage.read(t.Context(), state)
	return state
}

func sample(metric, claim, value string) string {
	return fmt.Sprintf(`{"metric":{"__name__":"kubelet_volume_stats_%s","persistentvolumeclaim":%q},"value":[1.5,%q]}`,
		metric, claim, value)
}

func vector(samples ...string) string {
	return `{"status":"success","data":{"resultType":"vector","result":[` + strings.Join(samples, ",") + `]}}`
}

func TestVolumeUsageOfListedClaims(t *testing.T) {
	state := readUsage(t, func(writer http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		if request.URL.Path != "/api/v1/query" || query.Get("namespace") != "shop" ||
			!strings.Contains(query.Get("query"), `namespace="shop"`) || request.Header.Get("Authorization") != "Bearer secret-token" {
			t.Errorf("asked %s", request.URL)
		}
		_, _ = fmt.Fprint(writer, vector(
			sample("used_bytes", "data", "8.5e9"), sample("capacity_bytes", "data", "1e10"),
			sample("inodes_used", "data", "1"), sample("inodes", "data", "4"),
			sample("used_bytes", "other", "1"), sample("capacity_bytes", "other", "1"),
		))
	})
	want := VolumeUsage{Space: 85, Inodes: 25}
	if len(state.VolumeUsage) != 1 || state.VolumeUsage[ObjectKey{"shop", "data"}] != want || len(state.Failures) != 0 {
		t.Errorf("%+v, %v", state.VolumeUsage, state.Failures)
	}
}

func TestSecurityHostileVolumeNumbersAreIgnored(t *testing.T) {
	for _, testCase := range []struct{ used, capacity string }{
		{"NaN", "10"}, {"+Inf", "10"}, {"-1", "10"}, {"1", "0"}, {"1", "NaN"}, {"1", "-10"}, {"text", "10"}, {"", "10"},
	} {
		state := readUsage(t, func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(writer, vector(sample("used_bytes", "data", testCase.used), sample("capacity_bytes", "data", testCase.capacity)))
		})
		if len(state.VolumeUsage) != 0 || len(state.Failures) != 0 {
			t.Errorf("%s of %s gave %+v, %v", testCase.used, testCase.capacity, state.VolumeUsage, state.Failures)
		}
	}
}

func TestSecurityAVolumeAnswerFailsWithAFixedReason(t *testing.T) {
	for want, handler := range map[string]http.HandlerFunc{
		"http_403": func(writer http.ResponseWriter, _ *http.Request) {
			http.Error(writer, "SENTINEL", http.StatusForbidden)
		},
		"http_302": func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path == "/stolen" {
				t.Error("the redirect was followed with the token")
			}
			http.Redirect(writer, request, "/stolen", http.StatusFound)
		},
		"answer_too_large": func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(writer, vector(sample("inodes", strings.Repeat("x", maxUsageBytes), "1")))
		},
		"invalid_answer": func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = fmt.Fprint(writer, `{"status":"error","error":"SENTINEL"}`)
		},
	} {
		state := readUsage(t, handler)
		if !slices.Equal(state.Failures, []ReadFailure{{"volume_usage", "shop", want}}) || len(state.VolumeUsage) != 0 {
			t.Errorf("%s: %v, %+v", want, state.Failures, state.VolumeUsage)
		}
	}
	for _, body := range []string{"", "<html>", `{"status":"success","data":{"resultType":"matrix","result":[]}}`} {
		if _, reason := parseUsage([]byte(body)); reason != "invalid_answer" {
			t.Errorf("%q gave %q", body, reason)
		}
	}
}

func TestVolumeUsageNeedsItsCAAndToken(t *testing.T) {
	client := &Client{tokenPath: filepath.Join(t.TempDir(), "none")}
	if err := client.ReadVolumeUsage("https://x", client.tokenPath); err == nil ||
		!strings.Contains(err.Error(), "COLLECTOR_RESOURCES_VOLUME_USAGE_CA_FILE") {
		t.Errorf("%v", err)
	}
	reader := &usageReader{tokenPath: client.tokenPath}
	if _, reason := reader.query(t.Context(), "shop"); reason != "token_unreadable" {
		t.Error(reason)
	}
}
