package kube

import (
	"encoding/pem"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseQuantity(t *testing.T) {
	for raw, want := range map[string]float64{
		"512M": 512e6, "128Mi": 128 << 20, "1Gi": 1 << 30, "1Pi": 1 << 50, "250m": 0.25,
		"1524504n": 0.001524504, "1500u": 0.0015, "129e6": 129e6, "1E3": 1000, "1E": 1e18,
		"0.5": 0.5, ".5": 0.5, "5.": 5, "0": 0, "128974848000m": 128974848,
	} {
		got, err := ParseQuantity(raw)
		if err != nil || math.Abs(got-want) > want*1e-9 {
			t.Errorf("%s: got %v, %v; want %v", raw, got, err, want)
		}
	}
}

func TestSecurityParseQuantityRefusesMalformedValues(t *testing.T) {
	for _, raw := range []string{"nan", "inf", "-1", "+1", "1x", "", ".", strings.Repeat("1", 200), "1e999", "1 Gi", "0x10", "1_0"} {
		if got, err := ParseQuantity(raw); err == nil {
			t.Errorf("%q was read as %v", raw, got)
		}
	}
}

func TestWorkload(t *testing.T) {
	owned := func(name, kind, owner, uniqueIdentifier string) Metadata {
		return Metadata{Name: name, OwnerReferences: []Owner{{Kind: kind, Name: owner, UID: uniqueIdentifier}}}
	}
	owners := Controllers{
		"rs":   owned("pay-7d9", "Deployment", "pay", "dep"),
		"job":  owned("nightly-1", "CronJob", "nightly", "cron"),
		"lone": {Name: "once"},
		"loop": owned("loop", "ReplicaSet", "loop", "loop"),
	}
	deploymentConfig := Metadata{Name: "p"}
	deploymentConfig.Annotations.DeploymentConfig = "legacy"
	for _, test := range []struct {
		name, kind, wantKind, wantName string
		pod                            Metadata
	}{
		{"Deployment", "ReplicaSet", "Deployment", "pay", owned("p", "ReplicaSet", "pay-7d9", "rs")},
		{"CronJob", "Job", "CronJob", "nightly", owned("p", "Job", "nightly-1", "job")},
		{"Job", "Job", "Job", "once", owned("p", "Job", "once", "lone")},
		{"StatefulSet", "StatefulSet", "StatefulSet", "db", owned("p", "StatefulSet", "db", "sts")},
		{"DaemonSet", "DaemonSet", "DaemonSet", "daemon", owned("p", "DaemonSet", "daemon", "ds")},
		{"DeploymentConfig", "Pod", "DeploymentConfig", "legacy", deploymentConfig},
		{"bare pod", "Pod", "Pod", "orphan", Metadata{Name: "orphan"}},
		{"unknown", "ReplicaSet", "ReplicaSet", "unknown", owned("p", "ReplicaSet", "unknown", "not-listed")},
		{"cycle", "ReplicaSet", "ReplicaSet", "loop", owned("p", "ReplicaSet", "loop", "loop")},
	} {
		kind, name := owners.Owner(test.pod)
		if kind != test.wantKind || name != test.wantName {
			t.Errorf("%s: got %s/%s, want %s/%s", test.name, kind, name, test.wantKind, test.wantName)
		}
	}
	two := Metadata{Name: "p", OwnerReferences: []Owner{{Kind: "X", Name: "a"}, {Kind: "DaemonSet", Name: "b", Controller: true}}}
	if got := owners.Workload(two); got != "b" {
		t.Errorf("the controller is %s, want b", got)
	}
}

// newTestClient talks TLS to handler, trusting its certificate through a CA file as in a cluster.
func newTestClient(t *testing.T, maxItems int, handler http.HandlerFunc) (*Client, string) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	dir := t.TempDir()
	token, certificateAuthority := filepath.Join(dir, "token"), filepath.Join(dir, "ca.crt")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	for path, content := range map[string][]byte{token: []byte("first\n"), certificateAuthority: certificate} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	client, err := NewClient(server.URL, token, certificateAuthority, []string{"shop", "pay"}, maxItems)
	if err != nil {
		t.Fatal(err)
	}
	return client, token
}

func readPods(t *testing.T, client *Client) ([]Pod, int, error) {
	t.Helper()
	client.skipped = 0
	pods, _, err := list(t.Context(), client, "/api/v1", "pods", client.namespaces,
		func(p *Pod) *Metadata { return &p.Metadata })
	return pods, client.skipped, err
}

// answerByPath answers 403 for the paths that hold one of the fragments, and one object elsewhere.
func answerByPath(forbidden ...string) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		for _, fragment := range forbidden {
			if strings.Contains(request.URL.Path, fragment) {
				http.Error(writer, "SENTINEL", http.StatusForbidden)
				return
			}
		}
		_, _ = fmt.Fprintf(writer, `{"items":[{"metadata":{"name":"one","namespace":%q}}]}`, strings.Split(
			strings.SplitN(request.URL.Path, "/namespaces/", 2)[1], "/")[0])
	}
}

func TestReadSkipsTheNamespacesWithoutPermission(t *testing.T) {
	for _, testCase := range []struct {
		forbidden        []string
		pods, metrics    int
		events, skippedN int
	}{
		{nil, 2, 2, 2, 0},
		{[]string{"/shop/"}, 1, 1, 1, 1},
		{[]string{"/shop/replicasets"}, 1, 1, 1, 1}, // a pod without its owner would be misnamed
		{[]string{"/shop/jobs"}, 1, 1, 1, 1},
		{[]string{"metrics.k8s.io/v1beta1/namespaces/shop/"}, 2, 1, 2, 0},
		{[]string{"/shop/events"}, 2, 2, 1, 0},
	} {
		client, _ := newTestClient(t, 10, answerByPath(testCase.forbidden...))
		state, err := client.Read(t.Context())
		if err != nil {
			t.Fatalf("%v: %v", testCase.forbidden, err)
		}
		if len(state.Pods) != testCase.pods || len(state.MetricsIn) != testCase.metrics || len(state.Events) != testCase.events ||
			len(state.Forbidden) != testCase.skippedN {
			t.Errorf("%v: got %+v", testCase.forbidden, state)
		}
	}
}

func TestMetricsCanBeDisabledWithoutRequestingMetricsServer(t *testing.T) {
	metricsRequests := 0
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "metrics.k8s.io") {
			metricsRequests++
		}
		_, _ = writer.Write([]byte(`{"items":[]}`))
	})
	client.AllowMetrics(false)
	if _, err := client.Read(t.Context()); err != nil {
		t.Fatal(err)
	}
	if metricsRequests != 0 {
		t.Fatalf("metrics-server requests while off: %d", metricsRequests)
	}
	client.AllowMetrics(true)
	if _, err := client.Read(t.Context()); err != nil {
		t.Fatal(err)
	}
	if metricsRequests != 2 {
		t.Fatalf("metrics-server requests while on: %d", metricsRequests)
	}
}

func TestReadFailsWithoutAnyPermission(t *testing.T) {
	for _, forbidden := range [][]string{{"/pods"}, {"/shop/pods", "/pay/jobs"}} {
		client, _ := newTestClient(t, 10, answerByPath(forbidden...))
		if _, err := client.Read(t.Context()); err == nil || err.Error() != "kubernetes pods: http_403" {
			t.Errorf("%v: got %v", forbidden, err)
		}
	}
}

func TestLogsAreReadOnlyWhereAllowed(t *testing.T) {
	var asked string
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		asked = request.URL.String()
		_, _ = writer.Write([]byte("line"))
	})
	request := LogRequest{
		Namespace: "shop", Pod: "pay-1", Container: "app", Previous: true, MaxBytes: 10,
		Since: time.Date(2026, 12, 13, 10, 0, 0, 5, time.UTC),
	}
	if _, err := client.Logs(t.Context(), request); err == nil || asked != "" {
		t.Fatalf("a log was read without AllowLogs: %v %s", err, asked)
	}
	client.AllowLogs([]string{"shop"})
	body, err := client.Logs(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = body.Close() }()
	want := "/api/v1/namespaces/shop/pods/pay-1/log?container=app&limitBytes=10&previous=true" +
		"&sinceTime=2026-12-13T10%3A00%3A00Z&timestamps=true"
	if asked != want {
		t.Errorf("got %s", asked)
	}
	request.Namespace = "pay"
	if _, err := client.Logs(t.Context(), request); err == nil {
		t.Error("a namespace outside the list was read")
	}
}

func TestListReadsEveryPageOfTheAllowedNamespacesOnly(t *testing.T) {
	var requests []string
	client, _ := newTestClient(t, 100, func(writer http.ResponseWriter, request *http.Request) {
		requests = append(requests, request.Method+" "+request.URL.Path+" "+request.URL.Query().Get("continue"))
		namespace := strings.Split(request.URL.Path, "/")[4]
		next, name := "", "two"
		if request.URL.Query().Get("continue") == "" {
			next, name = "page&2", "one"
		}
		_, _ = fmt.Fprintf(writer, `{"kind":"PodList","items":[{"metadata":{"name":%q,"namespace":%q}}],"metadata":{"continue":%q}}`,
			name, namespace, next)
	})
	pods, _, err := readPods(t, client)
	if err != nil || len(pods) != 4 {
		t.Fatalf("%d pods, %v", len(pods), err)
	}
	want := "GET /api/v1/namespaces/shop/pods |GET /api/v1/namespaces/shop/pods page&2|" +
		"GET /api/v1/namespaces/pay/pods |GET /api/v1/namespaces/pay/pods page&2"
	if got := strings.Join(requests, "|"); got != want {
		t.Errorf("got %s", got)
	}
}

func TestSecurityHostileObjectsAreSkippedOneByOne(t *testing.T) {
	client, _ := newTestClient(t, 2, func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "/pay/") {
			_, _ = writer.Write([]byte(`{"items":null}`))
			return
		}
		_, _ = writer.Write([]byte(`{"items":[
			{"metadata":{"name":"../etc","namespace":"shop"}},
			{"metadata":{"name":"elsewhere","namespace":"kube-system"}},
			{"metadata":{"name":7,"namespace":"shop"}},
			{"metadata":{"name":"a","namespace":"shop"}},
			{"metadata":{"name":"b","namespace":"shop"}},
			{"metadata":{"name":"past-the-cap","namespace":"shop"}}]}`))
	})
	pods, skipped, err := readPods(t, client)
	if err != nil || len(pods) != 2 || pods[0].Metadata.Name != "a" {
		t.Fatalf("%+v, %v", pods, err)
	}
	if skipped != 4 {
		t.Errorf("skipped %d, want 4", skipped)
	}
}

func TestSecurityFailuresNeverCarryClusterText(t *testing.T) {
	answers := map[string]http.HandlerFunc{
		"http_401": func(writer http.ResponseWriter, _ *http.Request) {
			http.Error(writer, "SENTINEL", http.StatusUnauthorized)
		},
		"http_302": func(writer http.ResponseWriter, request *http.Request) { // never followed with the token
			http.Redirect(writer, request, "https://SENTINEL.example/", http.StatusFound)
		},
		"invalid_response": func(writer http.ResponseWriter, _ *http.Request) {
			_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"SENTINEL","namespace":"shop"}}`)) // cut
		},
	}
	for want, handler := range answers {
		client, _ := newTestClient(t, 10, handler)
		_, _, err := readPods(t, client)
		if err == nil || err.Error() != "kubernetes pods: "+want {
			t.Errorf("got %v, want %s", err, want)
		}
	}
	for _, body := range []string{"[]", `"x"`, "", "{\"items\":{}}", "\x00"} {
		client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write([]byte(body)) })
		if _, _, err := readPods(t, client); err == nil {
			t.Errorf("%q was accepted as a list", body)
		}
	}
}

func TestAnUntrustedCertificateIsRefused(t *testing.T) {
	client, _ := newTestClient(t, 10, func(http.ResponseWriter, *http.Request) { t.Error("a request was sent") })
	client.baseURL = strings.Replace(client.baseURL, "127.0.0.1", "localhost", 1) // not in the certificate
	if _, _, err := readPods(t, client); err == nil || !strings.HasSuffix(err.Error(), "certificate_refused") {
		t.Errorf("got %v", err)
	}
}

func TestARotatedTokenIsUsedWithoutARestart(t *testing.T) {
	var tokens []string
	client, token := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		tokens = append(tokens, request.Header.Get("Authorization"))
		_, _ = writer.Write([]byte(`{"items":[]}`))
	})
	client.namespaces = []string{"shop"}
	if _, _, err := readPods(t, client); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readPods(t, client); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(tokens, ","); got != "Bearer first,Bearer second" {
		t.Errorf("got %s", got)
	}
}

func TestMetrics(t *testing.T) {
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		namespace, memory := "shop", "32Mi"
		if strings.Contains(request.URL.Path, "/pay/") {
			namespace, memory = "pay", "64Mi"
		}
		_, _ = fmt.Fprintf(writer, `{"items":[{"metadata":{"name":"db-0","namespace":%q},"containers":[
			{"name":"c","usage":{"memory":%q,"cpu":"5m"}},{"name":"bad","usage":{"memory":"nan","cpu":"1"}}]}]}`,
			namespace, memory)
	})
	usage, answered, err := client.metrics(t.Context(), client.namespaces)
	if err != nil || len(answered) != 2 || len(usage) != 2 {
		t.Fatalf("%v %v %v", usage, answered, err)
	}
	// The same pod name in two namespaces keeps its own usage.
	if usage[ContainerKey{"shop", "db-0", "c"}] != (Usage{MemoryBytes: 32 << 20, CPUMillicores: 5}) ||
		usage[ContainerKey{"pay", "db-0", "c"}] != (Usage{MemoryBytes: 64 << 20, CPUMillicores: 5}) {
		t.Errorf("got %v", usage)
	}
}

func TestMetricsServerMissingIsNotAnError(t *testing.T) {
	for _, status := range []int{404, 405, 500, 503} {
		client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(status) })
		if _, answered, err := client.metrics(t.Context(), client.namespaces); len(answered) > 0 || err != nil {
			t.Errorf("%d: %v, %v", status, answered, err)
		}
	}
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(401) })
	if _, _, err := client.metrics(t.Context(), client.namespaces); err == nil {
		t.Error("401 was hidden as a missing metrics-server")
	}
}

func TestNewClientNamesTheBrokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if _, err := NewClient("https://kube", path, path, nil, 1); err == nil || !strings.Contains(err.Error(), "KUBERNETES_TOKEN_FILE") {
		t.Errorf("got %v", err)
	}
	if err := os.WriteFile(path, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewClient("https://kube", path, path, nil, 1); err == nil || !strings.Contains(err.Error(), "KUBERNETES_CA_FILE") {
		t.Errorf("got %v", err)
	}
}

func TestFailedPagesReleaseTheItemCap(t *testing.T) {
	client, _ := newTestClient(t, 1, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("continue") != "" {
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}
		namespace, next := "pay", ""
		if strings.Contains(request.URL.Path, "/shop/") { // a first page, then a failure
			namespace, next = "shop", "next"
		}
		_, _ = fmt.Fprintf(writer, `{"metadata":{"continue":%q},"items":[{"metadata":{"namespace":%q,"name":"one"},`+
			`"containers":[{"name":"app","usage":{"memory":"1","cpu":"1"}}]}]}`, next, namespace)
	})
	usage, err := client.ReadUsage(t.Context(), client.namespaces)
	if err != nil || len(usage.Usage) != 1 || !usage.Answered["pay"] || usage.Answered["shop"] || usage.Unavailable != 1 {
		t.Errorf("usage %+v, %v", usage, err)
	}
	resources, err := client.ReadResources(t.Context(), []string{"jobs"})
	if err != nil || len(resources.Jobs) != 1 || resources.Jobs[0].Namespace != "pay" {
		t.Errorf("resources %+v, %v", resources, err)
	}
}

func TestSecurityOversizedTypedItemIsSkipped(t *testing.T) {
	expanding := `{"metadata":{"name":"expanding","namespace":"shop"},"containers":[` +
		strings.Repeat(`{"name":"a"},`, maxItemEntries) + `{"name":"a"}]}`
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte(`{"items":[` + expanding + `,{"metadata":{"name":"small","namespace":"shop"},` +
			`"containers":[{"name":"app","usage":{"memory":"1","cpu":"1"}}]}]}`))
	})
	usage, err := client.ReadUsage(t.Context(), []string{"shop"})
	if err != nil || len(usage.Usage) != 1 || usage.Skipped != 1 || !usage.Answered["shop"] {
		t.Errorf("usage %+v, %v", usage, err)
	}
}

func TestWithinItemBoundsCountsStructureOnly(t *testing.T) {
	text := strings.Repeat(`,{[\"`, maxItemEntries) // separators inside a string are text
	cases := map[string]bool{
		`{"a":"` + text + `"}`:                              true,
		`[` + strings.Repeat("1,", maxItemEntries-1) + `1]`: true,
		`[` + strings.Repeat("1,", maxItemEntries) + `1]`:   false,
		`{"a":"` + strings.Repeat("x", maxItemBytes) + `"}`: false,
	}
	for raw, within := range cases {
		if withinItemBounds([]byte(raw)) != within {
			t.Errorf("%d bytes: want %v", len(raw), within)
		}
	}
}
