package kube

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

var everyKind = []string{
	"persistentvolumeclaims", "ingresses", "routes", "services", "deployments", "statefulsets",
	"daemonsets", "horizontalpodautoscalers", "cronjobs", "resourcequotas", "jobs", "poddisruptionbudgets",
	"deploymentconfigs", "builds", "imagestreams", "certificates", "httproutes",
}

func readResources(t *testing.T, client *Client, kinds ...string) *Resources {
	t.Helper()
	state, err := client.ReadResources(t.Context(), kinds)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestReadResourcesOfEveryKind(t *testing.T) {
	client, _ := newTestClient(t, 100, answerByPath())
	state := readResources(t, client, everyKind...)
	// One object for each kind in each of the two namespaces.
	if len(state.Claims) != 2 || len(state.Ingresses) != 2 || len(state.Routes) != 2 || len(state.Services) != 2 ||
		len(state.Workloads) != 8 || len(state.Autoscalers) != 2 || len(state.CronJobs) != 2 || len(state.Quotas) != 2 {
		t.Errorf("%+v", state)
	}
	if len(state.Jobs) != 2 || len(state.Budgets) != 2 || len(state.ImageStreams) != 2 || len(state.Certificates) != 2 ||
		len(state.HTTPRoutes) != 2 || len(state.LastBuilds) != 0 {
		t.Errorf("%+v", state)
	}
	if !state.ReportServices || len(state.Failures) != 0 || state.Skipped != 0 {
		t.Errorf("services %v, failures %v, skipped %d", state.ReportServices, state.Failures, state.Skipped)
	}
	if kind := state.Workloads[7].Kind; kind != "deploymentconfigs" {
		t.Errorf("the kind is %q", kind)
	}
}

func TestServicesAreReadForAnIngressWithoutBeingReported(t *testing.T) {
	client, _ := newTestClient(t, 100, answerByPath())
	state := readResources(t, client, "ingresses")
	if len(state.Services) != 2 || state.ReportServices || !state.EndpointsIn["shop"] {
		t.Errorf("%+v", state)
	}
	if state = readResources(t, client, "cronjobs"); len(state.Services) != 0 {
		t.Error("the services were read for nothing")
	}
}

func TestOneFailureLeavesOutOnlyThatKindAndNamespace(t *testing.T) {
	ok := answerByPath()
	client, _ := newTestClient(t, 100, func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case strings.HasSuffix(request.URL.Path, "/shop/cronjobs"):
			http.Error(writer, "SENTINEL", http.StatusForbidden)
		case strings.HasSuffix(request.URL.Path, "/pay/endpointslices"):
			http.Error(writer, "SENTINEL", http.StatusInternalServerError)
		case strings.HasSuffix(request.URL.Path, "/routes"):
			http.Error(writer, "SENTINEL", http.StatusNotFound) // not OpenShift
		default:
			ok(writer, request)
		}
	})
	state := readResources(t, client, everyKind...)
	want := []ReadFailure{{"cronjobs", "shop", "http_403"}, {"endpointslices", "pay", "http_500"}}
	if !slices.Equal(state.Failures, want) {
		t.Errorf("got %v, want %v", state.Failures, want)
	}
	if len(state.CronJobs) != 1 || state.CronJobs[0].Namespace != "pay" || len(state.Claims) != 2 || len(state.Routes) != 0 {
		t.Errorf("%+v", state)
	}
	if !state.EndpointsIn["shop"] || state.EndpointsIn["pay"] {
		t.Errorf("endpoints read in %v", state.EndpointsIn)
	}
}

func TestReadResourcesStopsWithTheContext(t *testing.T) {
	started := make(chan struct{}, 100)
	client, _ := newTestClient(t, 100, func(_ http.ResponseWriter, request *http.Request) {
		started <- struct{}{}
		select {
		case <-request.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	cycleContext, cancel := context.WithCancel(t.Context())
	go func() {
		select {
		case <-started:
			cancel()
		case <-time.After(5 * time.Second):
			cancel()
		}
	}()
	begin := time.Now()
	if state, err := client.ReadResources(cycleContext, everyKind); err == nil || state != nil {
		t.Errorf("an interrupted read gave %v, %v", state, err)
	}
	if time.Since(begin) > 5*time.Second {
		t.Error("the read did not stop")
	}
}

func TestSecurityHostileResourcesAreSkippedAndCapped(t *testing.T) {
	client, _ := newTestClient(t, 3, func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "/pay/") {
			_, _ = fmt.Fprint(writer, `{"items":[]}`)
			return
		}
		_, _ = fmt.Fprint(writer, `{"items":[
			{"metadata":{"name":"<script>","namespace":"shop"}},
			{"metadata":{"name":"stolen","namespace":"other"}},
			{"metadata":{"name":"bad","namespace":"shop"},"spec":"text"},
			{"metadata":{"name":"one","namespace":"shop"}},
			{"metadata":{"name":"two","namespace":"shop"}}]}`)
	})
	// The cap is for all the kinds together.
	state := readResources(t, client, "persistentvolumeclaims", "deployments")
	if len(state.Claims) != 2 || len(state.Workloads) != 1 || state.Skipped != 7 {
		t.Errorf("%d claims, %d workloads, %d skipped", len(state.Claims), len(state.Workloads), state.Skipped)
	}
	// What was left out may be the Service that an ingress names, so nothing can be said about it.
	if state = readResources(t, client, "services"); state.ServicesIn["shop"] || !state.ServicesIn["pay"] {
		t.Errorf("services complete in %v", state.ServicesIn)
	}
}

func TestReadyEndpointsCountByNamespace(t *testing.T) {
	client, _ := newTestClient(t, 100, func(writer http.ResponseWriter, request *http.Request) {
		if !strings.HasSuffix(request.URL.Path, "/shop/endpointslices") {
			_, _ = fmt.Fprint(writer, `{"items":[]}`)
			return
		}
		_, _ = fmt.Fprint(writer, `{"items":[{"metadata":{"name":"api-1","namespace":"shop",
			"labels":{"kubernetes.io/service-name":"api"}},
			"endpoints":[{"conditions":{"ready":true}},{"conditions":{}},{"conditions":{"ready":false}}]}]}`)
	})
	state := readResources(t, client, "services")
	if got := state.ReadyEndpoints[ObjectKey{"shop", "api"}]; got != 2 {
		t.Errorf("%d ready endpoints, want 2: no condition means ready", got)
	}
	if got := state.ReadyEndpoints[ObjectKey{"pay", "api"}]; got != 0 {
		t.Errorf("the same name in another namespace has %d", got)
	}
}

// answerShop gives items to the namespace shop and nothing to the others.
func answerShop(items string) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		if !strings.Contains(request.URL.Path, "/shop/") {
			_, _ = fmt.Fprint(writer, `{"items":[]}`)
			return
		}
		_, _ = fmt.Fprintf(writer, `{"items":[%s]}`, items)
	}
}

func TestJobsOfACronJobAreLeftOut(t *testing.T) {
	client, _ := newTestClient(t, 100, answerShop(`
		{"metadata":{"name":"nightly-1","namespace":"shop","ownerReferences":[{"kind":"CronJob","name":"nightly"}]}},
		{"metadata":{"name":"import","namespace":"shop","ownerReferences":[{"kind":"Application","name":"shop"}]}}`))
	if state := readResources(t, client, "jobs"); len(state.Jobs) != 1 || state.Jobs[0].Name != "import" {
		t.Errorf("%+v", state.Jobs)
	}
}

func TestTheNewestFinishedBuildOfEachConfigIsKept(t *testing.T) {
	build := func(name, config, finished string) string {
		return fmt.Sprintf(`{"metadata":{"name":%q,"namespace":"shop","ownerReferences":[{"kind":"Other","name":"no"},
			{"kind":"BuildConfig","name":%q}]},"status":{"phase":"Failed","completionTimestamp":%s}}`, name, config, finished)
	}
	builds := []string{
		build("api-1", "api", `"2026-01-01T00:00:00Z"`),
		build("api-2", "api", `"2026-01-03T00:00:00Z"`),
		build("api-3", "api", `"2026-01-03T00:00:00Z"`), // equal times: the last name
		build("api-4", "api", `null`),                   // still running
		build("web-1", "web", `"2026-01-01T00:00:00Z"`),
		build("bad-1", "<script>", `"2026-01-01T00:00:00Z"`),
		`{"metadata":{"name":"loose","namespace":"shop"},"status":{"phase":"Failed","completionTimestamp":"2026-01-09T00:00:00Z"}}`,
	}
	for range 2 {
		client, _ := newTestClient(t, 100, answerShop(strings.Join(builds, ",")))
		last := readResources(t, client, "builds").LastBuilds
		if len(last) != 2 || last[ObjectKey{"shop", "api"}].Name != "api-3" || last[ObjectKey{"shop", "web"}].Name != "web-1" {
			t.Errorf("%+v", last)
		}
		slices.Reverse(builds)
	}
}

func TestSecurityInvalidResourceTimeSkipsOnlyOneItem(t *testing.T) {
	fake := newCluster()
	fake.set("shop/jobs", `{"items":[{"metadata":{"name":"bad","namespace":"shop","creationTimestamp":"invalid"}},`+
		`{"metadata":{"name":"good","namespace":"shop"}}]}`)
	client, _ := newTestClient(t, 10, fake.handler(t))
	state, err := client.ReadResources(t.Context(), []string{"jobs"})
	if err != nil || len(state.Jobs) != 1 || state.Jobs[0].Name != "good" || state.Skipped != 1 || len(state.Failures) != 0 {
		t.Fatalf("%+v, %v", state, err)
	}
}
