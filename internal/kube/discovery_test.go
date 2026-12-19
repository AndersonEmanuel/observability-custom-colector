package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

func testOptions() config.Discovery {
	return config.Discovery{
		Mode: config.DiscoveryWatch, UpdateInterval: 20 * time.Millisecond, MaxStreams: 128,
		Timeout: 5 * time.Second, EventBytes: 64 << 10, BufferBytes: 256 << 10, ListConcurrency: 4,
		CacheBytes: 16 << 20, MaxAge: time.Minute, Usage: true, State: true,
	}
}

func podItem(name, namespace, version string) string {
	return fmt.Sprintf(`{"metadata":{"name":%q,"namespace":%q,"uid":"u-%s","resourceVersion":%q},"status":{"phase":"Running"}}`,
		name, namespace, name, version)
}

func emptyList(writer http.ResponseWriter) {
	_, _ = writer.Write([]byte(`{"metadata":{"resourceVersion":"1"},"items":[]}`))
}

// cluster is a fake API server: lists answer from lists, watches from the next stream of watches.
type cluster struct {
	mutex   sync.Mutex
	lists   map[string]string   // resource of the path -> list body
	watches map[string][]string // resource -> streams, each a run of lines
	asked   []string
	status  map[string]int // resource -> HTTP status
}

func newCluster() *cluster {
	return &cluster{lists: map[string]string{}, watches: map[string][]string{}, status: map[string]int{}}
}

func resourceOf(path string) string {
	parts := strings.Split(path, "/")
	return parts[len(parts)-1]
}

func (fake *cluster) handler(t *testing.T) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		resource, namespace := resourceOf(request.URL.Path), strings.Split(strings.SplitN(request.URL.Path, "/namespaces/", 2)[1], "/")[0]
		key := namespace + "/" + resource
		query := request.URL.Query()
		fake.mutex.Lock()
		fake.asked = append(fake.asked, key+" watch="+query.Get("watch")+" rv="+query.Get("resourceVersion"))
		status, list := fake.status[key], fake.lists[key]
		var stream string
		watching := query.Get("watch") == "true"
		if watching && len(fake.watches[key]) > 0 {
			stream = fake.watches[key][0]
			fake.watches[key] = fake.watches[key][1:]
		}
		fake.mutex.Unlock()
		if status != 0 {
			http.Error(writer, "SENTINEL", status)
			return
		}
		if !watching {
			if list == "" {
				emptyList(writer)
				return
			}
			_, _ = writer.Write([]byte(list))
			return
		}
		if query.Get("allowWatchBookmarks") != "true" || query.Get("timeoutSeconds") == "" {
			t.Errorf("watch without bookmarks or timeout: %s", request.URL.RawQuery)
		}
		writer.WriteHeader(http.StatusOK)
		if stream == "" { // nothing more: hold the stream open like a quiet cluster
			<-request.Context().Done()
			return
		}
		_, _ = writer.Write([]byte(stream))
	}
}

func (fake *cluster) requests() []string {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	return append([]string(nil), fake.asked...)
}

func (fake *cluster) set(key, list string, streams ...string) {
	fake.mutex.Lock()
	defer fake.mutex.Unlock()
	fake.lists[key] = list
	fake.watches[key] = append(fake.watches[key], streams...)
}

// runDiscovery runs a discovery until the test ends, and checks that every worker stopped.
func runDiscovery(t *testing.T, discovery *Discovery) chan Snapshot {
	t.Helper()
	published := make(chan Snapshot, 100)
	runContext, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		discovery.Run(runContext, func(state Snapshot) {
			select {
			case published <- state:
			default:
			}
		})
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("discovery workers did not stop")
		}
	})
	return published
}

func waitFor(t *testing.T, published chan Snapshot, check func(Snapshot) bool) Snapshot {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case state := <-published:
			if check(state) {
				return state
			}
		case <-deadline:
			t.Fatal("the expected snapshot was not published")
		}
	}
}

func podNames(state Snapshot) string {
	var names []string
	for _, pod := range state.Pods {
		names = append(names, pod.Metadata.Name)
	}
	return strings.Join(names, ",")
}

func TestDiscoveryListsThenWatchesFromTheResourceVersion(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`,
		`{"type":"ADDED","object":`+podItem("b", "shop", "11")+"}\n"+
			`{"type":"BOOKMARK","object":{"metadata":{"resourceVersion":"12"}}}`+"\n"+
			`{"type":"DELETED","object":`+podItem("a", "shop", "13")+"}\n")
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	registry := selfmetrics.New("test")
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, registry)
	state := waitFor(t, runDiscovery(t, discovery), func(state Snapshot) bool { return podNames(state) == "b" })
	if _, fresh := state.FreshUntil["shop"]; !fresh || len(state.Forbidden) != 0 {
		t.Errorf("freshness %v, forbidden %v", state.FreshUntil, state.Forbidden)
	}
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(strings.Join(fake.requests(), "|"), "shop/pods watch=true rv=13") {
		if time.Now().After(deadline) {
			t.Fatalf("the watch was not resumed from the last version: %v", fake.requests())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(strings.Join(fake.requests(), "|"), "shop/pods watch=true rv=10") {
		t.Errorf("the first watch did not start at the list version: %v", fake.requests())
	}
	if !discovery.Synced() {
		t.Error("not synced")
	}
	var rendered strings.Builder
	_ = registry.Render(&rendered)
	for _, want := range []string{"kubernetes_watch_events_total{type=\"added\"} 1", "kubernetes_watch_events_total{type=\"bookmark\"} 1",
		`kubernetes_requests_total{operation="list",result="success"}`} {
		if !strings.Contains(rendered.String(), want) {
			t.Errorf("self metrics lack %s", want)
		}
	}
}

func TestDiscoveryListsAgainAfterGone(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`,
		`{"type":"ERROR","object":{"kind":"Status","code":410,"reason":"Expired"}}`+"\n")
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, nil)
	runDiscovery(t, discovery)
	deadline := time.Now().Add(10 * time.Second)
	for {
		lists := 0
		for _, request := range fake.requests() {
			if strings.HasPrefix(request, "shop/pods watch= ") {
				lists++
			}
		}
		if lists >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("410 did not cause a new list: %v", fake.requests())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSecurityMalformedWatchEventsAreBoundedAndRecovered(t *testing.T) {
	for name, stream := range map[string]string{
		"not json":      "{not json\n",
		"unknown type":  `{"type":"EXPLODE","object":{}}` + "\n",
		"no version":    `{"type":"ADDED","object":{"metadata":{"name":"b","namespace":"shop"}}}` + "\n",
		"cut event":     `{"type":"ADDED","object":` + podItem("b", "shop", "11"),
		"oversized":     `{"type":"ADDED","object":{"metadata":{"name":"` + strings.Repeat("x", 100<<10) + `"}}}` + "\n",
		"bad status":    `{"type":"ERROR","object":{"code":200}}` + "\n",
		"error w/o obj": `{"type":"ERROR"}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			fake := newCluster()
			fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`, stream)
			client, _ := newTestClient(t, 100, fake.handler(t))
			client.namespaces = []string{"shop"}
			discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, nil)
			input := discovery.sources[0]
			if err := discovery.list(t.Context(), input); err != nil {
				t.Fatal(err)
			}
			_, err := discovery.watch(t.Context(), input)
			failure, ok := err.(*Error)
			if !ok || strings.Contains(failure.Error(), "SENTINEL") || strings.Contains(failure.Error(), "xxxx") {
				t.Fatalf("got %v", err)
			}
			discovery.failure(input, err)
			if input.version != "" || len(input.objects) != 1 {
				t.Errorf("version %q, objects %d: the source must be listed again, keeping its last state", input.version, len(input.objects))
			}
			if discovery.framedBytes.Load() != 0 {
				t.Errorf("%d framed bytes leaked", discovery.framedBytes.Load())
			}
		})
	}
}

func TestSecurityHostileWatchObjectsAreSkippedOneByOne(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`,
		`{"type":"ADDED","object":`+podItem("../etc", "shop", "11")+"}\n"+
			`{"type":"ADDED","object":`+podItem("elsewhere", "kube-system", "12")+"}\n"+
			`{"type":"MODIFIED","object":{"metadata":{"name":"a","namespace":"shop","resourceVersion":"13"},"status":{"phase":7}}}`+"\n"+
			`{"type":"ADDED","object":`+podItem("good", "shop", "14")+"}\n")
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, nil)
	input := discovery.sources[0]
	for _, each := range discovery.sources {
		if err := discovery.list(t.Context(), each); err != nil {
			t.Fatal(err)
		}
	}
	applied, err := discovery.watch(t.Context(), input)
	if err != nil || applied != 4 || input.version != "14" {
		t.Fatalf("applied %d, version %q, %v", applied, input.version, err)
	}
	// The unreadable new copy of a removes the old one: it is out of date.
	if names := podNames(discovery.snapshot(true)); names != "good" {
		t.Errorf("got %s", names)
	}
	if state := discovery.snapshot(true); state.Skipped != 0 { // already taken by the first full snapshot
		t.Errorf("skipped counted twice: %d", state.Skipped)
	}
}

func TestSecurityAnEndlessStreamIsBounded(t *testing.T) {
	client, _ := newTestClient(t, 100, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("watch") != "true" {
			_, _ = writer.Write([]byte(`{"metadata":{"resourceVersion":"1"},"items":[]}`))
			return
		}
		chunk := []byte(strings.Repeat("a", 4096))
		for request.Context().Err() == nil {
			if _, err := writer.Write(chunk); err != nil {
				return
			}
		}
	})
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, nil)
	input := discovery.sources[0]
	if err := discovery.list(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if _, err := discovery.watch(t.Context(), input); err == nil || err.Error() != "kubernetes pods: invalid_response" {
		t.Fatalf("got %v", err)
	}
}

func TestARevokedPermissionClearsTheNamespaceAtOnce(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`)
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, nil)
	for _, input := range discovery.sources {
		if err := discovery.list(t.Context(), input); err != nil {
			t.Fatal(err)
		}
	}
	if names := podNames(discovery.snapshot(false)); names != "a" {
		t.Fatalf("got %q", names)
	}
	discovery.failure(discovery.sources[0], &Error{"pods", forbidden})
	state := discovery.snapshot(false)
	if len(state.Pods) != 0 || len(state.Forbidden) != 1 || len(state.FreshUntil) != 0 {
		t.Errorf("revoked namespace still served: %+v", state)
	}
	select {
	case <-discovery.urgent:
	default:
		t.Error("a revoked permission was not published at once")
	}
	if healthy, reason := discovery.Health(); healthy || reason != "stale" {
		t.Errorf("health %v %s", healthy, reason)
	}
}

func TestAnOwnerWithoutPermissionHidesThePodsOfItsNamespace(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`)
	fake.status["shop/replicasets"] = http.StatusForbidden
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, nil)
	for _, input := range discovery.sources {
		if err := discovery.list(t.Context(), input); err != nil {
			discovery.failure(input, err)
		}
	}
	state := discovery.snapshot(true)
	if len(state.Pods) != 0 || len(state.Forbidden) != 1 || state.Complete {
		t.Errorf("got %+v", state)
	}
	if !discovery.Synced() {
		t.Error("a refused source keeps discovery from being synced")
	}
}

func TestStaleNamespacesStopIdentifyingAddresses(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`)
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	options := testOptions()
	options.Usage = false
	discovery := NewDiscovery(client, options, nil, false, time.Hour, nil)
	now := time.Now()
	discovery.now = func() time.Time { return now }
	for _, input := range discovery.sources {
		if err := discovery.list(t.Context(), input); err != nil {
			t.Fatal(err)
		}
	}
	if state, err := discovery.Read(t.Context()); err != nil || len(state.Pods) != 1 {
		t.Fatalf("%+v %v", state, err)
	}
	now = now.Add(2 * time.Minute) // past the inventory age, with no watch running
	if _, err := discovery.Read(t.Context()); err == nil || err.Error() != "kubernetes pods: not_synced" {
		t.Errorf("stale pods were served: %v", err)
	}
	if healthy, reason := discovery.Health(); healthy || reason != "stale" {
		t.Errorf("health %v %s", healthy, reason)
	}
}

func TestFairSharesKeepOneNamespaceFromStarvingTheOthers(t *testing.T) {
	var items []string
	for index := range 10 {
		items = append(items, podItem(fmt.Sprintf("p%d", index), "shop", "1"))
	}
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+strings.Join(items, ",")+`]}`)
	fake.set("pay/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("only", "pay", "1")+`]}`)
	client, _ := newTestClient(t, 4, fake.handler(t))
	registry := selfmetrics.New("test")
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Hour, registry)
	for _, input := range discovery.sources {
		if err := discovery.list(t.Context(), input); err != nil {
			t.Fatal(err)
		}
	}
	state := discovery.snapshot(true)
	if len(state.Pods) != 3 || state.Complete || !strings.Contains(podNames(state), "only") {
		t.Errorf("pods %s, complete %v", podNames(state), state.Complete)
	}
	var rendered strings.Builder
	_ = registry.Render(&rendered)
	if !strings.Contains(rendered.String(), `kubernetes_objects_skipped_total{reason="capacity"} 8`) {
		t.Errorf("capped objects were not counted: %s", rendered.String())
	}
	// A watch event past the cap is skipped too, and never read as a deletion of another pod.
	shop := discovery.sources[0]
	if err := discovery.apply(shop, []byte(`{"type":"ADDED","object":`+podItem("late", "shop", "20")+`}`)); err != nil {
		t.Fatal(err)
	}
	if len(shop.objects) != 2 {
		t.Errorf("shop holds %d", len(shop.objects))
	}
}

func TestPollModeListsEveryIntervalAndAbsentAPIsAreQuiet(t *testing.T) {
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"10"},"items":[`+podItem("a", "shop", "9")+`]}`)
	fake.status["shop/deploymentconfigs"] = http.StatusNotFound
	fake.set("shop/deployments", `{"metadata":{"resourceVersion":"3"},"items":[{"metadata":{"name":"web","namespace":"shop"},"spec":{"replicas":3},"status":{"readyReplicas":2}}]}`)
	client, _ := newTestClient(t, 100, fake.handler(t))
	client.namespaces = []string{"shop"}
	options := testOptions()
	options.Mode = config.DiscoveryPoll
	discovery := NewDiscovery(client, options, []string{"deployments", "deploymentconfigs", "unknown"}, true, 50*time.Millisecond, nil)
	if len(discovery.sources) != 6 {
		t.Fatalf("%d sources", len(discovery.sources))
	}
	published := runDiscovery(t, discovery)
	waitFor(t, published, func(state Snapshot) bool { return podNames(state) == "a" })
	deadline := time.Now().Add(5 * time.Second)
	for {
		lists := strings.Count(strings.Join(fake.requests(), "|"), "shop/pods watch= ")
		if lists >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pods were not polled: %v", fake.requests())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Contains(strings.Join(fake.requests(), "|"), "watch=true") {
		t.Error("poll mode opened a watch")
	}
	state, err := discovery.Read(t.Context())
	if err != nil || len(state.States) != 1 || state.States[0].Kind != "deployments" || state.States[0].Status.ReadyReplicas != 2 {
		t.Fatalf("%+v %v", state.States, err)
	}
}

func TestReadUsageIsolatesEachNamespace(t *testing.T) {
	client, _ := newTestClient(t, 100, func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "/pay/") {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"db-0","namespace":"shop","uid":"u1"},
			"timestamp":"2026-12-19T10:00:00Z","window":"15.5s",
			"containers":[{"name":"c","usage":{"memory":"1Mi","cpu":"250m"}},{"name":"../x","usage":{"memory":"1","cpu":"1"}}]}]}`))
	})
	result, err := client.ReadUsage(t.Context(), []string{"shop", "pay"})
	if err != nil || len(result.Answered) != 1 || result.Unavailable != 1 || result.Skipped != 1 {
		t.Fatalf("%+v %v", result, err)
	}
	used := result.Usage[ContainerKey{"shop", "db-0", "c"}]
	if used.PodUID != "u1" || used.Window != 15500*time.Millisecond || used.Timestamp.IsZero() || used.CPUMillicores != 250 {
		t.Errorf("got %+v", used)
	}
}

func TestParseTimeAndWindowRefuseHostileText(t *testing.T) {
	for _, raw := range []string{"", "yesterday", "1969-01-01T00:00:00Z", strings.Repeat("9", 100)} {
		if _, ok := ParseTime(raw); ok {
			t.Errorf("%q was read as a time", raw)
		}
	}
	for _, raw := range []string{"", "-1s", "2h", "x", strings.Repeat("1", 40)} {
		if window := parseWindow(raw); window != 0 {
			t.Errorf("%q was read as %v", raw, window)
		}
	}
}

func TestActiveCountReadsBothShapes(t *testing.T) {
	var object StateObject
	for raw, want := range map[string]ActiveCount{`{"status":{"active":3}}`: 3, `{"status":{"active":[{},{}]}}`: 2} {
		object = StateObject{}
		if err := jsonUnmarshal(raw, &object); err != nil || object.Status.Active != want {
			t.Errorf("%s: %v %v", raw, object.Status.Active, err)
		}
	}
	if err := jsonUnmarshal(`{"status":{"active":"x"}}`, &object); err == nil {
		t.Error("a string was read as a count")
	}
	if object.DesiredReplicas() != 1 {
		t.Error("spec.replicas defaults to 1")
	}
}

func jsonUnmarshal(raw string, target any) error { return json.Unmarshal([]byte(raw), target) }
