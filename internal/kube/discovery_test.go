package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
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
	select {
	case <-discovery.urgent:
	default:
		t.Error("a revoked permission did not request urgent publication")
	}
	state := discovery.snapshot(false)
	if len(state.Pods) != 0 || len(state.Forbidden) != 1 || len(state.FreshUntil) != 0 {
		t.Errorf("revoked namespace still served: %+v", state)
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
	if healthy, _ := discovery.Health(); healthy {
		t.Error("ready with no usable owners")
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
	if !state.SkipPodState {
		t.Error("pod state selected for deployments only")
	}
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

func TestWatchRequestsUrgentPublicationForNewLogRuns(t *testing.T) {
	for _, field := range []string{"containerStatuses", "initContainerStatuses", "ephemeralContainerStatuses"} {
		t.Run(field, func(t *testing.T) {
			client := &Client{namespaces: []string{"shop"}, maxItems: 10}
			client.AllowLogs(client.namespaces)
			discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
			input := discovery.sources[0]
			apply := func(eventType, identifier, state string, restarts int, urgent bool) {
				t.Helper()
				event := fmt.Sprintf(`{"type":%q,"object":{"metadata":{"name":"job","namespace":"shop","uid":%q,"resourceVersion":"2"},`+
					`"status":{%q:[{"name":"app","restartCount":%d,"state":{%q:{}}}]}}}`, eventType, identifier, field, restarts, state)
				if err := discovery.apply(input, []byte(event)); err != nil {
					t.Fatal(err)
				}
				select {
				case <-discovery.urgent:
					if !urgent {
						t.Error("unexpected urgent publication request")
					}
				default:
					if urgent {
						t.Error("new log run left for the next tick")
					}
				}
			}
			apply("ADDED", "first", "waiting", 0, false)
			apply("MODIFIED", "first", "running", 0, true)
			apply("MODIFIED", "first", "running", 0, false)
			apply("MODIFIED", "first", "running", 1, true)
			apply("ADDED", "replacement", "terminated", 1, true)
			client.AllowLogs(nil)
			apply("ADDED", "outside", "running", 0, false)
		})
	}
}

func TestUrgentDiscoveryPublicationsCoalesce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		options := testOptions()
		options.UpdateInterval = 3*urgentPublicationInterval + urgentPublicationInterval/2
		discovery := NewDiscovery(&Client{}, options, nil, false, time.Minute, nil)
		parent, cancel := context.WithCancel(t.Context())
		defer cancel()
		published := make(chan time.Time, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			discovery.Run(parent, func(Snapshot) {
				select {
				case published <- time.Now():
				case <-parent.Done():
				}
			})
		}()
		synctest.Wait()
		started := time.Now()
		request := func() {
			discovery.mutex.Lock()
			defer discovery.mutex.Unlock()
			discovery.dirty = true
			discovery.requestPublication()
		}
		expectPublication := func(expected time.Time) {
			t.Helper()
			synctest.Wait()
			select {
			case actual := <-published:
				if !actual.Equal(expected) {
					t.Fatalf("published at %v, want %v since start", actual.Sub(started), expected.Sub(started))
				}
			default:
				t.Fatal("expected a publication")
			}
		}
		expectNoPublication := func() {
			t.Helper()
			synctest.Wait()
			select {
			case publishedAt := <-published:
				t.Fatalf("unexpected publication at %v since start", publishedAt.Sub(started))
			default:
			}
		}

		request()
		expectPublication(started)
		for range 10 {
			for range 100 {
				request()
			}
			expectNoPublication()
			time.Sleep(urgentPublicationInterval / 10)
		}
		expectPublication(started.Add(urgentPublicationInterval))
		time.Sleep(2 * urgentPublicationInterval)
		expectNoPublication()
		request()
		expectPublication(time.Now())

		// A periodic tick can publish even while an urgent request is waiting.
		request()
		expectNoPublication()
		time.Sleep(urgentPublicationInterval / 2)
		expectPublication(started.Add(options.UpdateInterval))

		request()
		expectNoPublication()
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("discovery did not stop during the urgent wait")
		}
		expectNoPublication()
	})
}

func TestSamplingKeepsPendingPublication(t *testing.T) {
	discovery := NewDiscovery(&Client{namespaces: []string{"shop"}, maxItems: 10}, testOptions(), nil, false, time.Minute, nil)
	input := discovery.sources[0]
	for _, eventType := range []string{"ADDED", "DELETED"} {
		discovery.snapshot(false) // the publisher has published everything so far
		event := `{"type":"` + eventType + `","object":` + podItem("a", "shop", "2") + `}`
		if err := discovery.apply(input, []byte(event)); err != nil {
			t.Fatal(err)
		}
		discovery.snapshot(true) // the sampler reads between the change and the next publication
		if !discovery.dirty {
			t.Errorf("sampling consumed the publication of %s", eventType)
		}
		if discovery.snapshot(false); discovery.dirty {
			t.Errorf("the publication of %s left it pending", eventType)
		}
	}
}

// listTogether runs the lists of the given sources until each has its request in flight, then
// lets the server answer them all: every list has been admitted before any commits.
func listTogether(t *testing.T, discovery *Discovery, sources []*source, arrived, release chan struct{}) {
	t.Helper()
	done := make(chan error, len(sources))
	for _, input := range sources {
		go func() { done <- discovery.list(t.Context(), input) }()
	}
	for range sources {
		select {
		case <-arrived:
		case <-time.After(10 * time.Second):
			close(release)
			t.Fatal("the lists did not run together")
		}
	}
	close(release)
	for range sources {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func TestSecurityConcurrentListsShareTheCacheBytes(t *testing.T) {
	arrived, release := make(chan struct{}, 2), make(chan struct{})
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
		case <-request.Context().Done():
			return
		}
		namespace := strings.Split(request.URL.Path, "/")[4]
		_, _ = fmt.Fprintf(writer, `{"metadata":{"resourceVersion":"1"},"items":[%s]}`, podItem("a", namespace, "1"))
	})
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	_, object, _ := decodeObject(discovery.sources[0], []byte(podItem("a", "shop", "1")))
	discovery.options.CacheBytes = object.size // room for one pod
	listTogether(t, discovery, discovery.sources[:2], arrived, release)
	if discovery.cacheBytes > object.size || discovery.budgets["pods"].count != 1 || discovery.pendingBytes != 0 {
		t.Fatalf("cache bytes %d, limit %d, pods %d, pending %d",
			discovery.cacheBytes, object.size, discovery.budgets["pods"].count, discovery.pendingBytes)
	}
	if !discovery.sources[0].truncated && !discovery.sources[1].truncated {
		t.Error("the pod left out was not reported")
	}
}

func TestSecurityConcurrentListsShareTheObjectCap(t *testing.T) {
	arrived, release := make(chan struct{}, 2), make(chan struct{})
	client, _ := newTestClient(t, 5, func(writer http.ResponseWriter, request *http.Request) {
		arrived <- struct{}{}
		select {
		case <-release:
		case <-request.Context().Done():
			return
		}
		namespace := strings.Split(request.URL.Path, "/")[4]
		_, _ = fmt.Fprintf(writer, `{"metadata":{"resourceVersion":"1"},"items":[%s,%s,%s]}`,
			podItem("a", namespace, "1"), podItem("b", namespace, "1"), podItem("c", namespace, "1"))
	})
	// Five pods over two namespaces: a share of two each, and one left for either.
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	listTogether(t, discovery, discovery.sources[:2], arrived, release)
	shop, pay := discovery.sources[0], discovery.sources[1]
	if count := discovery.budgets["pods"].count; count != 5 || len(shop.objects)+len(pay.objects) != 5 {
		t.Fatalf("%d pods kept, %d and %d", count, len(shop.objects), len(pay.objects))
	}
	if shop.truncated == pay.truncated || discovery.skipped != 1 {
		t.Errorf("truncated %v and %v, skipped %d", shop.truncated, pay.truncated, discovery.skipped)
	}
	total := 0
	for _, input := range discovery.sources {
		total += input.bytes
	}
	if total != discovery.cacheBytes {
		t.Errorf("cache bytes %d, sources hold %d", discovery.cacheBytes, total)
	}
}

func TestSecurityListReservationHoldsWatchesBack(t *testing.T) {
	discovery := NewDiscovery(&Client{namespaces: []string{"shop", "pay"}, maxItems: 10}, testOptions(), nil, false, time.Minute, nil)
	_, object, _ := decodeObject(discovery.sources[0], []byte(podItem("a", "shop", "1")))
	discovery.options.CacheBytes = object.size
	listing, watched := discovery.sources[0], discovery.sources[1]
	if !discovery.reserve(listing, 0, object.size) {
		t.Fatal("an empty cache refused a list")
	}
	discovery.mutex.Lock()
	discovery.store(watched, "b", object)
	discovery.release(listing, object.size)
	discovery.mutex.Unlock()
	if len(watched.objects) != 0 || !watched.truncated || discovery.pendingBytes != 0 {
		t.Errorf("a watch took the room a list reserved: %d objects, pending %d", len(watched.objects), discovery.pendingBytes)
	}
}

func TestUsageDeadlineKeepsAnsweredNamespaces(t *testing.T) {
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		if strings.Contains(request.URL.Path, "/pay/") { // a metrics-server that never answers
			<-request.Context().Done()
			return
		}
		_, _ = writer.Write([]byte(`{"items":[{"metadata":{"name":"a","namespace":"shop"},` +
			`"containers":[{"name":"app","usage":{"memory":"1Mi","cpu":"1m"}}]}]}`))
	})
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	discovery.usageTimeout = time.Second
	for _, input := range discovery.sources {
		input.synced, input.authoritativeAt = true, time.Now()
	}
	parent, cancel := context.WithTimeout(t.Context(), 20*time.Second) // below the 30 s of one request
	defer cancel()
	state, err := discovery.Read(parent)
	if err != nil || parent.Err() != nil {
		t.Fatalf("a slow metrics-server failed the read: %v, parent %v", err, parent.Err())
	}
	if !state.MetricsIn["shop"] || state.MetricsIn["pay"] || len(state.Usage) != 1 {
		t.Errorf("usage %v of %v", state.Usage, state.MetricsIn)
	}
	cancel()
	if _, err := discovery.Read(parent); err == nil {
		t.Error("the end of the read itself was ignored")
	}
}

func TestSecurityOversizedListItemsAreSkipped(t *testing.T) {
	// Small elements that typed decoding would turn into many large structs.
	expanding := `{"metadata":{"name":"expanding","namespace":"shop"},"status":{"containerStatuses":[` +
		strings.Repeat("{},", maxItemEntries) + `{}]}}`
	padded := `{"metadata":{"name":"padded","namespace":"shop"},"padding":"` + strings.Repeat("x", maxItemBytes) + `"}`
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"1"},"items":[`+expanding+","+padded+","+podItem("valid", "shop", "2")+`]}`)
	client, _ := newTestClient(t, 10, fake.handler(t))
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	input := discovery.sources[0]
	if err := discovery.list(t.Context(), input); err != nil {
		t.Fatal(err)
	}
	if len(input.objects) != 1 || input.objects["valid"].value == nil || discovery.skipped != 2 {
		t.Fatalf("kept %d, skipped %d", len(input.objects), discovery.skipped)
	}
	event := `{"type":"ADDED","object":` + strings.Replace(expanding, `"namespace":"shop"`, `"namespace":"shop","resourceVersion":"3"`, 1) + `}`
	if err := discovery.apply(input, []byte(event)); err != nil || len(input.objects) != 1 || discovery.skipped != 3 {
		t.Errorf("a watched object past the bounds was kept: %v, %d objects", err, len(input.objects))
	}
}

func TestSecurityObjectPastTheItemWindowBreaksTheList(t *testing.T) {
	huge := `{"metadata":{"name":"huge","namespace":"shop"},"padding":"` + strings.Repeat("x", itemWindow) + `"}`
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"1"},"items":[`+podItem("valid", "shop", "2")+","+huge+`]}`)
	client, _ := newTestClient(t, 10, fake.handler(t))
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	input := discovery.sources[0]
	discovery.store(input, "before", cachedObject{size: 1})
	err := discovery.list(t.Context(), input)
	if failure, ok := errors.AsType[*Error](err); !ok || failure.Reason != "invalid_response" {
		t.Fatalf("%v", err)
	}
	if _, kept := input.objects["before"]; !kept || len(input.objects) != 1 {
		t.Error("a broken list replaced the cache")
	}
}

func TestSecurityMissingItemsDoesNotClearCache(t *testing.T) {
	fake := newCluster()
	client, _ := newTestClient(t, 10, fake.handler(t))
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	input := discovery.sources[0]
	discovery.store(input, "a", cachedObject{size: 1})
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"2"}}`)
	if err := discovery.list(t.Context(), input); err == nil || len(input.objects) != 1 {
		t.Error("a list without items replaced the cache")
	}
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"3"},"items":null}`)
	if err := discovery.list(t.Context(), input); err != nil || len(input.objects) != 0 {
		t.Errorf("an explicit null list was refused: %v", err)
	}
}

func TestShortEmptyWatchesDoNotRefreshPods(t *testing.T) {
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK) // a broken proxy: 200, then the end of the stream
	})
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	input := discovery.sources[0]
	previous := time.Now().Add(-time.Hour)
	input.version, input.authoritativeAt = "1", previous
	for attempt := 1; attempt <= maxPrematureEnds; attempt++ {
		if events, err := discovery.watch(t.Context(), input); err != nil || events != 0 {
			t.Fatalf("%d events, %v", events, err)
		}
		if !input.authoritativeAt.Equal(previous) {
			t.Fatal("an empty stream refreshed the pods")
		}
		if (input.version == "") != (attempt == maxPrematureEnds) {
			t.Fatalf("attempt %d: version %q", attempt, input.version)
		}
	}
	// A quiet stream that stayed open as long as a healthy one does refresh them.
	clock := time.Now()
	discovery.now = func() time.Time {
		clock = clock.Add(healthyWatch)
		return clock
	}
	input.version = "1"
	if _, err := discovery.watch(t.Context(), input); err != nil || !input.authoritativeAt.Equal(clock) {
		t.Errorf("a long quiet stream did not refresh the pods: %v", err)
	}
}

func TestSecurityUsageBoundsContainerMeasurements(t *testing.T) {
	client, _ := newTestClient(t, 1, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("continue") != "" {
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}
		var containers []string
		for i := range 5 {
			containers = append(containers, fmt.Sprintf(`{"name":"app%d","usage":{"memory":"1","cpu":"1"}}`, i))
		}
		namespace, next := "pay", ""
		if strings.Contains(request.URL.Path, "/shop/") {
			namespace, next = "shop", "next"
		}
		_, _ = fmt.Fprintf(writer, `{"metadata":{"continue":%q},"items":[{"metadata":{"name":"app","namespace":%q},"containers":[%s]}]}`, next, namespace, strings.Join(containers, ","))
	})
	result, err := client.ReadUsage(t.Context(), client.namespaces)
	if err != nil || len(result.Usage) != 4 || result.Skipped != 2 || result.Answered["shop"] || !result.Answered["pay"] {
		t.Fatalf("kept %d, skipped %d, error %v", len(result.Usage), result.Skipped, err)
	}
}

func TestStaleOwnerLimitsPodFreshness(t *testing.T) {
	discovery := NewDiscovery(&Client{namespaces: []string{"shop"}, maxItems: 10}, testOptions(), nil, false, time.Minute, nil)
	now := time.Now()
	discovery.now = func() time.Time { return now }
	for _, input := range discovery.sources {
		input.synced = true
		input.authoritativeAt = now
	}
	discovery.sources[1].authoritativeAt = now.Add(-50 * time.Second)
	if until := discovery.snapshot(false).FreshUntil["shop"]; !until.Equal(now.Add(10 * time.Second)) {
		t.Error("inventory outlives its owner")
	}
	now = now.Add(11 * time.Second)
	if healthy, _ := discovery.Health(); healthy || len(discovery.snapshot(true).FreshUntil) != 0 {
		t.Error("stale owners allowed pod attribution")
	}
}

func TestSecurityObjectLimitBelowNamespaceCount(t *testing.T) {
	fake := newCluster()
	for _, namespace := range []string{"shop", "pay"} {
		fake.set(namespace+"/pods", `{"items":[`+podItem("a", namespace, "1")+`]}`)
	}
	client, _ := newTestClient(t, 1, fake.handler(t))
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	for _, input := range discovery.sources[:2] {
		if err := discovery.list(t.Context(), input); err != nil {
			t.Fatal(err)
		}
	}
	if discovery.budgets["pods"].count != 1 {
		t.Error("list exceeded the absolute limit")
	}
	discovery.store(discovery.sources[1], "late", cachedObject{size: 1})
	if discovery.budgets["pods"].count != 1 {
		t.Error("watch exceeded the absolute limit")
	}
}

func TestDiscoveryRetriesMissingAPIs(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fake := newCluster()
	handle := fake.handler(t)
	client, _ := newTestClient(t, 10, func(writer http.ResponseWriter, request *http.Request) {
		if len(fake.requests()) == 4 { // The first poll finished.
			cancel()
			return
		}
		handle(writer, request)
	})
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), []string{"deploymentconfigs"}, false, 10*time.Millisecond, nil)
	clock := time.Now()
	discovery.now = func() time.Time { return clock }
	for _, input := range discovery.sources {
		discovery.failure(input, &Error{input.kind, "http_404"})
	}
	for _, input := range discovery.sources {
		if input.retryAt.After(clock) != (input.kind == "deploymentconfigs") {
			t.Errorf("unexpected retry delay for %s", input.kind)
		}
	}
	clock = clock.Add(5 * time.Minute)
	discovery.poll(parent, discovery.sources)
	for _, input := range discovery.sources {
		if !input.synced || !input.retryAt.IsZero() {
			t.Errorf("source %s failed to recover", input.kind)
		}
	}
	if len(fake.requests()) != 4 {
		t.Errorf("sources did not recover: %v", fake.requests())
	}
}

func TestWatchRelistsWhenCapacityReturns(t *testing.T) {
	parent, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	fake := newCluster()
	fake.set("shop/pods", `{"metadata":{"resourceVersion":"4"},"items":[`+podItem("late", "shop", "4")+`]}`)
	handle := fake.handler(t)
	client, _ := newTestClient(t, 1, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Query().Get("watch") == "true" {
			cancel()
			return
		}
		handle(writer, request)
	})
	client.namespaces = []string{"shop"}
	discovery := NewDiscovery(client, testOptions(), nil, false, time.Minute, nil)
	input := discovery.sources[0]
	input.version, input.listedAt = "1", time.Now().Add(-time.Hour)
	discovery.store(input, "first", cachedObject{size: 100})
	discovery.store(input, "late", cachedObject{size: 100})
	if discovery.canRecover(input, time.Now()) {
		t.Error("relisting while the object cap is full")
	}
	discovery.remove(input, "first")
	if discovery.canRecover(input, input.listedAt.Add(time.Second)) {
		t.Error("relisting too soon")
	}
	discovery.pendingBytes = discovery.options.CacheBytes - 99
	if discovery.canRecover(input, time.Now()) {
		t.Error("relisting without enough free bytes")
	}
	discovery.pendingBytes = 0
	discovery.maintain(parent, input)
	if input.truncated || len(input.objects) != 1 || input.objects["late"].value == nil {
		t.Fatalf("missed object after deletion: %v", fake.requests())
	}
}
