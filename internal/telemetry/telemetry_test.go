package telemetry

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestSecuritySanitizeMessageMasksCredentials(t *testing.T) {
	for _, message := range []string{
		"token=hunter2",
		"DB_PASSWORD=hunter2",
		"Authorization: Bearer hunter2",
		"https://user:hunter2@registry.example/app",
		`{"password":"hunter2"}`,
		`{"clientSecret": "two words hunter2", "x": 1}`,
		"API key: hunter2",
		"AWS_SECRET_ACCESS_KEY='hunter2'",
		"pass\u202eword=hunter2",
		"pull failed eyJhbGciOiJI.hunter2.c2ln",
	} {
		if got := SanitizeMessage(message); strings.Contains(got, "hunter2") {
			t.Errorf("%q: still shows the credential: %q", message, got)
		}
	}
	if got := SanitizeMessage("mail alice@example.com now"); got != "mail [EMAIL] now" {
		t.Errorf("got %q", got)
	}
	plain := "Back-off restarting failed container app in pod pay-1\n"
	if got := SanitizeMessage(plain); got != plain {
		t.Errorf("an ordinary message changed: %q", got)
	}
}

func TestSecuritySanitizeMessageIsBoundedText(t *testing.T) {
	hostile := "a\x00\x1b[31m\u009b\u2066\u2067\u2068\u2069\u200f" + strings.Repeat("é", 200_000) + "\xff"
	got := SanitizeMessage(hostile)
	if len(got) > MaxMessage || !utf8.ValidString(got) {
		t.Fatalf("%d bytes, valid=%v", len(got), utf8.ValidString(got))
	}
	if strings.ContainsAny(got, "\x00\x1b\u009b\u2066\u2067\u2068\u2069\u200f") {
		t.Error("control or bidirectional characters were kept")
	}
	if got := SanitizeLabel("Err\nor"+strings.Repeat("x", 100), MaxReason); len(got) != MaxReason || strings.Contains(got, "\n") {
		t.Errorf("got %q", got)
	}
}

func TestValidName(t *testing.T) {
	for name, want := range map[string]bool{
		"pay-1": true, "kube-root.ca": true, strings.Repeat("a", 253): true, "a": true,
		"": false, "../etc": false, "Pay": false, "-a": false, "a\n": false, strings.Repeat("a", 254): false,
	} {
		if ValidName(name) != want {
			t.Errorf("ValidName(%q) != %v", name, want)
		}
	}
}

func decode(t *testing.T, body []byte) envelope {
	t.Helper()
	var result envelope
	if err := json.Unmarshal(body, &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestBuildEmptyCycleStillReports(t *testing.T) {
	builder := NewBuilder("prod-a", "test", 10)
	for sequence := range int64(2) {
		batches, err := builder.Build(nil, nil, nil, nil)
		if err != nil || len(batches) != 1 {
			t.Fatalf("%d batches, %v", len(batches), err)
		}
		if strings.Contains(string(batches[0]), "null") { // the schema refuses null lists
			t.Errorf("null in %s", batches[0])
		}
		if got := decode(t, batches[0]); got.Sequence != sequence || len(got.BatchID) != 36 {
			t.Errorf("unexpected envelope %+v", got)
		}
	}
}

func TestSecurityLongNamesStayBelowTheBodyCap(t *testing.T) {
	long := strings.Repeat("n", 253)
	identity := PodIdentity{Cluster: long, Namespace: long, Workload: long, Pod: long}
	var samples []MetricSample
	var pods []PodStatus
	var events []Event
	for range 1_500 {
		samples = append(samples, MetricSample{Timestamp: time.Now(), Identity: identity, Container: long})
		pods = append(pods, PodStatus{Identity: identity, Phase: "Running"})
		events = append(events, Event{Identity: identity, Message: strings.Repeat("\n", MaxMessage), Count: 1})
	}
	batches, err := NewBuilder(long, "test", 1_000).Build(samples, pods, events, nil)
	if err != nil {
		t.Fatal(err)
	}
	var counts [3]int
	for _, body := range batches {
		if len(body) >= 1<<20 {
			t.Errorf("a batch has %d bytes", len(body))
		}
		got := decode(t, body)
		counts[0] += len(got.Samples)
		counts[1] += len(got.Pods)
		counts[2] += len(got.Events)
	}
	if fmt.Sprint(counts) != "[1500 1500 1500]" {
		t.Errorf("lost items: %v", counts)
	}
}

func TestBuildHonorsMaxItems(t *testing.T) {
	batches, err := NewBuilder("c", "test", 2).Build(nil, make([]PodStatus, 5), nil, nil)
	if err != nil || len(batches) != 3 {
		t.Fatalf("%d batches, %v", len(batches), err)
	}
}

func TestBuildSplitsFourListsBelowIntakeLimit(t *testing.T) {
	items := 2_500
	samples := make([]MetricSample, items)
	pods := make([]PodStatus, items)
	events := make([]Event, items)
	resources := make([]ResourceStatus, items)
	for index := range items {
		name := fmt.Sprintf("item-%d", index)
		samples[index] = MetricSample{Timestamp: time.Unix(int64(index), 0).UTC(), Identity: PodIdentity{Cluster: "c", Namespace: "n", Workload: "w", Pod: name}, Container: "app", MemoryBytes: 1}
		pods[index] = PodStatus{Identity: samples[index].Identity, Phase: "Running", Ready: true}
		events[index] = Event{Timestamp: samples[index].Timestamp, Identity: samples[index].Identity, Reason: "failed", Message: name}
		resources[index] = ResourceStatus{Cluster: "c", Namespace: "n", Name: name, Kind: "services", ObservedAt: samples[index].Timestamp, State: "healthy", Reasons: []string{}, Details: map[string]string{}}
	}
	batches, err := NewBuilder("c", "test", 10_000).Build(samples, pods, events, resources)
	if err != nil {
		t.Fatal(err)
	}
	for _, batch := range batches {
		if len(batch) >= MaxBatchBytes {
			t.Fatalf("batch is %d bytes", len(batch))
		}
	}
}

func TestBuildSharesItemAndByteLimitsAcrossLists(t *testing.T) {
	builder := NewBuilder("c", "test", 1)
	batches, err := builder.Build([]MetricSample{{}}, []PodStatus{{}}, []Event{{}}, []ResourceStatus{{}})
	if err != nil || len(batches) != 4 {
		t.Errorf("got %d batches, %v", len(batches), err)
	}
	for _, body := range batches {
		batch := decode(t, body)
		if len(batch.Samples)+len(batch.Pods)+len(batch.Events)+len(batch.Resources) != 1 {
			t.Error("wrong item count")
		}
	}
	empty, err := encode(Event{})
	if err != nil {
		t.Fatal(err)
	}
	// The event alone fits. The envelope around it does not.
	if _, err := builder.Build(nil, nil, []Event{{Message: strings.Repeat("x", MaxBatchBytes-len(empty)-32)}}, nil); err == nil {
		t.Error("oversized envelope accepted")
	}
}
