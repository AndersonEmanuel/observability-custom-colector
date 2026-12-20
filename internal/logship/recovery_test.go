package logship

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/logprocess"
)

func finiteWorker(t *testing.T, source Source, settings config.Logs) (*manager, *worker) {
	t.Helper()
	pod := testPod("pay", 1, "app")
	pod.Containers[0].Terminated = true
	shipper := newTestShipper(t, settings, source, delivery.Noop{}, pod)
	shipper.SetProcessor(logprocess.New(settings.Processing))
	pipeline, err := shipper.newPipeline(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	manager := newManager(shipper, pipeline)
	manager.discover()
	target := manager.targets[manager.order[0]]
	return manager, &worker{pipeline: pipeline, target: target}
}

func TestMinimumUsesResolvedSeverity(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, `{"level":20}`), line(time.Second, `{"level":"DEBUG","priority":50}`))
	settings := offLines()
	settings.MinLevel = "warn"
	settings.Processing.JSON = config.JSONExtraction{MaxDepth: 8, MaxFields: 32, Fields: []config.FieldMapping{{Name: "priority", Source: "priority"}, {Name: "level", Source: "level"}}}
	settings.Processing.Level = config.LevelSettings{Fields: []string{"priority", "level"}, NumericFormat: "pino"}
	_, reader := finiteWorker(t, source, settings)
	reader.run(t.Context())
	if len(reader.pipeline.queue) != 3 {
		t.Fatal("expected two lines and EOF")
	}
	first, second := <-reader.pipeline.queue, <-reader.pipeline.queue
	if len(first.records) != 0 || len(second.records) != 1 || second.records[0].SeverityText != "ERROR" {
		t.Fatal("minimum applied before extraction")
	}
}

func TestSingletonSamplingResumesAtSameOrdinal(t *testing.T) {
	source := newKubelet()
	for i := range 256 {
		source.write("app", line(0, strconv.Itoa(i)))
	}
	settings := offLines()
	settings.Processing.Sampling = &config.Sampling{Rate: 0.5}
	decisions := func(skip uint64) []bool {
		_, reader := finiteWorker(t, source, settings)
		reader.cursor = position{last: start, count: skip, restarts: 1}
		reader.run(t.Context())
		var result []bool
		for len(reader.pipeline.queue) > 0 {
			item := <-reader.pipeline.queue
			if !item.at.finished {
				result = append(result, len(item.records) > 0)
			}
		}
		return result
	}
	all, resumed := decisions(0), decisions(100)
	if len(all) != 256 || len(resumed) != 156 {
		t.Fatal("wrong replay count")
	}
	kept := 0
	for i, keep := range all {
		if keep {
			kept++
		}
		if i >= 100 && keep != resumed[i-100] {
			t.Fatal("sampling changed after replay")
		}
	}
	if kept < 80 || kept > 176 {
		t.Fatalf("kept %d of 256", kept)
	}
}

func TestCanceledRecoveryPreservesGeneration(t *testing.T) {
	_, reader := finiteWorker(t, newKubelet(), offLines())
	reader.known = true
	reader.cursor = position{last: start, count: 1}
	reader.handed = reader.cursor
	runContext, cancel := context.WithCancel(t.Context())
	cancel()
	if reader.run(runContext) != outcomeStopped || reader.handed.restarts != 0 || reader.handed.count != 1 {
		t.Fatal("canceled recovery advanced position")
	}
}

func TestRecoveryRetriesTransientFailure(t *testing.T) {
	source := newKubelet()
	source.failures["app"] = []error{io.ErrUnexpectedEOF}
	source.previous["app"] = []string{line(0, "previous")}
	_, reader := finiteWorker(t, source, offLines())
	reader.known = true
	reader.run(t.Context())
	requests := source.requestList()
	if len(requests) != 3 || !requests[1].Previous || requests[2].Previous {
		t.Fatal("missing recovery retry")
	}
}

func TestDiscoveryReusesUnchangedTarget(t *testing.T) {
	manager, reader := finiteWorker(t, newKubelet(), offLines())
	manager.discover()
	if manager.targets[reader.target.id] != reader.target {
		t.Error("rebuilt unchanged target")
	}
	manager.shipper.pods.Set(nil)
	manager.discover()
	if len(manager.targets) != 0 {
		t.Error("removed target retained")
	}
}

func TestUnopenedWorkersAreNotRotatedOrMarkedServed(t *testing.T) {
	source := newKubelet()
	manager, reader := finiteWorker(t, source, offLines())
	manager.shipper.settings.MaxStreams = 1
	manager.order = append(manager.order, "waiting")
	manager.targets["waiting"] = testTarget("waiting")
	current := &running{worker: reader, cancel: func() {}}
	manager.active[reader.target.id] = current
	manager.rotate(time.Now())
	if current.stopping {
		t.Error("rotated before opening")
	}
	manager.retire(completion{id: reader.target.id, worker: reader, outcome: outcomeStopped})
	if len(manager.served) != 0 {
		t.Error("marked unopened worker served")
	}
}

type refusingEndpoint struct {
	reason string
	calls  int
}

func (*refusingEndpoint) Close() {}
func (endpoint *refusingEndpoint) Send(context.Context, []byte) (delivery.Result, string) {
	endpoint.calls++
	return delivery.Rejected, endpoint.reason
}

func TestEndpointRejectionDoesNotSplit(t *testing.T) {
	for _, reason := range []string{"http_404", "http_415"} {
		endpoint := &refusingEndpoint{reason: reason}
		sender := testBatcher(endpoint, 1<<20)
		sender.add(t.Context(), item("app", 1, "one", "two", "three"))
		sender.flush(t.Context())
		if !strings.Contains(render(t, sender.pipeline.metrics), `log_lines_total{result="dropped"} 3`) {
			t.Error("missing dropped records")
		}
		if endpoint.calls != 1 {
			t.Errorf("%s got %d requests", reason, endpoint.calls)
		}
	}
}

type blockedVersion struct {
	started chan struct{}
	release chan struct{}
}

func (source blockedVersion) ServerVersion(requestContext context.Context) (int, int, error) {
	close(source.started)
	select {
	case <-source.release:
		return 1, 30, nil
	case <-requestContext.Done():
		return 0, 0, requestContext.Err()
	}
}

func TestVersionLookupDoesNotBlockAnyWorker(t *testing.T) {
	source := blockedVersion{make(chan struct{}), make(chan struct{})}
	check := &rotationCheck{mode: "auto", source: source}
	first, second := make(chan bool, 1), make(chan bool, 1)
	go func() { first <- check.enabled(t.Context()) }()
	select {
	case <-source.started:
	case <-time.After(time.Second):
		t.Fatal("lookup did not start")
	}
	go func() { second <- check.enabled(t.Context()) }()
	select {
	case enabled := <-second:
		if !enabled {
			t.Error("missing conservative fallback")
		}
	case <-time.After(time.Second):
		t.Error("another worker waited for the version")
	}
	select {
	case enabled := <-first:
		if !enabled {
			t.Error("first worker skipped the conservative check")
		}
	case <-time.After(time.Second):
		t.Error("first worker waited for the version")
	}
	close(source.release)
	check.lookup.Wait()
	if check.enabled(t.Context()) {
		t.Error("version result not cached")
	}
}

func TestRecoveryAttemptLimit(t *testing.T) {
	source := newKubelet()
	source.failures["app"] = []error{io.ErrUnexpectedEOF, io.ErrUnexpectedEOF}
	_, reader := finiteWorker(t, source, offLines())
	reader.known = true
	reader.run(t.Context())
	requests := source.requestList()
	if len(requests) != 3 || requests[2].Previous {
		t.Fatal("failed recovery delayed current run")
	}
}

func TestFailedOpensYieldToWaitingContainer(t *testing.T) {
	source := newKubelet()
	manager, reader := finiteWorker(t, source, offLines())
	manager.shipper.settings.MaxStreams = 1
	manager.order = append(manager.order, "waiting")
	manager.targets["waiting"] = testTarget("waiting")
	manager.pipeline.timing.goneWait = time.Minute
	manager.active[reader.target.id] = &running{worker: reader, cancel: func() {}}
	manager.rotate(time.Now())
	source.failures["app"] = []error{io.ErrUnexpectedEOF, io.ErrUnexpectedEOF, io.ErrUnexpectedEOF}
	result := reader.run(t.Context())
	manager.retire(completion{id: reader.target.id, worker: reader, outcome: result})
	if result != outcomeUnavailable || manager.waitingCount(time.Now()) != 1 || len(manager.served) != 0 {
		t.Fatal("failed opens did not release slot for waiting container")
	}
}
