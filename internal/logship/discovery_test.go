package logship

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/kube"
)

// A pod that discovery publishes is followed at once, not at the next refresh.
func TestANewPodIsFollowedAsSoonAsItIsPublished(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "first"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport)
	shipper.timing.refresh = time.Hour
	stop := runShipper(t, shipper)
	defer stop()
	time.Sleep(20 * time.Millisecond)
	shipper.pods.Set([]inventory.Pod{testPod("pay", 0, "app")})
	eventually(t, "the record of the new pod", func() bool { return len(transport.sent()) == 1 })
}

func TestJobFinishedBeforeDiscoveryReadsOnceAcrossRestart(t *testing.T) {
	settings := offLines()
	settings.PositionsDirectory = t.TempDir()
	settings.ExcludePods = []string{"ignored*"}
	settings.ExcludeContainers = []string{"side*"}
	job := testPod("nightly", 0, "job", "empty", "sidecar")
	job.WorkloadKind = "Job"
	for index := range job.Containers {
		job.Containers[index].Terminated = true
	}
	excluded := job
	excluded.Name, excluded.UID = "ignored-job", "other"
	source := newKubelet()
	source.write("job", line(0, "one"), stamp(time.Second)+" last")
	transport := &recordingTransport{}
	shipper := newTestShipper(t, settings, source, transport, job, excluded)
	stop := runShipper(t, shipper)
	eventually(t, "committed final positions", func() bool {
		for _, name := range []string{"job", "empty"} {
			at, _ := shipper.store.get(identity("prod-a", job, name))
			if !at.finished {
				return false
			}
		}
		return true
	})
	stop()
	if strings.Join(transport.bodies(), ",") != "one,last" {
		t.Fatal("incomplete job")
	}
	restarted := newTestShipper(t, settings, source, transport, job, excluded, testPod("other", 0, "live"))
	stop = runShipper(t, restarted)
	eventually(t, "running container", func() bool { return source.openStreams() == 1 })
	stop()
	requests := source.requestList()
	if len(requests) != 3 || requests[0].Follow || requests[1].Follow || requests[2].Container != "live" {
		t.Fatal("finished or excluded container reopened")
	}
}

func TestTerminationDrainsAndNewGenerationIsRead(t *testing.T) {
	source := newKubelet()
	source.write("setup", line(0, "first"))
	transport := &recordingTransport{}
	pod := testPod("batch", 0, "setup")
	shipper := newTestShipper(t, offLines(), source, transport, pod)
	stop := runShipper(t, shipper)
	defer stop()
	eventually(t, "first record", func() bool { return len(transport.sent()) == 1 })
	source.write("setup", line(time.Second, "last"))
	pod.Containers[0].Terminated = true
	shipper.pods.Set([]inventory.Pod{pod})
	eventually(t, "terminated", func() bool { at, _ := shipper.store.get(identity("prod-a", pod, "setup")); return at.finished })
	source.mu.Lock()
	source.current["setup"] = []string{line(2*time.Second, "next")}
	source.mu.Unlock()
	pod.Containers[0].Restarts++
	shipper.pods.Set([]inventory.Pod{pod})
	eventually(t, "next generation", func() bool { return len(transport.sent()) == 3 })
	if strings.Join(transport.bodies(), ",") != "first,last,next" || len(source.requestList()) != 3 {
		t.Fatal("replayed a finished run")
	}
}

type finalResponse struct {
	reader *io.PipeReader
	opened chan struct{}
}

func (source *finalResponse) Logs(context.Context, kube.LogRequest) (io.ReadCloser, error) {
	select {
	case source.opened <- struct{}{}:
	default:
	}
	return source.reader, nil
}

func TestRemovalGraceDrainsExistingResponse(t *testing.T) {
	reader, writer := io.Pipe()
	defer writer.Close()
	source := &finalResponse{reader, make(chan struct{}, 1)}
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport, testPod("short", 0, "job"))
	shipper.timing.removalGrace = time.Second
	stop := runShipper(t, shipper)
	defer stop()
	select {
	case <-source.opened:
	case <-time.After(time.Second):
		t.Fatal("no request")
	}
	if _, err := io.WriteString(writer, line(0, "before")); err != nil {
		t.Fatal(err)
	}
	shipper.pods.Set(nil)
	time.Sleep(30 * time.Millisecond)
	if _, err := io.WriteString(writer, line(time.Second, "after")); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	eventually(t, "last line", func() bool { return len(transport.sent()) == 2 })
}

func TestSourceHealthReasonsAndRecovery(t *testing.T) {
	for _, reason := range []string{"forbidden", "reconnecting", "stream_limit"} {
		t.Run(reason, func(t *testing.T) {
			source := newKubelet()
			settings := offLines()
			switch reason {
			case "forbidden":
				source.failures["app"] = []error{&kube.Error{Resource: "pods/log", Reason: "http_403"}}
			case "reconnecting":
				for range 30 {
					source.failures["app"] = append(source.failures["app"], errors.New("unavailable"))
				}
			case "stream_limit":
				settings.MaxStreams = 1
			}
			shipper := newTestShipper(t, settings, source, &recordingTransport{}, testPod("pay", 0, "app", "other"))
			shipper.timing.forbiddenWait = 100 * time.Millisecond
			shipper.timing.backoffMaximum = 20 * time.Millisecond
			var degraded, recovered atomic.Bool
			shipper.SetHealthReporter(func(current string, unavailable bool) {
				if current == reason && !unavailable {
					degraded.Store(true)
				}
				if degraded.Load() && current == "ok" && !unavailable {
					recovered.Store(true)
				}
			})
			stop := runShipper(t, shipper)
			defer stop()
			eventually(t, "partial failure", degraded.Load)
			shipper.pods.Set([]inventory.Pod{testPod("pay", 0, "other")})
			eventually(t, "recovery", recovered.Load)
		})
	}
}

type interruptedJob struct {
	attempts atomic.Int32
}

func (source *interruptedJob) Logs(_ context.Context, request kube.LogRequest) (io.ReadCloser, error) {
	first := line(0, "complete")
	if source.attempts.Add(1) == 1 {
		return io.NopCloser(io.MultiReader(strings.NewReader(first+stamp(time.Second)+" par"), iotest.ErrReader(io.ErrUnexpectedEOF))), nil
	}
	if request.Follow || !request.Since.Equal(start) {
		return nil, errors.New("wrong resume position")
	}
	return io.NopCloser(strings.NewReader(first + line(time.Second, "partial recovered"))), nil
}

func TestInterruptedJobResumesOnlyAfterCompleteLines(t *testing.T) {
	source := &interruptedJob{}
	job := testPod("nightly", 0, "job")
	job.Containers[0].Terminated = true
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport, job)
	stop := runShipper(t, shipper)
	defer stop()
	eventually(t, "retried final read", func() bool {
		saved, _ := shipper.store.get(identity("prod-a", job, "job"))
		return saved.finished
	})
	if source.attempts.Load() != 2 || strings.Join(transport.bodies(), ",") != "complete,partial recovered" {
		t.Fatal("interrupted response was completed, replayed or truncated")
	}
}

func TestTotalLogOutageResetsWhenInventoryEmpties(t *testing.T) {
	source := newKubelet()
	source.failures["job"] = []error{&kube.Error{Resource: "pods/log", Reason: "http_403"}}
	shipper := newTestShipper(t, offLines(), source, &recordingTransport{}, testPod("nightly", 0, "job"))
	shipper.timing.forbiddenWait = time.Minute
	var outage, reset atomic.Bool
	shipper.SetHealthReporter(func(reason string, unavailable bool) {
		if reason == "forbidden" && unavailable {
			outage.Store(true)
		}
		if outage.Load() && !unavailable && reason == "ok" {
			reset.Store(true)
		}
	})
	stop := runShipper(t, shipper)
	defer stop()
	eventually(t, "complete outage", outage.Load)
	shipper.pods.Set(nil)
	eventually(t, "idle health", reset.Load)
}
