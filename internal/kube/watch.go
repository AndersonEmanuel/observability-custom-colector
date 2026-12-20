package kube

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

// watchReadSize is the buffer of one watch stream. An event longer than it is assembled in parts,
// within the event and buffer limits.
const watchReadSize = 32 << 10

// maxPrematureEnds is how many short empty watches in a row make a source be listed again.
const maxPrematureEnds = 3

var errEventTooLarge = errors.New("watch event too large")

// watch follows one source from its resource version until the server ends the stream, the
// timeout passes, or an event is refused. It returns how many events it applied. A nil error is a
// clean end: the caller resumes from the last version.
func (discovery *Discovery) watch(parent context.Context, input *source) (int, error) {
	timeout := discovery.options.Timeout
	if discovery.options.Resync > 0 {
		timeout = min(timeout, discovery.options.Resync)
	}
	discovery.mutex.Lock()
	version := input.version
	discovery.mutex.Unlock()
	query := discovery.query(input)
	query.Set("watch", "true")
	query.Set("allowWatchBookmarks", "true")
	query.Set("resourceVersion", version)
	query.Set("timeoutSeconds", strconv.Itoa(max(1, int(timeout.Seconds()))))
	// The server ends the stream at timeoutSeconds; the deadline is for a server that does not.
	watchContext, cancel := context.WithTimeout(parent, timeout+headerTimeout)
	defer cancel()
	body, err := discovery.client.getStream(watchContext, input.kind, input.path+"?"+query.Encode(), "application/json")
	discovery.add("kubernetes_requests_total", 1, selfmetrics.Label{Name: "operation", Value: "watch"}, result(err))
	if err != nil {
		return 0, err
	}
	defer func() { _ = body.Close() }()
	// An accepted watch does not make the cache authoritative by itself: the server may replay
	// changes since the version, and a broken proxy may answer 200 and end at once.
	discovery.mutex.Lock()
	input.streaming, input.failed = true, false
	started := discovery.now()
	discovery.mutex.Unlock()
	defer func() {
		discovery.mutex.Lock()
		input.streaming = false
		discovery.mutex.Unlock()
	}()
	reader := bufio.NewReaderSize(body, watchReadSize)
	applied := 0
	for {
		raw, err := discovery.frame(reader)
		if errors.Is(err, io.EOF) && len(raw) == 0 {
			discovery.ended(input, applied, started)
			return applied, nil
		}
		if err != nil {
			if errors.Is(err, errEventTooLarge) || errors.Is(err, io.EOF) { // io.EOF: a cut event
				return applied, &Error{input.kind, "invalid_response"}
			}
			return applied, &Error{input.kind, failureReason(err)}
		}
		if err := discovery.apply(input, raw); err != nil {
			return applied, err
		}
		applied++
	}
}

// ended records the clean end of a watch that applied events and started at started. Only a stream
// that applied an event or bookmark, or stayed open healthyWatch, shows that the cache matches the
// cluster. A short empty one does not; after maxPrematureEnds of them in a row, the source is
// listed again instead of resumed.
func (discovery *Discovery) ended(input *source, applied int, started time.Time) {
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	now := discovery.now()
	if applied > 0 || now.Sub(started) >= healthyWatch {
		input.authoritativeAt, input.prematureEnds = now, 0
		return
	}
	input.prematureEnds++
	if input.prematureEnds >= maxPrematureEnds {
		input.version, input.prematureEnds = "", 0
	}
}

// frame reads one newline-ended event. Its bytes count against the event limit and, while it is
// read, against the limit shared by every stream, so slow peers cannot each pin a large event.
func (discovery *Discovery) frame(reader *bufio.Reader) ([]byte, error) {
	var raw []byte
	defer func() { discovery.framedBytes.Add(-int64(len(raw))) }()
	for {
		fragment, err := reader.ReadSlice('\n')
		if len(raw)+len(fragment) > discovery.options.EventBytes {
			return raw, errEventTooLarge
		}
		if discovery.framedBytes.Add(int64(len(fragment))) > int64(discovery.options.BufferBytes) {
			discovery.framedBytes.Add(-int64(len(fragment)))
			return raw, errEventTooLarge
		}
		raw = append(raw, fragment...)
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			return raw, err
		}
		return raw, nil
	}
}

// watchEvent is one line of a watch stream.
type watchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}

// apply changes the cache with one event. An object that cannot be read is skipped and counted,
// and the stream goes on; an event that is not a watch event ends the stream, and the source is
// listed again.
func (discovery *Discovery) apply(input *source, raw []byte) error {
	invalid := &Error{input.kind, "invalid_response"}
	var event watchEvent
	if json.Unmarshal(raw, &event) != nil || len(event.Object) == 0 {
		return invalid
	}
	eventType := strings.ToLower(event.Type)
	switch event.Type {
	case "ADDED", "MODIFIED", "DELETED", "BOOKMARK":
	case "ERROR":
		discovery.add("kubernetes_watch_events_total", 1, selfmetrics.Label{Name: "type", Value: "error"})
		var status struct {
			Code   int    `json:"code"`
			Reason string `json:"reason"`
		}
		if json.Unmarshal(event.Object, &status) != nil {
			return invalid
		}
		if status.Reason == "Expired" || status.Reason == "Gone" {
			status.Code = 410
		}
		if status.Code < 400 || status.Code > 599 {
			return invalid
		}
		return &Error{input.kind, "http_" + strconv.Itoa(status.Code)}
	default:
		return invalid
	}
	var header struct {
		Metadata struct {
			Name            string `json:"name"`
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if json.Unmarshal(event.Object, &header) != nil || header.Metadata.ResourceVersion == "" ||
		len(header.Metadata.ResourceVersion) > maxResourceVersion {
		return invalid // without a version, resuming would miss events
	}
	discovery.add("kubernetes_watch_events_total", 1, selfmetrics.Label{Name: "type", Value: eventType})
	var name string
	var object cachedObject
	valid := false
	if event.Type == "ADDED" || event.Type == "MODIFIED" {
		name, object, valid = decodeObject(input, event.Object)
		if !valid {
			discovery.add("kubernetes_objects_skipped_total", 1, selfmetrics.Label{Name: "reason", Value: "malformed"})
		}
	}
	discovery.mutex.Lock()
	defer discovery.mutex.Unlock()
	now := discovery.now()
	input.version, input.authoritativeAt = header.Metadata.ResourceVersion, now
	switch {
	case event.Type == "DELETED":
		discovery.remove(input, header.Metadata.Name)
	case valid:
		discovery.store(input, name, object)
	case event.Type != "BOOKMARK":
		discovery.skipped++
		// The object changed and cannot be read: an older copy would be wrong, so it goes.
		discovery.remove(input, header.Metadata.Name)
	}
	return nil
}

// remove deletes one cached object. The mutex is held.
func (discovery *Discovery) remove(input *source, name string) {
	old, known := input.objects[name]
	if !known {
		return
	}
	objects := input.objects
	budget := discovery.budgets[input.kind]
	budget.count--
	budget.reserved += budget.unused(len(objects)-1) - budget.unused(len(objects))
	delete(objects, name)
	input.bytes -= old.size
	discovery.cacheBytes -= old.size
	discovery.dirty = true
}

// store adds or replaces one cached object, within the object and byte caps. The mutex is held.
func (discovery *Discovery) store(input *source, name string, object cachedObject) {
	old, known := input.objects[name]
	budget := discovery.budgets[input.kind]
	count := len(input.objects)
	othersReserved := budget.reserved - budget.unused(count)
	// The room reserved by lists in progress is not free.
	fits := discovery.cacheBytes+discovery.pendingBytes-old.size+object.size <= discovery.options.CacheBytes
	if !known && !budget.allows(count, budget.count-count, othersReserved, discovery.client.maxItems) || !fits {
		discovery.skipped++
		if !input.truncated || object.size < input.smallestSkipped {
			input.smallestSkipped = object.size
		}
		input.truncated = true
		discovery.add("kubernetes_objects_skipped_total", 1, selfmetrics.Label{Name: "reason", Value: "capacity"})
		if known { // keep the accounting right: the old copy is out of date
			discovery.remove(input, name)
		}
		return
	}
	if !known {
		budget.count++
		budget.reserved += budget.unused(count+1) - budget.unused(count)
	}
	input.objects[name] = object
	input.bytes += object.size - old.size
	discovery.cacheBytes += object.size - old.size
	discovery.dirty = true
	if pod, ok := object.value.(*Pod); ok && slices.Contains(discovery.client.logNamespaces, input.namespace) {
		previous, _ := old.value.(*Pod)
		if newLogStream(previous, pod) {
			discovery.requestPublication()
		}
	}
}

// An ADDED pod often has no readable containers yet. Wake on the first usable
// status of each run, including a job already terminated when the watch caught up.
func newLogStream(previous, current *Pod) bool {
	if previous == nil || previous.Metadata.UID != current.Metadata.UID {
		previous = &Pod{}
	}
	return newRun(previous.Status.ContainerStatuses, current.Status.ContainerStatuses) ||
		newRun(previous.Status.InitContainerStatuses, current.Status.InitContainerStatuses) ||
		newRun(previous.Status.EphemeralContainerStatuses, current.Status.EphemeralContainerStatuses)
}

// Compare in one pass. Reordered statuses can cause an extra publication.
func newRun(previous, current []ContainerStatus) bool {
	for index, status := range current {
		if status.State.Waiting != nil {
			continue
		}
		if index >= len(previous) || previous[index].Name != status.Name ||
			previous[index].State.Waiting != nil || previous[index].RestartCount != status.RestartCount {
			return true
		}
	}
	return false
}
