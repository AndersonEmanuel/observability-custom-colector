package traces

import (
	"context"
	"strings"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// batchQueue is how many requests may wait for the batching goroutine.
const batchQueue = 64

// batcher combines the spans of several requests, like otelcol.processor.batch: a batch is sent
// when it holds SendBatchSize spans, or Timeout after its first span, and never holds more than
// SendBatchMaxSize spans; the rest of a request goes to the next batch. Unlike Alloy, each request
// waits for the admission of the batches that hold its spans, so the sender learns of a failure.
type batcher struct {
	settings config.TracesBatch
	deliver  func(context.Context, otlp.TracesRequest) error
	// observe, when set, is told of every batch sent: what triggered it and its spans.
	observe  func(trigger string, spans int)
	items    chan *batchItem
	done     chan struct{}
	finished chan struct{}
	// stopping is closed first by stop, to free the requests waiting for room in items.
	stopping     chan struct{}
	stoppingOnce sync.Once
	// deliveries is the context of every batch sent. stop cancels it once shutdownTimeout has
	// passed: the batches not sent by then are answered errRetry without being sent.
	deliveries       context.Context
	cancelDeliveries context.CancelFunc

	closing sync.RWMutex
	closed  bool

	// Only the batching goroutine uses these.
	pending      []batchPart
	pendingSpans int
}

// batchItem is one request. remaining counts its spans not yet sent.
type batchItem struct {
	resources []otlp.ResourceSpans
	remaining int
	err       error
	result    chan error
	release   func()
}

// batchPart is the part of a request that is in the pending batch.
type batchPart struct {
	item      *batchItem
	resources []otlp.ResourceSpans
	spans     int
}

func newBatcher(settings config.TracesBatch, deliver func(context.Context, otlp.TracesRequest) error) *batcher {
	deliveries, cancelDeliveries := context.WithCancel(context.Background())
	return &batcher{
		settings: settings, deliver: deliver, items: make(chan *batchItem, batchQueue),
		done: make(chan struct{}), finished: make(chan struct{}), stopping: make(chan struct{}),
		deliveries: deliveries, cancelDeliveries: cancelDeliveries,
	}
}

// submit adds the spans of one request and waits for their admission. release is called once the
// batcher no longer holds them.
func (pendingBatch *batcher) submit(requestContext context.Context, request otlp.TracesRequest, spans int, release func()) error {
	item := &batchItem{resources: request.ResourceSpans, remaining: spans, result: make(chan error, 1), release: release}
	pendingBatch.closing.RLock()
	if pendingBatch.closed {
		pendingBatch.closing.RUnlock()
		release()
		return errRetry
	}
	select {
	case pendingBatch.items <- item:
		pendingBatch.closing.RUnlock()
	case <-pendingBatch.stopping:
		pendingBatch.closing.RUnlock()
		release()
		return errRetry
	case <-requestContext.Done():
		pendingBatch.closing.RUnlock()
		release()
		return errRetry
	}
	select {
	case err := <-item.result:
		return err
	case <-requestContext.Done():
		// The spans may still be sent: an application that sends them again may duplicate them.
		return errRetry
	}
}

// stop sends what is pending and waits for the batching goroutine to end. Past shutdownTimeout the
// batch being sent is cancelled and the rest are answered errRetry, so a destination that does not
// answer cannot hold the shutdown for longer.
func (pendingBatch *batcher) stop() {
	pendingBatch.stoppingOnce.Do(func() { close(pendingBatch.stopping) })
	pendingBatch.closing.Lock()
	alreadyClosed := pendingBatch.closed
	pendingBatch.closed = true
	pendingBatch.closing.Unlock()
	if !alreadyClosed {
		close(pendingBatch.done)
	}
	deadline := time.NewTimer(shutdownTimeout)
	defer deadline.Stop()
	select {
	case <-pendingBatch.finished:
	case <-deadline.C:
		pendingBatch.cancelDeliveries()
		<-pendingBatch.finished
	}
	pendingBatch.cancelDeliveries()
}

func (pendingBatch *batcher) run() {
	defer close(pendingBatch.finished)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	timerRunning := false
	for {
		select {
		case item := <-pendingBatch.items:
			pendingBatch.add(item)
			if pendingBatch.settings.Timeout == 0 {
				pendingBatch.flushAll("size")
			} else {
				pendingBatch.flushFull()
			}
			switch {
			case pendingBatch.pendingSpans > 0 && !timerRunning:
				timer.Reset(pendingBatch.settings.Timeout)
				timerRunning = true
			case pendingBatch.pendingSpans == 0 && timerRunning:
				timer.Stop()
				timerRunning = false
			}
		case <-timer.C:
			timerRunning = false
			pendingBatch.flushAll("timeout")
		case <-pendingBatch.done:
			timer.Stop()
			for {
				select {
				case item := <-pendingBatch.items:
					pendingBatch.add(item)
				default:
					pendingBatch.flushAll("shutdown")
					return
				}
			}
		}
	}
}

func (pendingBatch *batcher) add(item *batchItem) {
	pendingBatch.pending = append(pendingBatch.pending, batchPart{item: item, resources: item.resources, spans: item.remaining})
	pendingBatch.pendingSpans += item.remaining
	item.resources = nil
}

// flushFull sends batches while the size trigger or the maximum size is reached.
func (pendingBatch *batcher) flushFull() {
	for {
		trigger, maximum := pendingBatch.settings.SendBatchSize, pendingBatch.settings.SendBatchMaxSize
		if !(trigger > 0 && pendingBatch.pendingSpans >= trigger) && !(maximum > 0 && pendingBatch.pendingSpans >= maximum) {
			return
		}
		pendingBatch.flush("size")
	}
}

func (pendingBatch *batcher) flushAll(trigger string) {
	for pendingBatch.pendingSpans > 0 {
		pendingBatch.flush(trigger)
	}
}

// flush sends one batch of at most SendBatchMaxSize spans (all pending spans when it is 0) and gives
// its result to the requests that had spans in it.
func (pendingBatch *batcher) flush(trigger string) {
	limit := pendingBatch.settings.SendBatchMaxSize
	if limit <= 0 {
		limit = pendingBatch.pendingSpans
	}
	var parts []batchPart
	taken := 0
	for taken < limit && len(pendingBatch.pending) > 0 {
		part := pendingBatch.pending[0]
		if taken+part.spans <= limit {
			parts = append(parts, part)
			taken += part.spans
			pendingBatch.pending = pendingBatch.pending[1:]
			continue
		}
		head, tail := splitResources(part.resources, limit-taken)
		parts = append(parts, batchPart{item: part.item, resources: head, spans: limit - taken})
		pendingBatch.pending[0] = batchPart{item: part.item, resources: tail, spans: part.spans - (limit - taken)}
		taken = limit
	}
	pendingBatch.pendingSpans -= taken
	if len(pendingBatch.pending) == 0 {
		pendingBatch.pending = nil
	}
	err := errRetry
	if pendingBatch.deliveries.Err() == nil {
		if pendingBatch.observe != nil {
			pendingBatch.observe(trigger, taken)
		}
		err = pendingBatch.deliver(pendingBatch.deliveries, mergeResources(parts))
	}
	for _, part := range parts {
		item := part.item
		// The sender can retry only the entire request. A permanent rejection
		// must never hide a transient failure in another part.
		if item.err == nil || err == errRetry || (err == errFailed && item.err == errRejected) {
			item.err = err
		}
		item.remaining -= part.spans
		if item.remaining == 0 {
			item.result <- item.err
			item.release()
		}
	}
}

// splitResources returns the first count spans of resources, and the rest, keeping each span with
// its own resource.
func splitResources(resources []otlp.ResourceSpans, count int) (head, tail []otlp.ResourceSpans) {
	for index, resource := range resources {
		spans := 0
		for _, scope := range resource.ScopeSpans {
			spans += len(scope.Spans)
		}
		if spans <= count {
			head = append(head, resource)
			count -= spans
			continue
		}
		first := otlp.ResourceSpans{Resource: resource.Resource}
		rest := otlp.ResourceSpans{Resource: resource.Resource}
		for _, scope := range resource.ScopeSpans {
			cut := min(count, len(scope.Spans))
			count -= cut
			if cut > 0 {
				first.ScopeSpans = append(first.ScopeSpans, otlp.ScopeSpans{Spans: scope.Spans[:cut:cut]})
			}
			if cut < len(scope.Spans) {
				rest.ScopeSpans = append(rest.ScopeSpans, otlp.ScopeSpans{Spans: scope.Spans[cut:]})
			}
		}
		if len(first.ScopeSpans) > 0 {
			head = append(head, first)
		}
		tail = append(append(tail, rest), resources[index+1:]...)
		return head, tail
	}
	return head, nil
}

// mergeResources joins the parts into one request. Spans with the same resource share one entry;
// spans of different resources never do.
func mergeResources(parts []batchPart) otlp.TracesRequest {
	request := otlp.TracesRequest{}
	positions := map[string]int{}
	for _, part := range parts {
		for _, resource := range part.resources {
			key := resourceKey(resource.Resource)
			position, known := positions[key]
			if !known {
				position = len(request.ResourceSpans)
				positions[key] = position
				request.ResourceSpans = append(request.ResourceSpans, otlp.ResourceSpans{
					Resource: resource.Resource, ScopeSpans: []otlp.ScopeSpans{{}},
				})
			}
			scope := &request.ResourceSpans[position].ScopeSpans[0]
			for _, spans := range resource.ScopeSpans {
				scope.Spans = append(scope.Spans, spans.Spans...)
			}
		}
	}
	return request
}

func resourceKey(resource otlp.Resource) string {
	var key strings.Builder
	for _, attribute := range resource.Attributes {
		key.WriteString(attribute.Key)
		key.WriteByte(0)
		key.WriteString(attribute.Value.StringValue)
		key.WriteByte(0)
	}
	return key.String()
}
