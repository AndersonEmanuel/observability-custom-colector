package export

import (
	"bytes"
	"compress/gzip"
	"errors"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

// shard is one ordered queue of a destination with its single sending worker.
type shard struct {
	owner    *destination
	number   int
	mu       sync.Mutex
	pending  []*fragment // admitted, oldest first
	inflight []*fragment // taken by the worker, still charged to the queue
	bytes    int         // physical bytes of reserved, pending and in-flight fragments
	items    int         // reserved, pending and in-flight fragments
	capacity int
	maxItems int
	notify   chan struct{}
	disk     *diskQueue
}

func (current *shard) reserve(item *fragment) bool {
	current.mu.Lock()
	defer current.mu.Unlock()
	if current.bytes+item.physical > current.capacity || current.items+1 > current.maxItems {
		return false
	}
	current.bytes += item.physical
	current.items++
	return true
}

func (current *shard) unreserve(exporter *Exporter, item *fragment) {
	current.mu.Lock()
	current.bytes -= item.physical
	current.items--
	current.mu.Unlock()
	if exporter != nil {
		exporter.capacityReleased()
	}
}

func (current *shard) push(item *fragment) {
	current.mu.Lock()
	current.pending = append(current.pending, item)
	current.mu.Unlock()
	select {
	case current.notify <- struct{}{}:
	default:
	}
}

// release frees the queue space of fragments that reached a terminal state.
func (current *shard) release(exporter *Exporter, batch []*fragment) {
	current.mu.Lock()
	for _, item := range batch {
		current.bytes -= item.physical
		current.items--
	}
	current.inflight = nil
	current.mu.Unlock()
	exporter.capacityReleased()
	exporter.setQueueMetric(current.owner)
}

// retain returns in-flight fragments to the head of the queue, in order; they stay on disk.
func (current *shard) retain(batch []*fragment) {
	current.mu.Lock()
	for _, item := range batch {
		item.body = nil
	}
	current.pending = append(append([]*fragment(nil), batch...), current.pending...)
	current.inflight = nil
	current.mu.Unlock()
}

// abandon runs after the workers have stopped: memory data is counted as dropped, disk data stays.
func (current *shard) abandon(exporter *Exporter) {
	current.mu.Lock()
	remaining := append(current.inflight, current.pending...)
	current.inflight, current.pending = nil, nil
	current.mu.Unlock()
	if current.disk != nil || len(remaining) == 0 {
		return
	}
	count, size := 0, 0
	for _, item := range remaining {
		count, size = count+item.count, size+item.size
	}
	exporter.drop(current.owner, reasonShutdownTimeout, count, size, 0)
	current.release(exporter, remaining)
}

// take waits for the next batch: the oldest fragments up to the batch size and stream limit. A
// batch that is not full waits until its first fragment is batch_wait old, as loki.write does.
// It returns nil when the shard has nothing left to send during a drain, or on the hard stop.
func (current *shard) take(exporter *Exporter) []*fragment {
	target := current.owner
	for {
		if exporter.hard.Err() != nil {
			return nil
		}
		current.mu.Lock()
		if len(current.pending) > 0 {
			count, full := current.candidates()
			wait := time.Until(current.pending[0].admitted.Add(target.batchWait))
			if full || target.batchWait <= 0 || wait <= 0 || exporter.draining() {
				batch := append([]*fragment(nil), current.pending[:count]...)
				clear(current.pending[:count])
				current.pending = current.pending[count:]
				current.inflight = batch
				current.mu.Unlock()
				return batch
			}
			current.mu.Unlock()
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-current.notify:
			case <-exporter.drain:
			case <-exporter.hard.Done():
			}
			timer.Stop()
			continue
		}
		// Test drain while the empty queue is still protected against a final push.
		draining := exporter.draining()
		current.mu.Unlock()
		if draining {
			return nil
		}
		select {
		case <-current.notify:
		case <-exporter.drain:
		case <-exporter.hard.Done():
		}
	}
}

// candidates counts the head fragments of the next batch; full means that the next one does not fit.
func (current *shard) candidates() (int, bool) {
	target := current.owner
	if target.batchLimit <= 0 {
		return 1, true
	}
	size, streams := current.pending[0].size, current.pending[0].streams
	count := 1
	for count < len(current.pending) && count < maxBatchFragments {
		next := current.pending[count]
		if size+next.size+1 > target.batchLimit || (target.configuration.MaxStreams > 0 && streams+next.streams > target.configuration.MaxStreams) {
			return count, true
		}
		size, streams, count = size+next.size+1, streams+next.streams, count+1
	}
	return count, size >= target.batchLimit || count == maxBatchFragments
}

// work is the single worker of a shard.
func (exporter *Exporter) work(current *shard) {
	defer exporter.workers.Done()
	for {
		batch := current.take(exporter)
		if batch == nil {
			return
		}
		if !exporter.process(current, batch) {
			return
		}
	}
}

// process sends one batch until it reaches a terminal state. It returns false when the worker
// must stop: on the hard stop, or during a drain when a disk batch cannot be delivered.
func (exporter *Exporter) process(current *shard, batch []*fragment) bool {
	target := current.owner
	pause := minimumStorageBackoff
	for {
		batch = exporter.load(current, batch)
		if batch == nil {
			return true
		}
		if len(batch) == 0 {
			// A disk read failed for a reason that may pass: keep the records and try again.
			current.retain(current.inflightCopy())
			if exporter.draining() || !sleep(exporter.hard, pause) {
				return false
			}
			pause = min(pause*2, maximumStorageBackoff)
			batch = current.take(exporter)
			if batch == nil {
				return false
			}
			continue
		}
		count, size := 0, 0
		for _, item := range batch {
			count, size = count+item.count, size+item.size
		}
		body := target.requestBody(batch)
		wire, encoding := body, ""
		if target.configuration.Compression == "gzip" {
			compressed, err := gzipBody(body)
			if err != nil {
				exporter.drop(target, reasonEncodingFailed, count, size, 0)
				exporter.dispose(current, batch)
				return true
			}
			wire, encoding = compressed, "gzip"
		}
		result := target.deliver(exporter.hard, wire, encoding, count, target.metrics.attempt)
		switch {
		case result.kind == outcomeDelivered:
			target.metrics.delivered(batch, count-result.rejected, size, len(wire))
			exporter.drop(target, reasonPartialRejection, result.rejected, 0, result.status)
			exporter.succeeded(target, count-result.rejected)
			exporter.dispose(current, batch)
			return true
		case result.kind == outcomeInterrupted:
			if current.disk != nil {
				current.retain(batch)
				return false
			}
			exporter.drop(target, reasonShutdownTimeout, count, size, 0)
			exporter.dispose(current, batch)
			return false
		case result.kind == outcomeTemporary && current.disk != nil:
			// A persistent record is kept through an outage, until it expires (WAL_MAX_SEGMENT_AGE).
			exporter.failed(target, result)
			if exporter.draining() {
				current.retain(batch)
				return false
			}
			if !sleep(exporter.hard, min(target.policy.maximum, maximumRetainedBackoff)) {
				current.retain(batch)
				return false
			}
		default:
			exporter.failed(target, result)
			exporter.drop(target, result.reason, count, size, result.status)
			exporter.dispose(current, batch)
			return true
		}
	}
}

func (current *shard) inflightCopy() []*fragment {
	current.mu.Lock()
	defer current.mu.Unlock()
	return append([]*fragment(nil), current.inflight...)
}

// load reads the disk records of a batch and drops the expired and corrupt ones. It returns nil
// when nothing is left to send and an empty batch when a read failed temporarily.
func (exporter *Exporter) load(current *shard, batch []*fragment) []*fragment {
	if current.disk == nil {
		return batch
	}
	target := current.owner
	maximumAge := target.configuration.WALMaxSegmentAge
	var kept, gone []*fragment
	for _, item := range batch {
		if maximumAge > 0 && time.Since(item.admitted) > maximumAge {
			exporter.drop(target, reasonExpired, item.count, item.size, 0)
			gone = append(gone, item)
			continue
		}
		if item.body == nil {
			body, err := current.disk.read(item)
			if errors.Is(err, errCorrupt) {
				target.metrics.add(&target.metrics.corruptRecords, 1)
				exporter.drop(target, reasonCorrupt, item.count, item.size, 0)
				gone = append(gone, item)
				continue
			}
			if err != nil {
				for _, loaded := range batch {
					loaded.body = nil
				}
				if len(gone) > 0 {
					exporter.removeRecords(current, gone)
					current.mu.Lock()
					current.inflight = without(current.inflight, gone)
					current.mu.Unlock()
				}
				return []*fragment{}
			}
			item.body = body
		}
		kept = append(kept, item)
	}
	if len(gone) > 0 {
		exporter.removeRecords(current, gone)
		current.mu.Lock()
		current.inflight = without(current.inflight, gone)
		current.mu.Unlock()
	}
	if len(kept) == 0 {
		current.mu.Lock()
		current.inflight = nil
		current.mu.Unlock()
		return nil
	}
	return kept
}

func without(items, removed []*fragment) []*fragment {
	var result []*fragment
	for _, item := range items {
		keep := true
		for _, gone := range removed {
			keep = keep && item != gone
		}
		if keep {
			result = append(result, item)
		}
	}
	return result
}

// removeRecords deletes terminal disk records and frees their space, outside of a batch.
func (exporter *Exporter) removeRecords(current *shard, items []*fragment) {
	removed := exporter.acknowledge(current, items)
	current.mu.Lock()
	for _, item := range removed {
		current.bytes -= item.physical
		current.items--
	}
	current.mu.Unlock()
	exporter.capacityReleased()
}

// dispose ends a batch: its disk records are removed, its queue space is freed.
func (exporter *Exporter) dispose(current *shard, batch []*fragment) {
	if current.disk != nil {
		for _, item := range batch {
			item.body = nil
		}
		batch = exporter.acknowledge(current, batch)
	}
	current.release(exporter, batch)
}

// acknowledge removes the disk records of terminal fragments and returns those whose file is gone.
// A file that cannot be removed stays charged to the queue, so that QUEUE_MAX_SIZE still bounds the
// directory, and its removal is retried with the WAL backoff (50ms to 30s) until it succeeds or
// the hard stop. A record left on disk then is sent again at the next start.
func (exporter *Exporter) acknowledge(current *shard, items []*fragment) []*fragment {
	target := current.owner
	removed := make([]*fragment, 0, len(items))
	delay := minimumStorageBackoff
	for {
		var failed []*fragment
		for _, item := range items {
			err := current.disk.remove(item)
			if errors.Is(err, errStorage) {
				target.metrics.add(&target.metrics.acknowledgeFailures, 1)
				failed = append(failed, item)
				continue
			}
			if err != nil {
				// The file is gone; only the durability of its removal is in doubt.
				target.metrics.add(&target.metrics.acknowledgeFailures, 1)
			}
			target.metrics.add(&target.metrics.reclaimedBytes, item.physical)
			removed = append(removed, item)
		}
		if len(failed) == 0 || !sleep(exporter.hard, delay) {
			return removed
		}
		items = failed
		delay = min(delay*2, maximumStorageBackoff)
	}
}

func (exporter *Exporter) succeeded(target *destination, count int) {
	registry := exporter.registry.Load()
	if registry == nil {
		return
	}
	labels := exporter.labels(target)
	if count > 0 {
		registry.Add("items_sent_total", uint64(count), labels...) // #nosec G115 -- positive
	}
	registry.Add("export_requests_total", 1, append(labels, selfLabel("result", "success"))...)
	registry.SetTimestamp("last_success_timestamp_seconds", time.Now(), labels...)
}

func (exporter *Exporter) failed(target *destination, result outcome) {
	if registry := exporter.registry.Load(); registry != nil {
		registry.Add("export_requests_total", 1, append(exporter.labels(target), selfLabel("result", "failure"))...)
	}
	exporter.warn(target, "collector export request failed", result.status, 0, result.reason)
}

// The gzip writers are reused through a pool; their buffers belong to each request.
var gzipWriters = sync.Pool{New: func() any { return gzip.NewWriter(nil) }}

func gzipBody(body []byte) ([]byte, error) {
	var buffer bytes.Buffer
	buffer.Grow(len(body)/4 + 64)
	writer, _ := gzipWriters.Get().(*gzip.Writer)
	writer.Reset(&buffer)
	_, writeError := writer.Write(body)
	closeError := writer.Close()
	writer.Reset(nil)
	gzipWriters.Put(writer)
	if err := errors.Join(writeError, closeError); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// selfLabel is one fixed label of the self-metrics registry.
func selfLabel(name, value string) selfmetrics.Label {
	return selfmetrics.Label{Name: name, Value: value}
}
