package logship

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	// previousMaxBytes bounds the read of the run before a restart.
	previousMaxBytes = 256 * 1024
	// itemOverhead is what one queued item costs besides its text.
	itemOverhead = 256
	// The rotation check of Alloy's kubetail: the average gap between lines over the last 10,000
	// lines, used after 100 of them, at least 2 seconds; a stream silent for 3 times that is
	// reopened.
	rotationWindow         = 10_000
	rotationMinimumSamples = 100
	rotationMinimumGap     = 2 * time.Second
	rotationSilenceFactor  = 3
)

// outcome is why a worker or one of its requests ended.
type outcome int

const (
	outcomeRetry       outcome = iota // the stream ended or failed: open it again
	outcomeFinished                   // clean EOF of a terminated container
	outcomeStopped                    // the context ended
	outcomeUnavailable                // repeated open failures while another container waits
	outcomeForbidden                  // HTTP 403: no permission on pods/log
	outcomeGone                       // HTTP 404: the pod no longer exists
)

// replay skips the lines that the API sends again after a reconnect. It is fixed when the request
// is opened, as in Alloy: comparing with the previous line instead would drop the lines of stdout
// and stderr that arrive slightly out of order.
type replay struct {
	since     time.Time
	remaining uint64
	lateLines uint64 // out-of-order lines below the advancing cursor in this response
}

// record is the record being assembled from one or more physical lines.
type record struct {
	ordinal uint64
	text    []byte
	at      time.Time
	level   string
	lines   int
	updated time.Time
}

// arrivals estimates the usual gap between lines, for the rotation check. It keeps a running mean
// instead of Alloy's 10,000 stored gaps: 24 bytes per stream instead of 80 KB.
type arrivals struct {
	last    time.Time
	average time.Duration
	samples int
}

func (gaps *arrivals) add(now time.Time) {
	if !gaps.last.IsZero() {
		if gap := now.Sub(gaps.last); gap > 0 {
			gaps.samples++
			gaps.average += (gap - gaps.average) / time.Duration(min(gaps.samples, rotationWindow))
		}
	}
	gaps.last = now
}

// silenceLimit is how long the stream may stay silent before it is reopened.
func (gaps *arrivals) silenceLimit(fallback, minimumGap time.Duration) time.Duration {
	if gaps.samples < rotationMinimumSamples {
		return rotationSilenceFactor * fallback
	}
	return rotationSilenceFactor * max(gaps.average, minimumGap)
}

// worker reads one container. Only its own goroutine touches its fields, except the atomics.
type worker struct {
	process      func([]otlp.LogRecord, uint64) []otlp.LogRecord
	pipeline     *pipeline
	target       *target
	known        bool     // the position came from an earlier read
	cursor       position // after the last physical line read
	handed       position // after the last item given to the batcher
	pending      record
	keyLines     int
	lastActivity time.Time
	removed      atomic.Bool
	failures     atomic.Int32
	firstOpen    atomic.Pointer[time.Time]
	open         atomic.Bool
	lagSeconds   atomic.Int64
}

func (worker *worker) metric(name string, amount uint64, labels ...selfmetrics.Label) {
	worker.pipeline.count(name, amount, labels...)
}

// run reads the container until runContext ends, reconnecting with a randomized backoff from 10 ms
// to 1 minute, which a connection that lasted at least the maximum resets (Alloy's kubetail).
func (worker *worker) run(runContext context.Context) outcome {
	defer worker.flush()
	pipeline := worker.pipeline
	if processor, ok := pipeline.processor.(streamProcessor); ok {
		worker.process = processor.Prepare(worker.target.resource, pipeline.minLevel)
	}
	restarts := worker.target.container.Restarts
	if worker.cursor.finished && restarts != worker.cursor.restarts {
		// A completed generation cannot contribute timestamps or private-key state to the next.
		worker.cursor = position{restarts: worker.cursor.restarts, finished: true}
	}
	if worker.known && restarts > worker.cursor.restarts {
		if missed := restarts - worker.cursor.restarts - 1; missed > 0 {
			worker.metric("log_missed_restarts_total", uint64(missed)) // #nosec G115 -- positive
		}
		if !worker.cursor.finished || restarts > worker.cursor.restarts+1 {
			worker.cursor.finished = false
			if worker.readPrevious(runContext) == outcomeStopped {
				return outcomeStopped
			}
		}
		// The new run is read from its start: the timestamps and the private-key state of the
		// previous run, now handed over, do not apply to it.
		worker.cursor, worker.keyLines = position{restarts: restarts}, 0
	}
	worker.cursor.finished = false
	worker.cursor.restarts = restarts
	retry := newBackoff(pipeline.timing.backoffMinimum, pipeline.timing.backoffMaximum)
	for runContext.Err() == nil {
		if !pipeline.limiter.wait(runContext) || worker.removed.Load() {
			break
		}
		opened := time.Now()
		result := worker.follow(runContext)
		if result != outcomeRetry {
			return result
		}
		if runContext.Err() != nil || worker.removed.Load() {
			break
		}
		if worker.firstOpen.Load() != nil && time.Since(opened) >= pipeline.timing.backoffMaximum {
			retry.reset()
			worker.failures.Store(0)
		} else {
			// A failing endpoint must not monopolize a slot indefinitely. A worker
			// waiting for its first request token has no failures and keeps its turn.
			if worker.failures.Add(1) >= 3 && worker.firstOpen.Load() == nil && pipeline.waiting.Load() {
				return outcomeUnavailable
			}
		}
		worker.metric("log_stream_reconnects_total", 1)
		if !retry.wait(runContext) {
			break
		}
	}
	return outcomeStopped
}

// readPrevious reads the end of the run before a restart, which usually says why it stopped.
// A transient failure gets one retry from the last complete line. Cancellation
// preserves the old generation for the next worker, even during backoff.
func (worker *worker) readPrevious(runContext context.Context) outcome {
	for attempt := 0; attempt < 2; attempt++ {
		if !worker.pipeline.limiter.wait(runContext) {
			return outcomeStopped
		}
		result := worker.previousAttempt(runContext)
		if runContext.Err() != nil {
			return outcomeStopped
		}
		if result != outcomeRetry {
			return result
		}
		if attempt == 0 && !sleep(runContext, worker.pipeline.timing.backoffMinimum) {
			return outcomeStopped
		}
	}
	return outcomeRetry
}

func (worker *worker) previousAttempt(runContext context.Context) outcome {
	pipeline := worker.pipeline
	body, err := pipeline.source.Logs(runContext, worker.request(true))
	if err != nil {
		worker.metric("log_previous_reads_total", 1, selfmetrics.Label{Name: "result", Value: "failure"})
		switch reasonOf(err) {
		case "http_400", "http_403", "http_404":
			return outcomeGone
		}
		return outcomeRetry
	}
	defer func() { _ = body.Close() }()
	counting := &countingReader{reader: io.LimitReader(body, previousMaxBytes)}
	resume := replay{since: worker.cursor.last, remaining: worker.cursor.count}
	end := readLines(counting, time.Now, func() bool { return counting.read >= previousMaxBytes },
		func(line physicalLine) bool {
			worker.accept(line, &resume, time.Now())
			return runContext.Err() == nil
		})
	worker.flushPending()
	result := "success"
	switch {
	case end != readEndOfFile:
		result = "failure"
	case counting.read >= previousMaxBytes:
		result = "partial"
	}
	worker.metric("log_previous_reads_total", 1, selfmetrics.Label{Name: "result", Value: result})
	if end != readEndOfFile {
		return outcomeRetry
	}
	return outcomeFinished
}

func (worker *worker) request(previous bool) kube.LogRequest {
	request := kube.LogRequest{
		Namespace: worker.target.pod.Namespace, Pod: worker.target.pod.Name,
		Container: worker.target.container.Name, Since: worker.cursor.last,
	}
	if previous {
		request.Previous, request.MaxBytes = true, previousMaxBytes
	} else {
		request.Follow = !worker.target.container.Terminated
	}
	return request
}

// follow keeps one follow request open, at most for the stream's maximum age (Alloy: 1 hour), so
// that an API server that stops sending without closing cannot stall the container for ever.
func (worker *worker) follow(runContext context.Context) outcome {
	pipeline := worker.pipeline
	streamContext, cancel := context.WithTimeout(runContext, pipeline.timing.streamMaxAge)
	defer cancel()
	body, err := pipeline.source.Logs(streamContext, worker.request(false))
	if err != nil {
		switch reasonOf(err) {
		case "http_403":
			return outcomeForbidden
		case "http_404":
			return outcomeGone
		}
		return outcomeRetry
	}
	if worker.firstOpen.Load() == nil {
		opened := time.Now()
		worker.firstOpen.Store(&opened)
	}
	pipeline.opens.Add(1)
	watch := !worker.target.container.Terminated && pipeline.rotation.enabled(streamContext)
	worker.open.Store(true)
	defer worker.open.Store(false)
	if worker.consume(streamContext, cancel, body, watch) && worker.target.container.Terminated {
		// The marker travels through the batcher behind every record, even for an empty log.
		worker.cursor.finished = true
		return outcomeFinished
	}
	worker.flushPending() // the connection ended: what was assembled is complete
	return outcomeRetry
}

// consume reads the stream in a goroutine of its own, so that a record waiting for more lines and
// a silent stream are noticed while the read blocks. Only a clean EOF returns true.
func (worker *worker) consume(streamContext context.Context, stop context.CancelFunc, body io.ReadCloser, watch bool) bool {
	lines := make(chan physicalLine)
	ended := make(chan readEnd, 1)
	go func() {
		defer close(ended)
		ended <- readLines(body, time.Now, nil, func(line physicalLine) bool {
			select {
			case lines <- line:
				return true
			case <-streamContext.Done():
				return false
			}
		})
	}()
	defer func() {
		stop()
		_ = body.Close()
		<-ended
	}()
	resume := replay{since: worker.cursor.last, remaining: worker.cursor.count}
	var gaps arrivals
	worker.lastActivity = time.Now()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		timer.Reset(worker.wakeAfter(watch, &gaps))
		select {
		case line := <-lines:
			now := time.Now()
			gaps.add(now)
			worker.accept(line, &resume, now)
			worker.lastActivity = time.Now() // includes the time blocked by a full queue
		case end := <-ended:
			return end == readEndOfFile && streamContext.Err() == nil
		case <-streamContext.Done():
			return false
		case <-timer.C:
			now := time.Now()
			if watch && worker.pipeline.rotation.unaffected.Load() {
				watch = false
			}
			if worker.flushDue(now) {
				worker.flushPending()
			}
			if watch && !gaps.last.IsZero() && now.Sub(worker.lastActivity) > gaps.silenceLimit(worker.pipeline.timing.streamMaxAge, worker.pipeline.timing.rotationMinimumGap) {
				worker.metric("log_stream_stalls_total", 1)
				return false
			}
		}
	}
}

// wakeAfter is the time until a record or a position has waited long enough, or the stream has
// been silent too long.
func (worker *worker) wakeAfter(watch bool, gaps *arrivals) time.Duration {
	now := time.Now()
	wake := time.Hour
	if worker.pending.lines > 0 {
		wake = min(wake, worker.pending.updated.Add(worker.pipeline.timing.multilineWait).Sub(now))
	} else if worker.cursor != worker.handed {
		wake = min(wake, worker.lastActivity.Add(worker.pipeline.timing.multilineWait).Sub(now))
	}
	if watch && !gaps.last.IsZero() {
		wake = min(wake, worker.lastActivity.Add(gaps.silenceLimit(worker.pipeline.timing.streamMaxAge, worker.pipeline.timing.rotationMinimumGap)).Sub(now)+time.Millisecond)
	}
	return max(wake, time.Millisecond)
}

func (worker *worker) flushDue(now time.Time) bool {
	if worker.pending.lines > 0 {
		return !now.Before(worker.pending.updated.Add(worker.pipeline.timing.multilineWait))
	}
	return worker.cursor != worker.handed && !now.Before(worker.lastActivity.Add(worker.pipeline.timing.multilineWait))
}

// accept handles one physical line: replay, position, private keys, then record assembly.
func (worker *worker) accept(line physicalLine, resume *replay, now time.Time) {
	if line.stamp.IsZero() {
		// Like Alloy, a line without a timestamp is kept with the time it was read; it does not
		// move the position, so a reconnect may send it again.
		worker.pipeline.invalid.Add(1)
	} else {
		if !resume.since.IsZero() {
			if line.stamp.Before(resume.since) {
				return
			}
			if line.stamp.Equal(resume.since) && resume.remaining > 0 {
				resume.remaining--
				return
			}
		}
		worker.lagSeconds.Store(int64(max(0, now.Sub(line.stamp)) / time.Second))
	}
	worker.pipeline.received.Add(1)
	if line.truncated {
		worker.pipeline.truncated.Add(1)
	}
	before := worker.cursor
	ordinal := uint64(1)
	if !line.stamp.IsZero() {
		ordinal = worker.cursor.advance(line.stamp)
		if ordinal == 0 {
			// Older lines do not advance the saved timestamp. Give them distinct
			// ordinals within this response without keeping a map of timestamps.
			resume.lateLines++
			ordinal = resume.lateLines
		}
	}
	content := line.content
	if removableCharacters(content) {
		// Escapes and controls are removed before the private-key checks, so that colors cannot
		// hide a key header or end a key early. The cleaned line is the one assembled.
		content = []byte(telemetry.CleanLog(string(content)))
	}
	if worker.cursor.inKey {
		worker.keyLines++
		if endsKey(content) {
			worker.cursor.inKey, worker.keyLines = false, 0
			return
		}
		if keyMaterial(content) && worker.keyLines <= maxKeyLines {
			return // never sent, never kept
		}
		// Not part of a key: the key had no end line. Read on, as the line is not secret.
		worker.cursor.inKey, worker.keyLines = false, 0
		worker.pipeline.unterminated.Add(1)
	}
	if beginsKey(content) {
		worker.cursor.inKey, worker.keyLines = true, 0
	}
	if worker.pending.lines > 0 && worker.joins(content) {
		worker.pending.text = append(append(worker.pending.text, '\n'), content...)
		worker.pending.lines++
		worker.pending.updated = now
	} else {
		if worker.pending.lines > 0 {
			worker.flushAt(before)
		}
		at := line.stamp
		if at.IsZero() {
			at = now
		}
		worker.pending = record{ordinal: ordinal, text: append(worker.pending.text[:0], content...), at: at,
			level: levelOf(content), lines: 1, updated: now}
	}
	if worker.pipeline.multiline == multilineOff {
		worker.flushAt(worker.cursor)
	}
}

// joins says whether a line continues the record being assembled.
func (worker *worker) joins(content []byte) bool {
	pipeline := worker.pipeline
	if worker.pending.lines >= pipeline.maxLines || len(worker.pending.text)+1+len(content) > maxRecordBytes {
		return false
	}
	switch pipeline.multiline {
	case multilineFirstLine:
		return !pipeline.firstLine.Match(content)
	case multilineAuto:
		return continues(content)
	default:
		return false
	}
}

// flushPending hands over the record being assembled, or only the position when lines were read
// that make no record.
func (worker *worker) flushPending() {
	if worker.pending.lines > 0 {
		worker.flushAt(worker.cursor)
	} else if worker.cursor != worker.handed {
		worker.handoff(nil, worker.cursor)
	}
}

// flush is the last hand-over of a worker.
func (worker *worker) flush() { worker.flushPending() }

// flushAt masks the record, applies the level filter and the processor, and hands it over with the
// position after its last line.
func (worker *worker) flushAt(at position) {
	pending := worker.pending
	worker.pending = record{text: pending.text[:0]}
	var body string
	if worker.pipeline.processorMasks {
		body = telemetry.CleanText(string(pending.text), maxRecordBytes) // the processor masks it, last
	} else {
		body = telemetry.SanitizeText(string(pending.text), maxRecordBytes)
	}
	body = strings.TrimRight(body, " \t\r\n")
	var records []otlp.LogRecord
	if body != "" {
		item := otlp.LogRecord{
			TimeUnixNano: otlp.Nanos(pending.at.UnixNano()), // #nosec G115 -- after 1970
			SeverityText: pending.level, Body: otlp.Value{StringValue: body},
		}
		if worker.process != nil {
			records = worker.process([]otlp.LogRecord{item}, pending.ordinal)
		} else {
			item.SeverityNumber = severityNumber(pending.level)
			if item.SeverityNumber == 0 || item.SeverityNumber >= worker.pipeline.minLevel {
				records = worker.pipeline.processor.Process([]otlp.LogRecord{item}, worker.target.resource)
			}
		}
		if len(records) == 0 {
			worker.pipeline.filtered.Add(1)
		}
	}
	worker.handoff(records, at)
}

// handoff waits for room in the bounded queue: a full queue stops the reading, and the kubelet's
// log file is the buffer, as with Alloy. Only the drain timeout at shutdown gives up.
func (worker *worker) handoff(records []otlp.LogRecord, at position) bool {
	pipeline := worker.pipeline
	weight := itemOverhead
	for _, item := range records {
		weight += len(item.Body.StringValue) + len(item.SeverityText) + len(item.TraceID) + len(item.SpanID)
		for _, attribute := range item.Attributes {
			weight += 32 + len(attribute.Key) + len(attribute.Value.StringValue)
		}
	}
	if !pipeline.budget.acquire(pipeline.drain, weight) {
		return false
	}
	select {
	case pipeline.queue <- batchItem{target: worker.target, records: records, at: at, weight: weight}:
		worker.handed = at
		return true
	case <-pipeline.drain.Done():
		pipeline.budget.release(weight)
		return false
	}
}
