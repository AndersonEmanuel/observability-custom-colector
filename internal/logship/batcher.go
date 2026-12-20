package logship

import (
	"context"
	"encoding/json"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

const (
	// maxBatchRecords is half of what the central receiver accepts in one request.
	maxBatchRecords = 5_000
	// recordJSONOverhead is the JSON of a record besides its texts, with a 20-digit time.
	recordJSONOverhead = 96
	// maxExportAttempts bounds a destination that refuses a batch for another reason than a full
	// queue; a full queue makes SubmitLogs wait, not fail.
	maxExportAttempts = 5
)

// batchItem is a record of one container, or only its position when its lines made no record.
type batchItem struct {
	target  *target
	records []otlp.LogRecord
	at      position
	weight  int
}

// batch groups the records by container, so the resource attributes are written once.
type batch struct {
	request   otlp.LogsRequest
	groups    map[string]int
	positions map[string]position
	bytes     int
	records   int
}

func newBatch() batch {
	return batch{groups: map[string]int{}, positions: map[string]position{}}
}

// batcher sends a batch when it reaches COLLECTOR_LOGS_MAX_SIZE of encoded JSON or 5,000 records,
// or 1 second after its first item (loki.write's batch_size and batch_wait). It commits a
// container's position only when the destinations have the batch.
type batcher struct {
	pipeline      *pipeline
	transport     delivery.Transport
	submitter     LogSubmitter
	exporter      export.Sink
	store         *positionStore
	maxBytes      int
	pending       batch
	lastRejection time.Time
}

func (sender *batcher) run(drainContext context.Context) {
	sender.pending = newBatch()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		select {
		case item, open := <-sender.pipeline.queue:
			if !open {
				sender.flush(drainContext)
				return
			}
			sender.pipeline.budget.release(item.weight)
			if sender.add(drainContext, item) {
				timer.Reset(sender.pipeline.timing.batchWait)
			}
		case <-timer.C:
			sender.flush(drainContext)
		}
	}
}

// add puts an item in the batch and says whether the batch was empty before.
func (sender *batcher) add(drainContext context.Context, item batchItem) (first bool) {
	size := 0
	for _, value := range item.records {
		size += recordSize(value)
	}
	if _, grouped := sender.pending.groups[item.target.id]; len(item.records) > 0 && sender.pending.records > 0 {
		added := size
		if !grouped {
			added += item.target.encodedSize
		}
		if sender.pending.bytes+added > sender.maxBytes || sender.pending.records+len(item.records) > maxBatchRecords {
			sender.flush(drainContext)
		}
	}
	first = len(sender.pending.positions) == 0
	if len(item.records) > 0 {
		index, known := sender.pending.groups[item.target.id]
		if !known {
			size += item.target.encodedSize
			index = len(sender.pending.request.ResourceLogs)
			sender.pending.groups[item.target.id] = index
			sender.pending.request.ResourceLogs = append(sender.pending.request.ResourceLogs, otlp.ResourceLogs{
				Resource: item.target.resource, ScopeLogs: []otlp.ScopeLogs{{}},
			})
		}
		scope := &sender.pending.request.ResourceLogs[index].ScopeLogs[0]
		scope.LogRecords = append(scope.LogRecords, item.records...)
		sender.pending.records += len(item.records)
		sender.pending.bytes += size
	}
	sender.pending.positions[item.target.id] = item.at
	if sender.pending.bytes >= sender.maxBytes || sender.pending.records >= maxBatchRecords {
		sender.flush(drainContext)
		return false
	}
	return first
}

// flush delivers the batch and commits its positions. Without delivery before the drain timeout,
// nothing is committed and the lines are read again after a restart.
func (sender *batcher) flush(drainContext context.Context) {
	pending := sender.pending
	sender.pending = newBatch()
	// A position-only EOF marker must never pass a failed batch during shutdown.
	if len(pending.positions) == 0 || drainContext.Err() != nil {
		return
	}
	if pending.records > 0 && !sender.deliver(drainContext, pending.request) {
		return
	}
	for id, at := range pending.positions {
		sender.store.commit(id, at)
	}
}

// deliver splits only size and validation failures that could be isolated to a record.
func (sender *batcher) deliver(drainContext context.Context, request otlp.LogsRequest) bool {
	parts := []otlp.LogsRequest{request}
	for len(parts) > 0 {
		part := parts[0]
		parts = parts[1:]
		result, reason := sender.sendCentral(drainContext, part)
		if result == delivery.Retry {
			return false
		}
		records := countRecords(part)
		if result == delivery.Rejected {
			if records > 1 && (reason == "http_400" || reason == "http_413" || reason == "http_422" || reason == "too_large") {
				first, second := split(part)
				parts = append([]otlp.LogsRequest{first, second}, parts...)
				continue
			}
			sender.pipeline.count("log_lines_total", uint64(records), selfmetrics.Label{Name: "result", Value: "dropped"}) // #nosec G115
			continue
		}
		if !sender.export(drainContext, part, records) {
			return false
		}
		sender.pipeline.count("log_lines_total", uint64(records), selfmetrics.Label{Name: "result", Value: "sent"}) // #nosec G115
	}
	return true
}

// sendCentral retries a postponed batch until it is accepted or refused for good. Waiting here is
// the backpressure that stops the readers.
func (sender *batcher) sendCentral(drainContext context.Context, part otlp.LogsRequest) (delivery.Result, string) {
	if delivery.IsStandalone(sender.transport) {
		return delivery.Delivered, "" // no central instance: nothing to encode
	}
	body, err := json.Marshal(part)
	if err != nil {
		return delivery.Rejected, "encoding"
	}
	retry := newBackoff(sender.pipeline.timing.deliveryBackoffMinimum, sender.pipeline.timing.deliveryBackoffMaximum)
	warned := false
	for {
		result, reason := sender.transport.Send(drainContext, body)
		switch result {
		case delivery.Delivered:
			return result, reason
		case delivery.Rejected:
			if time.Since(sender.lastRejection) >= time.Minute {
				sender.lastRejection = time.Now()
				sender.pipeline.log.Warn("log records rejected", "reason", reason, "records", countRecords(part))
			}
			return result, reason
		}
		if !warned {
			sender.pipeline.log.Warn("log delivery postponed", "reason", reason, "records", countRecords(part))
			warned = true
		}
		if !retry.wait(drainContext) {
			return delivery.Retry, reason
		}
	}
}

// export gives the batch to the optional destinations. SubmitLogs waits while their queues are
// full, like Alloy's loki.write; an older exporter without it only offers.
func (sender *batcher) export(drainContext context.Context, part otlp.LogsRequest, records int) bool {
	if sender.submitter == nil {
		if sender.exporter != nil {
			sender.exporter.OfferLogs(part)
		}
		return true
	}
	retry := newBackoff(sender.pipeline.timing.deliveryBackoffMinimum, sender.pipeline.timing.deliveryBackoffMaximum)
	for attempt := 1; ; attempt++ {
		err := sender.submitter.SubmitLogs(drainContext, part)
		if err == nil {
			return true
		}
		if drainContext.Err() != nil {
			return false
		}
		if attempt >= maxExportAttempts {
			sender.pipeline.log.Warn("log export refused", "records", records)
			sender.pipeline.count("log_lines_total", uint64(records), selfmetrics.Label{Name: "result", Value: "dropped"}) // #nosec G115
			return true
		}
		if !retry.wait(drainContext) {
			return false
		}
	}
}

func countRecords(request otlp.LogsRequest) int {
	count := 0
	for _, resource := range request.ResourceLogs {
		for _, scope := range resource.ScopeLogs {
			count += len(scope.LogRecords)
		}
	}
	return count
}

// split cuts a request in two halves of records, keeping their order and resources.
func split(request otlp.LogsRequest) (first, second otlp.LogsRequest) {
	half := countRecords(request) / 2
	seen := 0
	for _, resource := range request.ResourceLogs {
		for _, scope := range resource.ScopeLogs {
			records := scope.LogRecords
			if take := min(len(records), max(0, half-seen)); take > 0 {
				first.ResourceLogs = append(first.ResourceLogs, otlp.ResourceLogs{
					Resource: resource.Resource, ScopeLogs: []otlp.ScopeLogs{{LogRecords: records[:take]}},
				})
				records = records[take:]
				seen += take
			}
			if len(records) > 0 {
				second.ResourceLogs = append(second.ResourceLogs, otlp.ResourceLogs{
					Resource: resource.Resource, ScopeLogs: []otlp.ScopeLogs{{LogRecords: records}},
				})
			}
		}
	}
	return first, second
}

// recordSize is an upper bound of the JSON of a record.
func recordSize(value otlp.LogRecord) int {
	size := recordJSONOverhead + jsonStringSize(value.SeverityText) + jsonStringSize(value.Body.StringValue)
	if value.SeverityNumber != 0 {
		size += len(`,"severityNumber":24`) // OTLP severity ranges from 1 through 24.
	}
	if value.TraceID != "" || value.SpanID != "" {
		size += 32 + jsonStringSize(value.TraceID) + jsonStringSize(value.SpanID)
	}
	if len(value.Attributes) > 0 {
		size += 16
		for _, attribute := range value.Attributes {
			size += 40 + jsonStringSize(attribute.Key) + jsonStringSize(attribute.Value.StringValue)
		}
	}
	return size
}

// jsonStringSize is an upper bound of a string in JSON, where Go writes <, > and & as <.
func jsonStringSize(text string) int {
	size := 2
	for index := 0; index < len(text); index++ {
		switch character := text[index]; {
		case character == '"' || character == '\\':
			size += 2
		case character < 0x20 || character == '<' || character == '>' || character == '&':
			size += 6
		case character == 0xE2: // U+2028 and U+2029 become   and
			size += 4
		default:
			size++
		}
	}
	return size
}

// resourceSize is the JSON of a container's resource and the record list around it.
func resourceSize(resource otlp.Resource) int {
	encoded, err := json.Marshal(otlp.ResourceLogs{Resource: resource, ScopeLogs: []otlp.ScopeLogs{{}}})
	if err != nil {
		return 1024
	}
	return len(encoded) + 1
}
