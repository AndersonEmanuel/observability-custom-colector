package traces

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

// TraceSubmitter admits traces to every export destination. It returns nil only once each of them
// has accepted the request, and an error when one refused it or the context ended.
type TraceSubmitter interface {
	SubmitTraces(requestContext context.Context, value otlp.TracesRequest) error
}

// The outcomes of a request that was not admitted. Only errRejected means that sending it again
// cannot help.
var (
	errRetry    = errors.New("not admitted")
	errRejected = errors.New("rejected")
	errFailed   = errors.New("failed")
)

// count samples the decoded spans and records what was received.
func (server *Server) count(spans *collected) *collected {
	spans, sampledOut := spans.sampled(server.samplingPercent)
	server.invalid.Add(int64(spans.invalid))
	server.rejected.Add(int64(spans.rejected))
	if server.selfMetrics != nil {
		if sampledOut > 0 {
			server.selfMetrics.Add("trace_spans_sampled_out_total", uint64(sampledOut))
		}
		server.selfMetrics.Add("trace_spans_received_total", uint64(spans.spans), selfmetrics.Label{Name: "result", Value: "received"})
		server.selfMetrics.Add("trace_spans_received_total", uint64(spans.invalid), selfmetrics.Label{Name: "result", Value: "invalid"})
		if spans.invalidParents > 0 {
			server.selfMetrics.Add("trace_spans_repaired_total", uint64(spans.invalidParents), selfmetrics.Label{Name: "reason", Value: "invalid_parent"})
		}
		if spans.rejected > 0 {
			server.selfMetrics.Add("trace_spans_received_total", uint64(spans.rejected), selfmetrics.Label{Name: "result", Value: "dropped"})
		}
	}
	return spans
}

// admit forwards the kept spans of one request with the identity of the pod. It returns nil only
// once they were admitted. The spans waiting for admission share COLLECTOR_TRACES_MAX_PENDING_SPANS.
func (server *Server) admit(requestContext context.Context, pod inventory.Pod, spans *collected) error {
	if spans.spans == 0 {
		return nil
	}
	requestContext, cancel := context.WithTimeout(requestContext, forwardTimeout)
	defer cancel()
	if requestContext.Err() != nil {
		return errRetry
	}
	cost := int64(spans.spans)
	if server.pending.Add(cost) > int64(server.settings.MaxPendingSpans) {
		server.pending.Add(-cost)
		server.refuse(&server.postponed, "pending_limit")
		return errRetry
	}
	release := func() { server.pending.Add(-cost) }
	request := server.request(pod, spans)
	var err error
	if pendingBatch := server.batch.Load(); pendingBatch != nil {
		err = pendingBatch.submit(requestContext, request, spans.spans, release)
	} else {
		err = server.deliverNow(requestContext, request)
		release()
	}
	switch {
	case err == nil:
		server.forwarded.Add(cost)
	case errors.Is(err, errRetry):
		server.refuse(&server.postponed, "not_admitted")
	case errors.Is(err, errRejected):
		server.countRefusal("rejected")
	default:
		server.countRefusal("request_failed")
	}
	return err
}

// refuse counts one refused request in the minute log and in the self metrics.
func (server *Server) refuse(counter *atomic.Int64, reason string) {
	counter.Add(1)
	server.countRefusal(reason)
}

// countRefusal counts one refused request in the self metrics, by a fixed reason.
func (server *Server) countRefusal(reason string) {
	if server.selfMetrics != nil {
		server.selfMetrics.Add("trace_requests_refused_total", 1, selfmetrics.Label{Name: "reason", Value: reason})
	}
}

// countBatch counts one batch sent by the batching goroutine, by what triggered it, and its spans.
func (server *Server) countBatch(trigger string, spans int) {
	if server.selfMetrics != nil && spans > 0 {
		server.selfMetrics.Add("trace_batches_sent_total", 1, selfmetrics.Label{Name: "trigger", Value: trigger})
		server.selfMetrics.Add("trace_batch_spans_total", uint64(spans)) // #nosec G115 -- positive
	}
}

// deliverNow sends one request without batching, with at most maxConcurrentDeliveries at a time.
func (server *Server) deliverNow(requestContext context.Context, request otlp.TracesRequest) error {
	select {
	case server.deliveries <- struct{}{}:
		defer func() { <-server.deliveries }()
	case <-requestContext.Done():
		return errRetry
	}
	return server.deliver(requestContext, request)
}

// request builds the OTLP request: one resource per service and version, with the pod's identity.
func (server *Server) request(pod inventory.Pod, spans *collected) otlp.TracesRequest {
	request := otlp.TracesRequest{}
	for _, group := range spans.groups {
		if len(group.spans) == 0 {
			continue
		}
		serviceName := group.service
		if serviceName == "" {
			serviceName = pod.Workload
		}
		attributes := otlp.ResourceAttributes(server.cluster, pod, serviceName, "")
		if group.version != "" {
			attributes = append(attributes, otlp.String("service.version", group.version))
		}
		request.ResourceSpans = append(request.ResourceSpans, otlp.ResourceSpans{
			Resource:   otlp.Resource{Attributes: attributes},
			ScopeSpans: []otlp.ScopeSpans{{Spans: group.spans}},
		})
	}
	return request
}

// deliverBatch has its own deadline because it can combine several requests.
func (server *Server) deliverBatch(batchContext context.Context, request otlp.TracesRequest) error {
	deliveryContext, cancel := context.WithTimeout(batchContext, forwardTimeout)
	defer cancel()
	return server.deliver(deliveryContext, request)
}

// deliver sends one request to the central instance or, without one, to the export destinations.
// With a central instance the export destinations get the request only after it accepted it, so an
// application that sends again after a refusal does not make them receive it twice.
func (server *Server) deliver(requestContext context.Context, request otlp.TracesRequest) error {
	if requestContext.Err() != nil {
		return errRetry
	}
	if delivery.IsStandalone(server.transport) {
		// Only a destination that confirms admission may answer: an unconfirmed offer could drop
		// spans that the sender was told were accepted.
		if server.submitter == nil {
			return errFailed
		}
		if err := server.submitter.SubmitTraces(requestContext, request); err != nil {
			return errRetry
		}
		return nil
	}
	body, err := json.Marshal(request)
	if err != nil {
		return errFailed
	}
	result, reason := server.transport.Send(requestContext, body)
	switch result {
	case delivery.Delivered:
		if server.exporter != nil {
			server.exporter.OfferTraces(request)
		}
		return nil
	case delivery.Rejected:
		server.log.Warn("traces rejected by the central instance", "reason", reason)
		return errRejected
	case delivery.Retry:
		return errRetry
	default:
		return errFailed
	}
}
