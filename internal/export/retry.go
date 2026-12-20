package export

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/netguard"
)

// outcomeKind is the delivery result of one batch after its retries.
type outcomeKind int

const (
	outcomeDelivered   outcomeKind = iota // accepted by the destination, possibly in part
	outcomePermanent                      // refused for good: retrying cannot help
	outcomeTemporary                      // still failing when the retries ended
	outcomeInterrupted                    // the collector stopped first
)

// statusLokiIngestionBlocked is the status that Loki answers, at its push and OTLP endpoints,
// when ingestion is blocked. It is not a success for log destinations.
const statusLokiIngestionBlocked = 260

// The fixed drop reasons. The Alloy vocabulary comes first.
const (
	reasonBatchTooLarge        = "batch_too_large"
	reasonEncodingFailed       = "encoding_failed"
	reasonIngesterError        = "ingester_error"
	reasonQueueFull            = "queue_is_full"
	reasonRateLimited          = "rate_limited"
	reasonStreamLimited        = "stream_limited"
	reasonCorrupt              = "corrupt"
	reasonQueueWriteFailed     = "queue_write_failed"
	reasonCredentialUnreadable = "credential_unreadable"
	reasonAddressRefused       = "address_refused"
	reasonRetryExhausted       = "retry_exhausted"
	reasonExpired              = "expired"
	reasonPartialRejection     = "partial_rejection"
	reasonShutdownTimeout      = "shutdown_timeout"
	reasonClosed               = "closed"
	reasonNoAnswer             = "no_answer"
)

var dropReasons = []string{reasonBatchTooLarge, reasonEncodingFailed, reasonIngesterError, reasonQueueFull,
	reasonRateLimited, reasonStreamLimited, reasonCorrupt, reasonQueueWriteFailed, reasonCredentialUnreadable,
	reasonAddressRefused, reasonRetryExhausted, reasonExpired, reasonPartialRejection, reasonShutdownTimeout,
	reasonClosed}

type outcome struct {
	kind     outcomeKind
	reason   string // a fixed word, never response text
	status   int
	rejected int // records refused in an OTLP partial success
	retry    bool
	delay    time.Duration
}

// attemptObserver receives each HTTP attempt for the delivery metrics.
type attemptObserver func(duration time.Duration, status int, retried bool)

// retryPolicy is the resolved retry behavior of one destination.
type retryPolicy struct {
	attempts          int // 0 means bounded only by the elapsed time
	initial, maximum  time.Duration
	elapsed           time.Duration
	alloyBackoff      bool // dskit doubling ranges (loki.write) instead of the OTel exponential backoff
	retryOnHTTP429    bool
	retryServerErrors bool // every 5xx is temporary (Loki); otherwise only 502, 503 and 504 (OTLP)
	timeout           time.Duration
}

func newRetryPolicy(destination config.Destination, signal int) retryPolicy {
	policy := retryPolicy{
		initial: destination.RetryInitialInterval, maximum: destination.RetryMaxInterval,
		elapsed: destination.RetryMaxElapsedTime, attempts: destination.RetryMaxRetries,
		alloyBackoff: signal == signalLogs, retryOnHTTP429: destination.RetryOnHTTP429,
		retryServerErrors: signal == signalLogs, timeout: destinationTimeout(destination, signal),
	}
	if policy.initial <= 0 {
		policy.initial = 5 * time.Second
		if signal == signalLogs {
			policy.initial = 500 * time.Millisecond
		}
	}
	if policy.maximum < policy.initial {
		policy.maximum = max(policy.initial, 30*time.Second)
		if signal == signalLogs {
			policy.maximum = 5 * time.Minute
		}
	}
	if !destination.RetryEnabled {
		policy.attempts, policy.elapsed = 1, 0
	}
	if policy.attempts == 0 && policy.elapsed == 0 {
		policy.attempts = 10 // never both unbounded
	}
	return policy
}

func destinationTimeout(destination config.Destination, signal int) time.Duration {
	if destination.Timeout > 0 {
		return destination.Timeout
	}
	if signal == signalLogs {
		return 10 * time.Second
	}
	return 30 * time.Second
}

// backoff returns the wait before retry number retry (0 for the first retry).
func (policy retryPolicy) backoff(retry int) time.Duration {
	if policy.alloyBackoff {
		// dskit, as pinned by Alloy: a random delay in [min<<n, 2*min<<n), capped at the maximum.
		low := policy.initial
		for range min(retry, 62) {
			if low >= policy.maximum/2 {
				low = policy.maximum
				break
			}
			low *= 2
		}
		high := low * 2
		if high > policy.maximum || high <= 0 {
			high = policy.maximum
		}
		if low >= high {
			return high
		}
		return low + time.Duration(rand.Int64N(int64(high-low))) // #nosec G404 -- jitter only
	}
	// OpenTelemetry exporter helper: multiplier 1.5, randomization factor 0.5, the base interval capped.
	interval := float64(policy.initial) * math.Pow(1.5, float64(min(retry, 64)))
	interval = min(interval, float64(policy.maximum))
	return time.Duration(interval * (0.5 + rand.Float64())) // #nosec G404 -- jitter only
}

// deliver sends one encoded request with the destination's retry policy. The context is the hard
// stop of the exporter: when it ends, the batch is interrupted, never reported as delivered or lost.
func (target *destination) deliver(hard context.Context, body []byte, contentEncoding string, count int, observe attemptObserver) outcome {
	policy := target.policy
	var deadline time.Time
	if policy.elapsed > 0 {
		deadline = time.Now().Add(policy.elapsed)
	}
	result := outcome{kind: outcomeTemporary, reason: reasonRetryExhausted}
	for attempt := 0; policy.attempts == 0 || attempt < policy.attempts; attempt++ {
		started := time.Now()
		result = target.attempt(hard, body, contentEncoding, count)
		if hard.Err() != nil {
			return outcome{kind: outcomeInterrupted}
		}
		if observe != nil {
			observe(time.Since(started), result.status, attempt > 0)
		}
		if result.kind != outcomeTemporary || !result.retry {
			return result
		}
		delay := policy.backoff(attempt)
		if result.delay > 0 {
			delay = max(delay, min(result.delay, policy.maximum))
		}
		if !deadline.IsZero() && time.Now().Add(delay).After(deadline) {
			break
		}
		if policy.attempts != 0 && attempt+1 >= policy.attempts {
			break
		}
		if !sleep(hard, delay) {
			return outcome{kind: outcomeInterrupted}
		}
	}
	if result.kind == outcomeTemporary && result.reason == reasonNoAnswer {
		result.reason = reasonRetryExhausted
	}
	return result
}

// attempt makes one HTTP request. Its result carries fixed words and the status only.
func (target *destination) attempt(hard context.Context, body []byte, contentEncoding string, count int) outcome {
	requestContext, cancel := context.WithTimeout(hard, target.policy.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(requestContext, http.MethodPost, target.configuration.URL, bytes.NewReader(body))
	if err != nil {
		return outcome{kind: outcomePermanent, reason: reasonEncodingFailed}
	}
	request.Header = target.headers.Clone()
	if target.configuration.AuthorizationPath != "" {
		authorization, readError := config.ReadSecret(target.configuration.AuthorizationPath)
		if readError != nil {
			return outcome{kind: outcomeTemporary, reason: reasonCredentialUnreadable, retry: true}
		}
		request.Header.Set("Authorization", authorization)
	}
	request.Header.Set("Content-Type", "application/x-protobuf")
	if target.loki {
		request.Header.Set("Content-Type", "application/json")
	}
	if contentEncoding != "" {
		request.Header.Set("Content-Encoding", contentEncoding)
	}
	if target.configuration.Tenant != "" {
		request.Header.Set("X-Scope-OrgID", target.configuration.Tenant)
	}
	response, err := target.http.Do(request)
	if err != nil {
		if errors.Is(err, netguard.ErrAddress) {
			return outcome{kind: outcomeTemporary, reason: reasonAddressRefused}
		}
		return outcome{kind: outcomeTemporary, reason: reasonNoAnswer, retry: true}
	}
	defer func() { _ = response.Body.Close() }()
	status := response.StatusCode
	if status == statusLokiIngestionBlocked && target.signal == signalLogs {
		// Loki answers 260 when ingestion is blocked: the logs were not stored, so they are kept.
		_, _ = io.CopyN(io.Discard, response.Body, 4<<10)
		return outcome{kind: outcomeTemporary, reason: reasonIngesterError, status: status, retry: true}
	}
	if status >= 200 && status < 300 {
		result := outcome{kind: outcomeDelivered, status: status}
		if !target.loki {
			result.rejected = partialSuccess(response.Body, count)
		} else {
			_, _ = io.CopyN(io.Discard, response.Body, 4<<10)
		}
		return result
	}
	if status < 200 {
		// An upgraded connection is closed without reading from it.
		return outcome{kind: outcomePermanent, reason: reasonIngesterError, status: status}
	}
	_, _ = io.CopyN(io.Discard, response.Body, 4<<10)
	result := outcome{kind: outcomePermanent, reason: reasonIngesterError, status: status}
	switch {
	case status == http.StatusRequestEntityTooLarge:
		result.reason = reasonBatchTooLarge
	case status == http.StatusTooManyRequests:
		result.reason = reasonRateLimited
		if target.policy.retryOnHTTP429 {
			result.kind, result.retry = outcomeTemporary, true
		}
	case status >= 500 && status < 600 && (target.policy.retryServerErrors || status == 502 || status == 503 || status == 504):
		result.kind, result.retry = outcomeTemporary, true
	}
	if result.retry && (status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable) {
		result.delay = retryAfter(response.Header.Get("Retry-After"))
	}
	return result
}

func sleep(hard context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return hard.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-hard.Done():
		return false
	case <-timer.C:
		return true
	}
}

// retryAfter reads the seconds or HTTP date of a Retry-After header; -1 when there is none.
func retryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return -1
	}
	if seconds, err := strconv.ParseUint(raw, 10, 32); err == nil {
		return time.Duration(seconds) * time.Second
	}
	if parsed, err := http.ParseTime(raw); err == nil {
		if delay := time.Until(parsed); delay >= 0 {
			return min(delay, 24*time.Hour)
		}
		return 0
	}
	return -1
}
