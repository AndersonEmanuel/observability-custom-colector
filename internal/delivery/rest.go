package delivery

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

const (
	intakePath     = "/api/v1/intake/telemetry"
	maxAttempts    = 4
	maxRetryAfter  = 60 * time.Second
	requestTimeout = 30 * time.Second
)

// REST posts batches with a few bounded retries.
type REST struct {
	url       string
	tokenPath string
	attempts  int
	compress  bool
	client    *http.Client
	sleep     func(context.Context, time.Duration)
}

// NewREST checks that the token file is usable.
func NewREST(settings config.REST) (*REST, error) {
	if _, err := config.ReadSecret(settings.TokenPath); err != nil {
		return nil, fmt.Errorf("COLLECTOR_CENTRAL_TOKEN_FILE: %w", err)
	}
	return newHTTP(settings.URL+intakePath, settings.TokenPath, maxAttempts, false), nil
}

// NewOTLP posts compressed OTLP JSON to one path of the OTLP receiver.
func NewOTLP(settings config.OTLP, path string, attempts int) (*REST, error) {
	if _, err := config.ReadSecret(settings.TokenPath); err != nil {
		return nil, fmt.Errorf("COLLECTOR_CENTRAL_OTLP_TOKEN_FILE: %w", err)
	}
	return newHTTP(settings.URL+path, settings.TokenPath, attempts, true), nil
}

func newHTTP(url, tokenPath string, attempts int, compress bool) *REST {
	return &REST{
		url:       url,
		tokenPath: tokenPath,
		attempts:  attempts,
		compress:  compress,
		client: &http.Client{
			Timeout: requestTimeout,
			// A redirect could carry the cluster token elsewhere.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		sleep: sleep,
	}
}

// Close releases idle connections.
func (rest *REST) Close() { rest.client.CloseIdleConnections() }

// Send posts one batch. It retries here only when the receiver is busy or unreachable.
func (rest *REST) Send(requestContext context.Context, body []byte) (Result, string) {
	if rest.compress {
		compressed, err := deflate(body)
		if err != nil {
			return Rejected, "not_compressed"
		}
		body = compressed
	}
	reason := ""
	for attempt := range rest.attempts {
		status, retryAfter := rest.post(requestContext, body)
		reason = "http_" + strconv.Itoa(status)
		switch status {
		case 0:
			reason = "unreachable"
		case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict,
			http.StatusRequestEntityTooLarge, http.StatusUnsupportedMediaType,
			http.StatusUnprocessableEntity:
			return Rejected, reason
		case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests,
			http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
		default:
			if status >= 200 && status < 300 {
				return Delivered, ""
			}
			// 401 and 403 among them: a credential is fixed outside the collector, and the batch
			// is still worth delivering then.
			return Retry, reason
		}
		if attempt+1 == rest.attempts || requestContext.Err() != nil {
			break
		}
		if retryAfter < 0 {
			jitter := time.Duration(rand.Int64N(int64(250 * time.Millisecond))) // #nosec G404 -- jitter
			retryAfter = 250*time.Millisecond<<attempt + jitter
		}
		rest.sleep(requestContext, retryAfter)
	}
	return Retry, reason
}

// post returns status 0 when there is no answer, and a negative delay without a valid Retry-After.
func (rest *REST) post(requestContext context.Context, body []byte) (int, time.Duration) {
	token, err := config.ReadSecret(rest.tokenPath) // read again: the mounted Secret can be rotated
	if err != nil {
		return 0, -1
	}
	request, err := http.NewRequestWithContext(requestContext, http.MethodPost, rest.url, bytes.NewReader(body))
	if err != nil {
		return 0, -1
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	if rest.compress {
		request.Header.Set("Content-Encoding", "gzip")
	}
	response, err := rest.client.Do(request)
	if err != nil {
		return 0, -1
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 {
		// After 101 the body is the upgraded connection, outside the request's timeout: a peer
		// that then stays silent would block a read for good, so it is closed unread.
		return response.StatusCode, -1
	}
	_, _ = io.CopyN(io.Discard, response.Body, 64*1024) // lets the connection be reused
	return response.StatusCode, retryAfter(response.Header.Get("Retry-After"))
}

func deflate(body []byte) ([]byte, error) {
	var compressed bytes.Buffer
	writer, err := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := writer.Write(body); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return compressed.Bytes(), nil
}

func retryAfter(raw string) time.Duration {
	seconds, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(seconds) {
		return -1
	}
	return time.Duration(min(max(seconds, 0), maxRetryAfter.Seconds()) * float64(time.Second))
}

func sleep(requestContext context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-requestContext.Done():
	case <-timer.C:
	}
}
