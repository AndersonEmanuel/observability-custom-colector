package export

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/netguard"
)

const maxCABytes = 64 << 10

type client struct{ clients map[string]*http.Client }

func newClient(settings config.Export) (*client, error) {
	var rootCAs *x509.CertPool
	if settings.CAPath != "" {
		file, err := os.Open(settings.CAPath)
		if err != nil {
			return nil, errors.New("COLLECTOR_EXPORT_CA_FILE cannot be read")
		}
		pem, err := io.ReadAll(io.LimitReader(file, maxCABytes+1))
		_ = file.Close()
		if err != nil {
			return nil, errors.New("COLLECTOR_EXPORT_CA_FILE cannot be read")
		}
		if len(pem) > maxCABytes {
			return nil, errors.New("COLLECTOR_EXPORT_CA_FILE is too large")
		}
		rootCAs, err = x509.SystemCertPool()
		if err != nil {
			rootCAs = x509.NewCertPool()
		}
		if !rootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("COLLECTOR_EXPORT_CA_FILE is not a certificate")
		}
	}
	result := &client{clients: map[string]*http.Client{}}
	for _, endpoint := range []string{settings.LogsURL, settings.TracesURL, settings.MetricsURL} {
		if endpoint == "" {
			continue
		}
		u, err := url.Parse(endpoint)
		if err != nil {
			return nil, errors.New("COLLECTOR_LOGS_EXPORT_URL, COLLECTOR_TRACES_EXPORT_URL or " +
				"COLLECTOR_METRICS_EXPORT_URL is invalid")
		}
		result.clients[endpoint] = &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{ // no Proxy: the variables of the environment are ignored
				TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: rootCAs},
				DialContext:     netguard.Dialer(settings.AllowExternal && u.Scheme == "https").DialContext,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return result, nil
}

func (c *client) close() {
	for _, httpClient := range c.clients {
		httpClient.CloseIdleConnections()
	}
}

func (c *client) send(ctx context.Context, endpoint, authPath, tenant string, body []byte) (bool, string) {
	httpClient := c.clients[endpoint]
	if httpClient == nil {
		return false, "address refused"
	}
	lastReason := ""
	for attempt := 0; attempt < 3; attempt++ {
		auth := ""
		if authPath != "" {
			var err error
			auth, err = config.ReadSecret(authPath)
			if err != nil {
				return false, "credential unreadable"
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(string(body)))
		if err != nil {
			return false, "invalid request"
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		if tenant != "" {
			req.Header.Set("X-Scope-OrgID", tenant)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return false, "canceled"
			}
			if errors.Is(err, netguard.ErrAddress) {
				return false, "address refused"
			}
			lastReason = "no answer"
			if attempt < 2 && wait(ctx, retryDelay(attempt)) {
				continue
			}
			return false, lastReason
		}
		_, _ = io.CopyN(io.Discard, resp.Body, 4096)
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return true, ""
		}
		retry := resp.StatusCode == 429 || resp.StatusCode == 502 || resp.StatusCode == 503 || resp.StatusCode == 504
		lastReason = "status " + strconv.Itoa(resp.StatusCode)
		if !retry {
			return false, lastReason
		}
		if attempt < 2 {
			delay := retryAfter(resp.Header.Get("Retry-After"))
			if delay < 0 {
				delay = retryDelay(attempt)
			}
			if !wait(ctx, delay) {
				return false, "canceled"
			}
		}
	}
	return false, lastReason
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
func retryDelay(attempt int) time.Duration {
	// #nosec G404 -- jitter between attempts, not a secret
	return 250*time.Millisecond<<attempt + time.Duration(rand.Int64N(int64(250*time.Millisecond)))
}
func retryAfter(raw string) time.Duration {
	n, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(n) {
		return -1
	}
	if n > 60 {
		return time.Minute
	}
	if n < 0 {
		return -1
	}
	return time.Duration(n * float64(time.Second))
}
