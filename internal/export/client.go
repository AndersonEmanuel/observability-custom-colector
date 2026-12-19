package export

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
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

const (
	maxCABytes          = 64 << 10
	maxCertificateBytes = 64 << 10
	maxHeadersBytes     = 8 << 10
	maxHeaderLines      = 16
)

type client struct {
	clients map[string]*http.Client
	headers map[string]http.Header
}

func newClient(settings config.Export) (*client, error) {
	result := &client{clients: map[string]*http.Client{}, headers: map[string]http.Header{}}
	for signal, destinations := range settings.Destinations {
		for index, destination := range destinations {
			if err := result.add(destination, settings.AllowExternal, signal, index); err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

func (client *client) add(destination config.Destination, sharedAllowExternal bool, signal, index int) error {
	parsed, err := url.Parse(destination.URL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" || parsed.User != nil {
		return fmt.Errorf("%s must be an http(s) URL", endpointName(signal, index))
	}
	rootCAs, err := readCA(destination.CAPath, signal, index)
	if err != nil {
		return err
	}
	certificate, err := readClientCertificate(destination, signal, index)
	if err != nil {
		return err
	}
	headers, err := readHeaders(destination.HeadersPath, signal, index)
	if err != nil {
		return err
	}
	timeout := destination.Timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}
	key := destinationKey(destination)
	client.clients[key] = &http.Client{Timeout: timeout, Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: rootCAs, Certificates: certificate}, DialContext: netguard.Dialer(destination.AllowExternal && parsed.Scheme == "https").DialContext}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client.headers[key] = headers
	return nil
}

func readCA(path string, signal, index int) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := boundedFile(path, maxCABytes)
	name := settingName(signal, index, "CA_FILE")
	if err != nil || len(raw) > maxCABytes {
		return nil, fmt.Errorf("%s (%s) cannot be read", name, "COLLECTOR_EXPORT_CA_FILE")
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("%s (%s) is not a certificate", name, "COLLECTOR_EXPORT_CA_FILE")
	}
	return roots, nil
}

func readClientCertificate(destination config.Destination, signal, index int) ([]tls.Certificate, error) {
	if destination.ClientCertificatePath == "" && destination.ClientKeyPath == "" {
		return nil, nil
	}
	certificateName, keyName := settingName(signal, index, "CLIENT_CERTIFICATE_FILE"), settingName(signal, index, "CLIENT_KEY_FILE")
	certificate, certificateError := boundedFile(destination.ClientCertificatePath, maxCertificateBytes)
	key, keyError := boundedFile(destination.ClientKeyPath, maxCertificateBytes)
	if certificateError != nil || len(certificate) > maxCertificateBytes {
		return nil, fmt.Errorf("%s cannot be read", certificateName)
	}
	if keyError != nil || len(key) > maxCertificateBytes {
		return nil, fmt.Errorf("%s cannot be read", keyName)
	}
	parsed, err := tls.X509KeyPair(certificate, key)
	if err != nil {
		return nil, fmt.Errorf("%s and %s are not a valid client certificate pair", certificateName, keyName)
	}
	return []tls.Certificate{parsed}, nil
}

func readHeaders(path string, signal, index int) (http.Header, error) {
	if path == "" {
		return make(http.Header), nil
	}
	raw, err := boundedFile(path, maxHeadersBytes)
	name := settingName(signal, index, "HEADERS_FILE")
	if err != nil || len(raw) > maxHeadersBytes {
		return nil, fmt.Errorf("%s is too large or cannot be read", name)
	}
	lines := strings.Split(string(raw), "\n")
	headerLines := 0
	for _, line := range lines {
		if line != "" {
			headerLines++
		}
	}
	if headerLines > maxHeaderLines {
		return nil, fmt.Errorf("%s has too many lines", name)
	}
	headers := make(http.Header)
	for _, line := range lines {
		if line == "" {
			continue
		}
		separator := strings.IndexByte(line, ':')
		if separator <= 0 {
			return nil, fmt.Errorf("%s contains an invalid header", name)
		}
		headerName, headerValue := strings.Trim(line[:separator], " \t"), strings.Trim(line[separator+1:], " \t")
		if !validHeaderName(headerName) || strings.ContainsAny(headerName+headerValue, "\r\n\x00") {
			return nil, fmt.Errorf("%s contains an invalid header", name)
		}
		switch strings.ToLower(headerName) {
		case "host", "content-type", "content-length", "content-encoding", "authorization", "x-scope-orgid", "transfer-encoding", "connection":
			return nil, fmt.Errorf("%s contains a forbidden header", name)
		}
		headers.Set(headerName, headerValue)
	}
	return headers, nil
}

func validHeaderName(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if !(character >= 'a' && character <= 'z') && !(character >= 'A' && character <= 'Z') && !(character >= '0' && character <= '9') && !strings.ContainsRune("!#$%&'*+-.^_`|~", character) {
			return false
		}
	}
	return true
}

func boundedFile(path string, limit int) ([]byte, error) {
	if path == "" {
		return nil, errors.New("missing file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return io.ReadAll(io.LimitReader(file, int64(limit)+1))
}
func endpointName(signal, index int) string {
	if index < 0 {
		return "COLLECTOR_" + strings.ToUpper(signalName(signal)) + "_EXPORT_URL"
	}
	return fmt.Sprintf("COLLECTOR_%s_EXPORT_%d_URL", strings.ToUpper(signalName(signal)), index)
}
func settingName(signal, index int, property string) string {
	if index < 0 {
		if property == "CA_FILE" {
			return "COLLECTOR_EXPORT_CA_FILE"
		}
		return "COLLECTOR_" + strings.ToUpper(signalName(signal)) + "_EXPORT_" + property
	}
	return fmt.Sprintf("COLLECTOR_%s_EXPORT_%d_%s", strings.ToUpper(signalName(signal)), index, property)
}
func destinationKey(destination config.Destination) string {
	return strings.Join([]string{destination.URL, destination.CAPath, destination.ClientCertificatePath, destination.ClientKeyPath, destination.HeadersPath, destination.Timeout.String(), destination.Compression, strconv.FormatBool(destination.AllowExternal)}, "\x00")
}
func (client *client) close() {
	for _, httpClient := range client.clients {
		httpClient.CloseIdleConnections()
	}
}

func (client *client) send(requestContext context.Context, endpoint, authorizationPath, tenant string, body []byte) (bool, string) {
	return client.sendDestination(requestContext, config.Destination{URL: endpoint, AuthorizationPath: authorizationPath, Tenant: tenant, Timeout: 30 * time.Second, RetryEnabled: true, RetryInitialInterval: 5 * time.Second, RetryMaxInterval: 30 * time.Second, RetryMaxElapsedTime: 5 * time.Minute, Compression: "gzip", QueueMaxSize: 4 << 20, Senders: 4}, body)
}
func (client *client) sendDestination(requestContext context.Context, destination config.Destination, body []byte) (bool, string) {
	httpClient := client.clients[destinationKey(destination)]
	if httpClient == nil {
		for key, candidate := range client.clients {
			if strings.HasPrefix(key, destination.URL+"\x00") {
				httpClient = candidate
				break
			}
		}
	}
	if httpClient == nil {
		return false, "address refused"
	}
	lastReason := ""
	start := time.Now()
	for attempt := 0; ; attempt++ {
		if attempt > 0 && !shouldRetry(destination, start) {
			return false, lastReason
		}
		auth := ""
		if destination.AuthorizationPath != "" {
			var err error
			auth, err = config.ReadSecret(destination.AuthorizationPath)
			if err != nil {
				return false, "credential unreadable"
			}
		}
		request, err := http.NewRequestWithContext(requestContext, http.MethodPost, destination.URL, bytes.NewReader(body))
		if err != nil {
			return false, "invalid request"
		}
		for headerName, values := range client.headers[destinationKey(destination)] {
			for _, value := range values {
				request.Header.Add(headerName, value)
			}
		}
		if auth != "" {
			request.Header.Set("Authorization", auth)
		}
		request.Header.Set("Content-Type", "application/x-protobuf")
		if destination.Compression == "gzip" {
			request.Header.Set("Content-Encoding", "gzip")
		}
		if destination.Tenant != "" {
			request.Header.Set("X-Scope-OrgID", destination.Tenant)
		}
		response, err := httpClient.Do(request)
		if err != nil {
			if requestContext.Err() != nil {
				return false, "canceled"
			}
			if errors.Is(err, netguard.ErrAddress) {
				return false, "address refused"
			}
			lastReason = "no answer"
			if shouldRetry(destination, start) && wait(requestContext, retryDelay(destination, attempt)) {
				continue
			}
			return false, lastReason
		}
		_, _ = io.CopyN(io.Discard, response.Body, 4096)
		_ = response.Body.Close()
		if response.StatusCode >= 200 && response.StatusCode < 300 {
			return true, ""
		}
		retry := response.StatusCode == 429 || (response.StatusCode >= 500 && response.StatusCode <= 599)
		lastReason = "status " + strconv.Itoa(response.StatusCode)
		if !retry {
			return false, lastReason
		}
		if !shouldRetry(destination, start) {
			return false, lastReason
		}
		delay := retryAfter(response.Header.Get("Retry-After"))
		if delay < 0 {
			delay = retryDelay(destination, attempt)
		}
		if destination.RetryMaxInterval > 0 && delay > destination.RetryMaxInterval {
			delay = destination.RetryMaxInterval
		}
		if !wait(requestContext, delay) {
			return false, "canceled"
		}
	}
}
func shouldRetry(destination config.Destination, start time.Time) bool {
	if !destination.RetryEnabled && destination.RetryInitialInterval == 0 && destination.RetryMaxInterval == 0 && destination.RetryMaxElapsedTime == 0 {
		destination.RetryEnabled = true
	}
	if !destination.RetryEnabled {
		return false
	}
	return destination.RetryMaxElapsedTime <= 0 || time.Since(start) < destination.RetryMaxElapsedTime
}
func wait(requestContext context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-requestContext.Done():
		return false
	case <-timer.C:
		return true
	}
}
func retryDelay(destination config.Destination, attempt int) time.Duration {
	initial, maximum := destination.RetryInitialInterval, destination.RetryMaxInterval
	if initial <= 0 {
		initial = 5 * time.Second
	}
	if maximum <= 0 {
		maximum = 30 * time.Second
	}
	delay := float64(initial)
	for index := 0; index < attempt && delay < float64(maximum); index++ {
		delay *= 1.5
	}
	if delay > float64(maximum) {
		delay = float64(maximum)
	}
	// Randomization factor 0.5, as Alloy's otelcol exporters: the delay is spread over ±50%.
	delay *= 0.5 + rand.Float64()
	if delay > float64(maximum) {
		delay = float64(maximum)
	}
	return time.Duration(delay)
}
func retryAfter(raw string) time.Duration {
	seconds, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err == nil && !math.IsNaN(seconds) && !math.IsInf(seconds, 0) && seconds >= 0 {
		return time.Duration(seconds * float64(time.Second))
	}
	if parsed, parseError := http.ParseTime(strings.TrimSpace(raw)); parseError == nil {
		if delay := time.Until(parsed); delay >= 0 {
			return delay
		}
	}
	return -1
}

func gzipBody(body []byte, limit int) ([]byte, error) {
	buffer := &limitedBuffer{limit: limit}
	writer := gzip.NewWriter(buffer)
	if _, err := writer.Write(body); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	if buffer.exceeded {
		return nil, errors.New("compressed body exceeds queue size")
	}
	return buffer.data, nil
}

type limitedBuffer struct {
	data     []byte
	limit    int
	exceeded bool
}

func (buffer *limitedBuffer) Write(value []byte) (int, error) {
	if len(buffer.data)+len(value) > buffer.limit {
		remaining := buffer.limit - len(buffer.data)
		if remaining > 0 {
			buffer.data = append(buffer.data, value[:remaining]...)
		}
		buffer.exceeded = true
		return len(value), nil
	}
	buffer.data = append(buffer.data, value...)
	return len(value), nil
}
