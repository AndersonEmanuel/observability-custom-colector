package export

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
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
	maxResponseHeaders  = 32 << 10
)

// newHTTPClient builds the client of one destination. It never follows redirects and never uses a
// proxy: a redirect or a proxy could carry the token to another host.
func newHTTPClient(destination config.Destination, allowExternal bool, signal, index int) (*http.Client, http.Header, error) {
	if destination.AllowExternal && !allowExternal {
		return nil, nil, fmt.Errorf("%s requires COLLECTOR_EXPORT_ALLOW_EXTERNAL=true", settingName(signal, index, "ALLOW_EXTERNAL"))
	}
	parsed, err := url.Parse(destination.URL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" || parsed.User != nil {
		return nil, nil, fmt.Errorf("%s must be an http(s) URL", endpointName(signal, index))
	}
	rootCAs, err := readCA(destination.CAPath, signal, index)
	if err != nil {
		return nil, nil, err
	}
	certificate, err := readClientCertificate(destination, signal, index)
	if err != nil {
		return nil, nil, err
	}
	headers, err := readHeaders(destination.HeadersPath, signal, index)
	if err != nil {
		return nil, nil, err
	}
	senders := max(1, destination.Senders)
	timeout := destinationTimeout(destination, signal)
	dialer := netguard.Dialer(allowExternal && destination.AllowExternal && parsed.Scheme == "https")
	dialer.Timeout = min(dialer.Timeout, timeout)
	transport := &http.Transport{
		ForceAttemptHTTP2:      destination.EnableHTTP2,
		MaxConnsPerHost:        senders,
		MaxIdleConnsPerHost:    senders,
		MaxIdleConns:           senders,
		IdleConnTimeout:        90 * time.Second,
		TLSHandshakeTimeout:    10 * time.Second,
		ResponseHeaderTimeout:  timeout,
		MaxResponseHeaderBytes: maxResponseHeaders,
		DisableCompression:     true,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: rootCAs, Certificates: certificate},
		DialContext:            dialer.DialContext,
	}
	httpClient := &http.Client{
		Timeout:       timeout,
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return httpClient, headers, nil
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
		if !validHeaderName(headerName) || strings.ContainsFunc(headerValue, func(character rune) bool { return character < 32 || character == 127 }) {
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
