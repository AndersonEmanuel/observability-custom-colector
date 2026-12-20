package kube

import (
	"context"
	"encoding/json"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

// maxVersionBytes bounds the answer of /version, a few hundred bytes in practice.
const maxVersionBytes = 4096

// LogRequest asks for the log of one container.
type LogRequest struct {
	Namespace, Pod, Container string
	// Since has a precision of one second: lines of that same second are repeated. Zero reads the
	// whole log the kubelet still has.
	Since time.Time
	// Previous reads the run before the last restart.
	Previous bool
	// MaxBytes is limitBytes; zero reads to EOF or the request deadline.
	MaxBytes int
	// Follow keeps the request open, like kubectl logs -f. Only requestContext bounds it, so the
	// caller gives it a deadline; the response headers still have to arrive within 30 seconds.
	Follow bool
}

// AllowLogs sets the namespaces Logs accepts. Without it, every log is refused.
func (client *Client) AllowLogs(namespaces []string) { client.logNamespaces = slices.Clone(namespaces) }

// Logs opens a container's log, oldest line first, each line starting with its RFC 3339 timestamp.
func (client *Client) Logs(requestContext context.Context, request LogRequest) (io.ReadCloser, error) {
	if !slices.Contains(client.logNamespaces, request.Namespace) {
		return nil, &Error{"pods/log", "namespace_not_allowed"}
	}
	if !telemetry.ValidName(request.Pod) || !telemetry.ValidName(request.Container) ||
		(request.Follow && request.Previous) || request.MaxBytes < 0 {
		return nil, &Error{"pods/log", "invalid_request"}
	}
	query := url.Values{"container": {request.Container}, "timestamps": {"true"}}
	if !request.Since.IsZero() {
		query.Set("sinceTime", request.Since.UTC().Format(time.RFC3339))
	}
	if request.MaxBytes > 0 {
		query.Set("limitBytes", strconv.Itoa(request.MaxBytes))
	}
	if request.Previous {
		query.Set("previous", "true")
	}
	path := "/api/v1/namespaces/" + url.PathEscape(request.Namespace) +
		"/pods/" + url.PathEscape(request.Pod) + "/log?"
	if request.Follow {
		query.Set("follow", "true")
		return client.getStream(requestContext, "pods/log", path+query.Encode(), "*/*")
	}
	return client.get(requestContext, "pods/log", path+query.Encode(), "*/*")
}

// ServerVersion reads the Kubernetes major and minor version. Before 1.29, a follow stream can stop
// at a log rotation without ending, which the log reader then has to detect.
func (client *Client) ServerVersion(requestContext context.Context) (major, minor int, err error) {
	body, err := client.get(requestContext, "version", "/version", "application/json")
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = body.Close() }()
	var version struct{ Major, Minor string }
	if json.NewDecoder(io.LimitReader(body, maxVersionBytes)).Decode(&version) != nil {
		return 0, 0, &Error{"version", "invalid_response"}
	}
	major, majorOK := leadingNumber(version.Major)
	minor, minorOK := leadingNumber(version.Minor)
	if !majorOK || !minorOK {
		return 0, 0, &Error{"version", "invalid_response"}
	}
	return major, minor, nil
}

// leadingNumber reads "29" from "29+", as some distributions write the minor version.
func leadingNumber(text string) (int, bool) {
	digits := text[:len(text)-len(strings.TrimLeft(text, "0123456789"))]
	if digits == "" || len(digits) > 4 {
		return 0, false
	}
	value, err := strconv.Atoi(digits)
	return value, err == nil
}
