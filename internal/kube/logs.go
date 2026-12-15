package kube

import (
	"context"
	"io"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// LogRequest asks for the log of one container.
type LogRequest struct {
	Namespace, Pod, Container string
	// Since has a precision of one second: lines of that same second are repeated.
	Since time.Time
	// Previous reads the run before the last restart.
	Previous bool
	MaxBytes int
}

// AllowLogs sets the namespaces Logs accepts. Without it, every log is refused.
func (client *Client) AllowLogs(namespaces []string) { client.logNamespaces = namespaces }

// Logs opens a container's log, oldest line first, each line starting with its RFC 3339 timestamp.
func (client *Client) Logs(requestContext context.Context, request LogRequest) (io.ReadCloser, error) {
	if !slices.Contains(client.logNamespaces, request.Namespace) {
		return nil, &Error{"pods/log", "namespace_not_allowed"}
	}
	query := url.Values{
		"container":  {request.Container},
		"timestamps": {"true"},
		"sinceTime":  {request.Since.UTC().Format(time.RFC3339)},
		"limitBytes": {strconv.Itoa(request.MaxBytes)},
	}
	if request.Previous {
		query.Set("previous", "true")
	}
	path := "/api/v1/namespaces/" + url.PathEscape(request.Namespace) +
		"/pods/" + url.PathEscape(request.Pod) + "/log?" + query.Encode()
	return client.get(requestContext, "pods/log", path, "*/*")
}
