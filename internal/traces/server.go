// Package traces receives OTLP/HTTP traces from the pods of the chosen namespaces and forwards them
// to Log Sentinel.
//
// The sender is identified by its address, matched with the pods of the last cycle. The namespace,
// workload and pod of a span always come from that match, never from the request.
package traces

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

const (
	maxBody        = 2 << 20
	maxConcurrent  = 3
	maxConnections = 512
	retryAfter     = "15"
	forwardTimeout = 8 * time.Second // the SDKs wait 10 seconds by default
	reportEvery    = time.Minute
)

// Server is the trace receiver. It keeps no spans: a request is answered after the central instance.
type Server struct {
	cluster     string
	namespaces  []string
	pods        *inventory.Inventory
	transport   delivery.Transport
	exporter    export.Sink
	log         *slog.Logger
	listener    net.Listener
	slots       chan struct{}
	open        atomic.Int64
	serving     atomic.Bool
	selfMetrics *selfmetrics.Registry

	forwarded, invalid, unknown, notAllowed, malformed, postponed atomic.Int64
}

// SetExporter adds the optional destination. It gets the cleaned spans whatever the central
// instance answers: an application that retries may therefore send it the same span twice.
func (server *Server) SetExporter(exporter export.Sink) {
	server.exporter = exporter
}

// SetSelfMetrics connects receiver counters to the local registry.
func (server *Server) SetSelfMetrics(registry *selfmetrics.Registry) { server.selfMetrics = registry }

// Listen opens the port. Run serves it.
func Listen(
	port int, cluster string, namespaces []string, pods *inventory.Inventory,
	transport delivery.Transport, log *slog.Logger,
) (*Server, error) {
	listener, err := net.Listen("tcp", ":"+strconv.Itoa(port)) // #nosec G102 -- a service port in a pod
	if err != nil {
		return nil, errors.New("COLLECTOR_TRACES_PORT cannot be opened")
	}
	return &Server{
		cluster: cluster, namespaces: namespaces, pods: pods, transport: transport, log: log,
		listener: listener, slots: make(chan struct{}, maxConcurrent),
	}, nil
}

// Address is where the server listens.
func (server *Server) Address() string { return server.listener.Addr().String() }

// Run serves until shutdownContext is done and returns unexpected serve errors.
func (server *Server) Run(shutdownContext context.Context) error {
	httpServer := &http.Server{
		Handler:           server,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(slog.DiscardHandler, slog.LevelError), // it prints addresses
		ConnState:         server.limitConnections,
	}
	go server.report(shutdownContext)
	go func() {
		<-shutdownContext.Done()
		closing, cancel := context.WithTimeout(context.WithoutCancel(shutdownContext), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(closing)
	}()
	server.serving.Store(true)
	err := httpServer.Serve(server.listener)
	server.serving.Store(false)
	if !errors.Is(err, http.ErrServerClosed) {
		return errors.New("trace receiver stopped")
	}
	return nil
}

// Serving reports whether the receiver's HTTP server is serving.
func (server *Server) Serving() bool { return server.serving.Load() }

func (server *Server) limitConnections(connection net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		if server.open.Add(1) > maxConnections {
			_ = connection.Close()
		}
	case http.StateClosed, http.StateHijacked:
		server.open.Add(-1)
	}
}

// report logs what was received every minute. Only counts: never names or addresses.
func (server *Server) report(shutdownContext context.Context) {
	ticker := time.NewTicker(reportEvery)
	defer ticker.Stop()
	for {
		select {
		case <-shutdownContext.Done():
			return
		case <-ticker.C:
			server.log.Info("traces", "spans", server.forwarded.Swap(0), "invalid_spans", server.invalid.Swap(0),
				"unknown_sender", server.unknown.Swap(0), "namespace_not_allowed", server.notAllowed.Swap(0),
				"malformed", server.malformed.Swap(0), "postponed", server.postponed.Swap(0))
		}
	}
}

// ServeHTTP implements the OTLP/HTTP trace export.
func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	if request.URL.Path != otlp.TracesPath {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	pod, known := server.sender(request.RemoteAddr)
	if !known { // a new pod is known after the next cycle, so the sender may try again
		server.unknown.Add(1)
		unavailable(writer)
		return
	}
	if !slices.Contains(server.namespaces, pod.Namespace) {
		server.notAllowed.Add(1)
		writer.WriteHeader(http.StatusForbidden)
		return
	}
	select {
	case server.slots <- struct{}{}:
		defer func() { <-server.slots }()
	default:
		server.postponed.Add(1)
		unavailable(writer)
		return
	}
	media, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	spans, status := decode(writer, request, media)
	if status != 0 {
		server.malformed.Add(1)
		writer.WriteHeader(status)
		return
	}
	server.invalid.Add(int64(spans.invalid))
	if server.selfMetrics != nil {
		server.selfMetrics.Add("trace_spans_received_total", uint64(spans.spans), selfmetrics.Label{Name: "result", Value: "received"})
		server.selfMetrics.Add("trace_spans_received_total", uint64(spans.invalid), selfmetrics.Label{Name: "result", Value: "invalid"})
	}
	if spans.spans > 0 && !server.forward(request.Context(), writer, pod, spans) {
		return
	}
	server.forwarded.Add(int64(spans.spans))
	writer.Header().Set("Content-Type", media)
	if media == "application/json" {
		_, _ = writer.Write([]byte("{}"))
	} // an empty body is a valid protobuf response
}

func (server *Server) sender(remote string) (inventory.Pod, bool) {
	address, err := netip.ParseAddrPort(remote)
	if err != nil {
		return inventory.Pod{}, false
	}
	return server.pods.ByAddress(address.Addr().WithZone(""))
}

func unavailable(writer http.ResponseWriter) {
	writer.Header().Set("Retry-After", retryAfter)
	writer.WriteHeader(http.StatusServiceUnavailable)
}

// decode reads the request within the limits. A status other than 0 refuses it.
func decode(writer http.ResponseWriter, request *http.Request, media string) (*collected, int) {
	var read func([]byte, *collected) error
	switch media {
	case "application/x-protobuf":
		read = decodeProtobuf
	case "application/json":
		read = decodeJSON
	default:
		return nil, http.StatusUnsupportedMediaType
	}
	var body io.Reader = http.MaxBytesReader(writer, request.Body, maxBody)
	switch request.Header.Get("Content-Encoding") {
	case "", "identity":
	case "gzip":
		reader, err := gzip.NewReader(body)
		if err != nil {
			return nil, http.StatusBadRequest
		}
		body = reader
	default:
		return nil, http.StatusUnsupportedMediaType
	}
	data, err := io.ReadAll(io.LimitReader(body, maxBody+1))
	if _, large := errors.AsType[*http.MaxBytesError](err); large || len(data) > maxBody {
		return nil, http.StatusRequestEntityTooLarge
	}
	if err != nil {
		return nil, http.StatusBadRequest
	}
	result := &collected{}
	switch err := read(data, result); {
	case errors.Is(err, errTooManySpans):
		return nil, http.StatusRequestEntityTooLarge
	case err != nil:
		return nil, http.StatusBadRequest
	}
	return result, 0
}

// forward sends the spans with the identity of the pod. When it returns false the answer is written.
func (server *Server) forward(requestContext context.Context, writer http.ResponseWriter, pod inventory.Pod, spans *collected) bool {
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
	body, err := json.Marshal(request)
	if err != nil {
		writer.WriteHeader(http.StatusInternalServerError)
		return false
	}
	requestContext, cancel := context.WithTimeout(requestContext, forwardTimeout)
	defer cancel()
	if server.exporter != nil {
		server.exporter.OfferTraces(request)
	}
	result, reason := server.transport.Send(requestContext, body)
	switch result {
	case delivery.Delivered:
		return true
	case delivery.Rejected:
		server.log.Warn("traces rejected by the central instance", "reason", reason)
		writer.WriteHeader(http.StatusBadRequest)
	default:
		server.postponed.Add(1)
		unavailable(writer)
	}
	return false
}
