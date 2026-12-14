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
	cluster    string
	namespaces []string
	pods       *inventory.Inventory
	transport  delivery.Transport
	exporter   export.Sink
	log        *slog.Logger
	listener   net.Listener
	slots      chan struct{}
	open       atomic.Int64

	forwarded, invalid, unknown, notAllowed, malformed, postponed atomic.Int64
}

// SetExporter adds the optional destination. It gets the cleaned spans whatever the central
// instance answers: an application that retries may therefore send it the same span twice.
func (s *Server) SetExporter(exporter export.Sink) {
	s.exporter = exporter
}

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
func (s *Server) Address() string { return s.listener.Addr().String() }

// Run serves until ctx is done.
func (s *Server) Run(ctx context.Context) {
	server := &http.Server{
		Handler:           s,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    16 << 10,
		ErrorLog:          slog.NewLogLogger(slog.DiscardHandler, slog.LevelError), // it prints addresses
		ConnState:         s.limitConnections,
	}
	go s.report(ctx)
	go func() {
		<-ctx.Done()
		closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(closing)
	}()
	if err := server.Serve(s.listener); !errors.Is(err, http.ErrServerClosed) {
		s.log.Error("the trace receiver stopped")
	}
}

func (s *Server) limitConnections(conn net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		if s.open.Add(1) > maxConnections {
			_ = conn.Close()
		}
	case http.StateClosed, http.StateHijacked:
		s.open.Add(-1)
	}
}

// report logs what was received every minute. Only counts: never names or addresses.
func (s *Server) report(ctx context.Context) {
	ticker := time.NewTicker(reportEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.log.Info("traces", "spans", s.forwarded.Swap(0), "invalid_spans", s.invalid.Swap(0),
				"unknown_sender", s.unknown.Swap(0), "namespace_not_allowed", s.notAllowed.Swap(0),
				"malformed", s.malformed.Swap(0), "postponed", s.postponed.Swap(0))
		}
	}
}

// ServeHTTP implements the OTLP/HTTP trace export.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.URL.Path != otlp.TracesPath {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	pod, known := s.sender(r.RemoteAddr)
	if !known { // a new pod is known after the next cycle, so the sender may try again
		s.unknown.Add(1)
		unavailable(w)
		return
	}
	if !slices.Contains(s.namespaces, pod.Namespace) {
		s.notAllowed.Add(1)
		w.WriteHeader(http.StatusForbidden)
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		s.postponed.Add(1)
		unavailable(w)
		return
	}
	media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	spans, status := decode(w, r, media)
	if status != 0 {
		s.malformed.Add(1)
		w.WriteHeader(status)
		return
	}
	s.invalid.Add(int64(spans.invalid))
	if spans.spans > 0 && !s.forward(r.Context(), w, pod, spans) {
		return
	}
	s.forwarded.Add(int64(spans.spans))
	w.Header().Set("Content-Type", media)
	if media == "application/json" {
		_, _ = w.Write([]byte("{}"))
	} // an empty body is a valid protobuf response
}

func (s *Server) sender(remote string) (inventory.Pod, bool) {
	address, err := netip.ParseAddrPort(remote)
	if err != nil {
		return inventory.Pod{}, false
	}
	return s.pods.ByAddress(address.Addr().WithZone(""))
}

func unavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", retryAfter)
	w.WriteHeader(http.StatusServiceUnavailable)
}

// decode reads the request within the limits. A status other than 0 refuses it.
func decode(w http.ResponseWriter, r *http.Request, media string) (*collected, int) {
	var read func([]byte, *collected) error
	switch media {
	case "application/x-protobuf":
		read = decodeProtobuf
	case "application/json":
		read = decodeJSON
	default:
		return nil, http.StatusUnsupportedMediaType
	}
	var body io.Reader = http.MaxBytesReader(w, r.Body, maxBody)
	switch r.Header.Get("Content-Encoding") {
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
func (s *Server) forward(ctx context.Context, w http.ResponseWriter, pod inventory.Pod, spans *collected) bool {
	request := otlp.TracesRequest{}
	for _, group := range spans.groups {
		if len(group.spans) == 0 {
			continue
		}
		serviceName := group.service
		if serviceName == "" {
			serviceName = pod.Workload
		}
		attributes := otlp.ResourceAttributes(s.cluster, pod, serviceName, "")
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
		w.WriteHeader(http.StatusInternalServerError)
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, forwardTimeout)
	defer cancel()
	if s.exporter != nil {
		s.exporter.OfferTraces(request)
	}
	result, reason := s.transport.Send(ctx, body)
	switch result {
	case delivery.Delivered:
		return true
	case delivery.Rejected:
		s.log.Warn("traces rejected by the central instance", "reason", reason)
		w.WriteHeader(http.StatusBadRequest)
	default:
		s.postponed.Add(1)
		unavailable(w)
	}
	return false
}
