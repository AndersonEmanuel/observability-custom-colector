// Package traces receives OTLP/HTTP and OTLP/gRPC traces from the pods of the chosen namespaces and
// forwards them to Log Sentinel or to the optional export destinations.
//
// The sender is identified by its address, matched with the pods of the last cycle. The namespace,
// workload and pod of a span always come from that match, never from the request.
package traces

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/delivery"
	"andersonemanuel/log-sentinel-collector/internal/export"
	"andersonemanuel/log-sentinel-collector/internal/inventory"
	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

const (
	retryAfter      = "15"
	forwardTimeout  = 8 * time.Second // the SDKs wait 10 seconds by default
	shutdownTimeout = 5 * time.Second
	reportEvery     = time.Minute
	maxHeaderBytes  = 16 << 10
	// maxConcurrentDeliveries bounds the requests sent at the same time without batching.
	maxConcurrentDeliveries = 16
)

// Server is the trace receiver. A request is answered only after its spans were admitted by the
// central instance or, without one, by every export destination.
type Server struct {
	cluster         string
	namespaces      []string
	pods            *inventory.Inventory
	transport       delivery.Transport
	exporter        export.Sink
	submitter       TraceSubmitter
	log             *slog.Logger
	listener        net.Listener
	grpcListener    net.Listener
	selfMetrics     *selfmetrics.Registry
	token           string
	samplingPercent uint16

	settings    config.TracesReceiver
	httpTLS     *tls.Config
	grpcTLS     *tls.Config
	limiter     *memoryLimiter
	slots       chan struct{}
	deliveries  chan struct{}
	pending     atomic.Int64
	open        atomic.Int64
	serving     atomic.Bool
	batch       atomic.Pointer[batcher]
	reloadError atomic.Bool

	forwarded, invalid, rejected, unknown, notAllowed, malformed, postponed, refused atomic.Int64
}

// SetExporter adds the export destinations. An exporter that confirms admission (SubmitTraces) is
// required to answer standalone requests; with a central instance it gets the spans the central
// instance accepted, at most once per accepted request.
func (server *Server) SetExporter(exporter export.Sink) {
	server.exporter = exporter
	if submitter, ok := exporter.(TraceSubmitter); ok {
		server.submitter = submitter
	}
}

// SetSubmitter sets the destination that confirms admission, when it is not the exporter.
func (server *Server) SetSubmitter(submitter TraceSubmitter) { server.submitter = submitter }

// SetSelfMetrics connects receiver counters to the local registry.
func (server *Server) SetSelfMetrics(registry *selfmetrics.Registry) { server.selfMetrics = registry }

// Listen opens the port. Run serves it.
func Listen(
	port int, cluster string, namespaces []string, pods *inventory.Inventory,
	transport delivery.Transport, log *slog.Logger,
) (*Server, error) {
	return ListenWithOptions(port, 0, "", 10000, cluster, namespaces, pods, transport, log)
}

// ListenWithOptions opens the HTTP and optional gRPC trace receivers with the default settings.
// Configure changes them before Run.
func ListenWithOptions(
	port, grpcPort int, token string, samplingPercent uint16, cluster string, namespaces []string, pods *inventory.Inventory,
	transport delivery.Transport, log *slog.Logger,
) (*Server, error) {
	listener, err := net.Listen("tcp", ":"+strconv.Itoa(port)) // #nosec G102 -- a service port in a pod
	if err != nil {
		return nil, errors.New("COLLECTOR_TRACES_PORT cannot be opened")
	}
	var grpcListener net.Listener
	if grpcPort != 0 {
		grpcListener, err = net.Listen("tcp", ":"+strconv.Itoa(grpcPort)) // #nosec G102 -- configured service port
		if err != nil {
			_ = listener.Close()
			return nil, errors.New("COLLECTOR_TRACES_GRPC_PORT cannot be opened")
		}
	}
	server := &Server{
		cluster: cluster, namespaces: namespaces, pods: pods, transport: transport, log: log,
		listener: listener, grpcListener: grpcListener, token: token, samplingPercent: samplingPercent,
		deliveries: make(chan struct{}, maxConcurrentDeliveries),
	}
	if err := server.Configure(config.DefaultTracesReceiver()); err != nil {
		_ = server.closeListeners()
		return nil, err
	}
	return server, nil
}

// Configure applies the receiver settings. It reads the TLS files and the container memory limit,
// and must be called before Run.
func (server *Server) Configure(settings config.TracesReceiver) error {
	httpTLS, err := server.listenerTLS(settings.HTTPTLS, settings, "COLLECTOR_TRACES_HTTP_TLS_", []string{"h2", "http/1.1"})
	if err != nil {
		return err
	}
	grpcTLS, err := server.listenerTLS(settings.GRPCTLS, settings, "COLLECTOR_TRACES_GRPC_TLS_", []string{"h2"})
	if err != nil {
		return err
	}
	limiter, err := newMemoryLimiter(settings.MemoryLimiter)
	if err != nil {
		return err
	}
	server.settings, server.httpTLS, server.grpcTLS, server.limiter = settings, httpTLS, grpcTLS, limiter
	server.slots = make(chan struct{}, settings.MaxConcurrentRequests)
	return nil
}

func (server *Server) closeListeners() error {
	err := server.listener.Close()
	if server.grpcListener != nil {
		err = errors.Join(err, server.grpcListener.Close())
	}
	return err
}

// Address is where the server listens.
func (server *Server) Address() string { return server.listener.Addr().String() }

// Run serves until shutdownContext is done and returns unexpected serve errors. Every goroutine it
// starts has ended when it returns: the listeners are closed, then the pending batch is flushed.
func (server *Server) Run(shutdownContext context.Context) error {
	settings := server.settings
	// Shutdown stops accepting connections. Close interrupts reads, but neither
	// waits for handlers still decoding or delivering after the grace period.
	handlers, cancelHandlers := context.WithCancel(context.WithoutCancel(shutdownContext))
	defer cancelHandlers()
	baseContext := func(net.Listener) context.Context { return handlers }
	var active sync.RWMutex
	track := func(handler http.Handler) http.Handler {
		return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			active.RLock()
			defer active.RUnlock()
			if handlers.Err() != nil {
				unavailable(writer)
				return
			}
			handler.ServeHTTP(writer, request)
		})
	}
	httpServer := &http.Server{
		Handler:           track(server),
		BaseContext:       baseContext,
		ReadHeaderTimeout: settings.HTTPReadHeaderTimeout,
		ReadTimeout:       settings.HTTPReadTimeout,
		WriteTimeout:      settings.HTTPWriteTimeout,
		IdleTimeout:       settings.HTTPIdleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(slog.DiscardHandler, slog.LevelError), // it prints addresses
		ConnState:         server.limitConnections,
		TLSConfig:         server.httpTLS,
	}
	grpcServer := &http.Server{
		Handler:           track(http.HandlerFunc(server.ServeGRPC)),
		BaseContext:       baseContext,
		ReadHeaderTimeout: settings.HTTPReadHeaderTimeout,
		ReadTimeout:       settings.HTTPReadTimeout,  // per stream over HTTP/2
		WriteTimeout:      settings.HTTPWriteTimeout, // per stream over HTTP/2
		IdleTimeout:       settings.GRPCMaxConnectionIdle,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(slog.DiscardHandler, slog.LevelError),
		ConnState:         server.limitConnections,
		TLSConfig:         server.grpcTLS,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: settings.GRPCMaxConcurrentStreams,
			SendPingTimeout:      settings.GRPCKeepaliveTime,
			PingTimeout:          settings.GRPCKeepaliveTimeout,
		},
	}
	protocols := new(http.Protocols)
	if server.grpcTLS == nil {
		protocols.SetUnencryptedHTTP2(true)
	} else {
		protocols.SetHTTP2(true)
	}
	grpcServer.Protocols = protocols

	stopping, stop := context.WithCancel(shutdownContext)
	defer stop()
	var background sync.WaitGroup
	background.Go(func() { server.report(stopping) })
	if server.limiter != nil {
		background.Go(func() { server.limiter.run(stopping) })
	}
	var pendingBatch *batcher
	if settings.Batch.Enabled {
		pendingBatch = newBatcher(settings.Batch, server.deliverBatch)
		pendingBatch.observe = server.countBatch
		server.batch.Store(pendingBatch)
		background.Go(pendingBatch.run)
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-stopping.Done()
		closing, cancel := context.WithTimeout(context.WithoutCancel(shutdownContext), shutdownTimeout)
		defer cancel()
		var listeners sync.WaitGroup
		for _, listener := range []*http.Server{httpServer, grpcServer} {
			listeners.Go(func() {
				if listener.Shutdown(closing) != nil {
					cancelHandlers()
					_ = listener.Close()
				}
			})
		}
		listeners.Wait()
		cancelHandlers()
		// Late handlers see cancellation and cannot start new work.
		active.Lock()
		active.Unlock()
	}()

	serveErrors := make(chan error, 2)
	servers := 1
	go func() { serveErrors <- serve(httpServer, server.listener, server.httpTLS != nil) }()
	if server.grpcListener != nil {
		servers++
		go func() { serveErrors <- serve(grpcServer, server.grpcListener, server.grpcTLS != nil) }()
	}
	server.serving.Store(true)
	err := <-serveErrors
	server.serving.Store(false)
	stop()
	<-shutdownDone
	for range servers - 1 {
		<-serveErrors
	}
	if pendingBatch != nil {
		pendingBatch.stop()
		server.batch.Store(nil)
	}
	background.Wait()
	if !errors.Is(err, http.ErrServerClosed) {
		return errors.New("trace receiver stopped")
	}
	return nil
}

func serve(httpServer *http.Server, listener net.Listener, secure bool) error {
	if secure {
		return httpServer.ServeTLS(listener, "", "")
	}
	return httpServer.Serve(listener)
}

// Serving reports whether the receiver's HTTP server is serving.
func (server *Server) Serving() bool { return server.serving.Load() }

func (server *Server) limitConnections(connection net.Conn, state http.ConnState) {
	switch state {
	case http.StateNew:
		if server.open.Add(1) > int64(server.settings.MaxConnections) {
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
				"rejected_spans", server.rejected.Swap(0), "unknown_sender", server.unknown.Swap(0),
				"namespace_not_allowed", server.notAllowed.Swap(0), "malformed", server.malformed.Swap(0),
				"postponed", server.postponed.Swap(0), "refused_memory", server.refused.Swap(0))
			if server.reloadError.Swap(false) {
				server.log.Warn("trace receiver certificate cannot be read again: the previous one is kept")
			}
		}
	}
}

func (server *Server) authorized(token string) bool {
	if server.token == "" {
		return true
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte("Bearer "+server.token)) == 1
}

func (server *Server) sender(remote string) (inventory.Pod, bool) {
	address, err := netip.ParseAddrPort(remote)
	if err != nil {
		return inventory.Pod{}, false
	}
	return server.pods.ByAddress(address.Addr().WithZone(""))
}

// acquireSlot takes one of the decoding slots without waiting.
func (server *Server) acquireSlot() bool {
	select {
	case server.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (server *Server) releaseSlot() { <-server.slots }

// overMemoryLimit reports whether the memory limiter refuses new requests.
func (server *Server) overMemoryLimit() bool {
	if server.limiter != nil && server.limiter.refusing.Load() {
		server.refuse(&server.refused, "memory_limit")
		return true
	}
	return false
}
