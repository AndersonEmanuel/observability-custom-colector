// Package health serves the collector's fixed-word Kubernetes health endpoints.
package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

const (
	maxHeaderBytes    = 16 << 10
	readHeaderTimeout = 5 * time.Second
)

// State records only local collector progress.
type State struct {
	started time.Time
	first   atomic.Bool
	last    atomic.Int64
	traces  atomic.Bool
	metrics *selfmetrics.Registry
}

// NewState creates health state whose initial liveness window starts now.
func NewState() *State { return &State{started: time.Now()} }

// SetMetrics enables the fixed-word Prometheus endpoint.
func (state *State) SetMetrics(registry *selfmetrics.Registry) { state.metrics = registry }

// MarkCycle records a finished collection cycle. Every finished cycle keeps the process live, even a
// failed one: restarting does not fix an unreachable Kubernetes API. Only a successful cycle makes it
// ready.
func (state *State) MarkCycle(succeeded bool) {
	state.last.Store(time.Now().UnixNano())
	if succeeded {
		state.first.Store(true)
	}
}

// SetTraceServing records whether the trace receiver is accepting requests.
func (state *State) SetTraceServing(serving bool) { state.traces.Store(serving) }

func (state *State) live(interval time.Duration) bool {
	last := state.last.Load()
	if last == 0 {
		return time.Since(state.started) <= 3*interval
	}
	return time.Since(time.Unix(0, last)) <= 3*interval
}

func (state *State) ready(tracesEnabled bool) bool {
	return state.first.Load() && (!tracesEnabled || state.traces.Load())
}

// Server serves /livez and /readyz on a private listener.
type Server struct {
	listener      net.Listener
	state         *State
	interval      time.Duration
	tracesEnabled bool
}

// Listen opens the health port.
func Listen(port int, state *State, interval time.Duration, tracesEnabled bool) (*Server, error) {
	listener, err := net.Listen("tcp", ":"+strconv.Itoa(port)) // #nosec G102 -- configured pod port
	if err != nil {
		return nil, errors.New("COLLECTOR_HEALTH_PORT cannot be opened")
	}
	return &Server{listener: listener, state: state, interval: interval, tracesEnabled: tracesEnabled}, nil
}

// Address is the local listener address, for tests.
func (server *Server) Address() string { return server.listener.Addr().String() }

// Run serves until shutdownContext is done.
func (server *Server) Run(shutdownContext context.Context) error {
	httpServer := &http.Server{Handler: server, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: 15 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: maxHeaderBytes}
	go func() {
		<-shutdownContext.Done()
		closing, cancel := context.WithTimeout(context.WithoutCancel(shutdownContext), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(closing)
	}()
	if err := httpServer.Serve(server.listener); !errors.Is(err, http.ErrServerClosed) {
		return errors.New("health server stopped")
	}
	return nil
}

// ServeHTTP implements the fixed health responses and never reads request bodies.
func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	healthy := false
	switch request.URL.Path {
	case "/livez":
		healthy = server.state.live(server.interval)
	case "/readyz":
		healthy = server.state.ready(server.tracesEnabled)
	case "/metrics":
		if server.state.metrics == nil {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		if request.Method == http.MethodHead {
			writer.WriteHeader(http.StatusOK)
			return
		}
		writer.Header().Set("Content-Type", "text/plain; version=0.0.4")
		if err := server.state.metrics.Render(writer); err != nil {
			return
		}
		return
	default:
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	status, body := http.StatusServiceUnavailable, "not ready"
	if healthy {
		status, body = http.StatusOK, "ok"
	}
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.WriteHeader(status)
	if request.Method == http.MethodGet {
		_, _ = writer.Write([]byte(body))
	}
}
