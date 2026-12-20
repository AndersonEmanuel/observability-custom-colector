// Package health serves the collector's fixed-word Kubernetes health endpoints.
package health

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/selfmetrics"
)

const (
	maxHeaderBytes    = 16 << 10
	readHeaderTimeout = 5 * time.Second
	// maxRequests bounds the requests served at once; /metrics renders the whole registry.
	maxRequests    = 8
	maxConnections = 32
	logOutageLimit = 2 * time.Minute
)

// reasonPattern is the shape of a component reason: a fixed word written by the collector.
var reasonPattern = regexp.MustCompile(`^[a-z][a-z_]{0,31}$`)

type component struct {
	healthy bool
	reason  string
}

// State records only local collector progress.
type State struct {
	started              time.Time
	first                atomic.Bool
	last                 atomic.Int64
	traces               atomic.Bool
	logsUnavailableSince atomic.Int64
	metrics              *selfmetrics.Registry
	mutex                sync.Mutex
	components           map[string]component
	readyCheck           func() bool
	// writers add their own families to /metrics after the registry, such as the delivery metrics.
	writers []func(io.Writer) error
}

// NewState creates health state whose initial liveness window starts now.
func NewState() *State { return &State{started: time.Now(), components: map[string]component{}} }

// SetMetrics enables the fixed-word Prometheus endpoint.
func (state *State) SetMetrics(registry *selfmetrics.Registry) { state.metrics = registry }

// AddMetricsWriter appends write to the /metrics output, after the registry. Its families must not
// repeat a registry name. Call it before serving.
func (state *State) AddMetricsWriter(write func(io.Writer) error) {
	if write != nil {
		state.writers = append(state.writers, write)
	}
}

// MarkCycle records a finished collection cycle. Every finished cycle keeps the process live, even a
// failed one: restarting does not fix an unreachable Kubernetes API. Without a ready check, only a
// successful cycle makes it ready.
func (state *State) MarkCycle(succeeded bool) {
	state.last.Store(time.Now().UnixNano())
	if succeeded {
		state.first.Store(true)
	}
}

// SetReadyCheck replaces "one successful cycle" in readiness with check, such as "discovery has
// listed every namespace and its pods are fresh". Call it before serving.
func (state *State) SetReadyCheck(check func() bool) { state.readyCheck = check }

// SetComponent records the health of one component, such as discovery, with a fixed reason. A
// name or reason that is not a fixed word is refused.
func (state *State) SetComponent(name string, healthy bool, reason string) {
	if !reasonPattern.MatchString(name) || !reasonPattern.MatchString(reason) {
		return
	}
	state.mutex.Lock()
	state.components[name] = component{healthy, reason}
	state.mutex.Unlock()
	if state.metrics != nil {
		value := 0.0
		if healthy {
			value = 1
		}
		state.metrics.Set("component_healthy", value, selfmetrics.Label{Name: "component", Value: name})
	}
}

// SetLogHealth records partial failures separately from a continuous total outage.
func (state *State) SetLogHealth(reason string, unavailable bool) {
	if unavailable {
		state.logsUnavailableSince.CompareAndSwap(0, time.Now().UnixNano())
		if reason == "ok" && state.logOutage() {
			reason = "unavailable"
		}
	} else {
		state.logsUnavailableSince.Store(0)
	}
	state.SetComponent("logs", reason == "ok", reason)
}

func (state *State) logOutage() bool {
	since := state.logsUnavailableSince.Load()
	return since != 0 && time.Since(time.Unix(0, since)) >= logOutageLimit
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
	if state.logOutage() || tracesEnabled && !state.traces.Load() {
		return false
	}
	if state.readyCheck != nil {
		return state.readyCheck()
	}
	return state.first.Load()
}

// healthy is the aggregate of the components, like Alloy's /-/healthy: the unhealthy ones, by name,
// each with its reason.
func (state *State) healthy() (bool, string) {
	state.mutex.Lock()
	defer state.mutex.Unlock()
	names := make([]string, 0, len(state.components))
	for name := range state.components {
		names = append(names, name)
	}
	slices.Sort(names)
	var lines []string
	for _, name := range names {
		if current := state.components[name]; !current.healthy {
			lines = append(lines, name+": "+current.reason)
		}
	}
	if len(lines) == 0 {
		return true, "ok"
	}
	return false, strings.Join(lines, "\n")
}

// Server serves /livez, /readyz, /-/ready, /-/healthy and /metrics on a private listener.
type Server struct {
	listener      net.Listener
	state         *State
	interval      time.Duration
	tracesEnabled bool
	slots         chan struct{}
	open          atomic.Int64
}

// Listen opens the health port on every address.
func Listen(port int, state *State, interval time.Duration, tracesEnabled bool) (*Server, error) {
	return ListenOn("", port, state, interval, tracesEnabled)
}

// ListenOn opens the health port on one address, or on every address when it is empty.
func ListenOn(address string, port int, state *State, interval time.Duration, tracesEnabled bool) (*Server, error) {
	listener, err := net.Listen("tcp", net.JoinHostPort(address, strconv.Itoa(port))) // #nosec G102 -- configured pod port
	if err != nil {
		return nil, errors.New("COLLECTOR_HEALTH_PORT cannot be opened on COLLECTOR_HEALTH_BIND_ADDRESS")
	}
	return &Server{listener: listener, state: state, interval: interval, tracesEnabled: tracesEnabled,
		slots: make(chan struct{}, maxRequests)}, nil
}

// Address is the local listener address, for tests.
func (server *Server) Address() string { return server.listener.Addr().String() }

// Run serves until shutdownContext is done.
func (server *Server) Run(shutdownContext context.Context) error {
	httpServer := &http.Server{Handler: server, ReadHeaderTimeout: readHeaderTimeout, ReadTimeout: 15 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: maxHeaderBytes}
	httpServer.ConnState = server.limitConnections
	served := make(chan error, 1)
	go func() { served <- httpServer.Serve(server.listener) }()
	var err error
	select {
	case err = <-served:
	case <-shutdownContext.Done():
	}
	closing, cancel := context.WithTimeout(context.WithoutCancel(shutdownContext), 5*time.Second)
	defer cancel()
	if httpServer.Shutdown(closing) != nil {
		_ = httpServer.Close()
	}
	if err == nil {
		err = <-served
	}
	if !errors.Is(err, http.ErrServerClosed) {
		return errors.New("health server stopped")
	}
	return nil
}

// limitConnections includes slow headers and idle clients, before the request limit applies.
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

// ServeHTTP implements the fixed health responses and never reads request bodies.
func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if server.slots != nil {
		select {
		case server.slots <- struct{}{}:
			defer func() { <-server.slots }()
		default:
			writer.Header().Set("Retry-After", "1")
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
	}
	healthy, body := false, ""
	switch request.URL.Path {
	case "/livez":
		healthy = server.state.live(server.interval)
	case "/readyz", "/-/ready":
		healthy = server.state.ready(server.tracesEnabled)
		if _, detail := server.state.healthy(); detail != "ok" {
			body = "not ready\n" + detail
			if healthy {
				body = "ok\n" + detail
			}
		}
	case "/-/healthy":
		healthy, body = server.state.healthy()
	case "/metrics":
		if server.state.metrics == nil && len(server.state.writers) == 0 {
			writer.WriteHeader(http.StatusNotFound)
			return
		}
		if request.Method == http.MethodHead {
			writer.WriteHeader(http.StatusOK)
			return
		}
		writer.Header().Set("Content-Type", "text/plain; version=0.0.4")
		server.state.renderMetrics(writer)
		return
	default:
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	status := http.StatusServiceUnavailable
	if body == "" {
		body = "not ready"
		if healthy {
			body = "ok"
		}
	}
	if healthy {
		status = http.StatusOK
	}
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.WriteHeader(status)
	if request.Method == http.MethodGet {
		_, _ = writer.Write([]byte(body))
	}
}

// renderMetrics writes the registry and then every added writer. A failed write ends the response.
func (state *State) renderMetrics(writer io.Writer) {
	if state.metrics != nil {
		if err := state.metrics.Render(writer); err != nil {
			return
		}
	}
	for _, write := range state.writers {
		if err := write(writer); err != nil {
			return
		}
	}
}
