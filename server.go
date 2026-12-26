package zerv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
)

// Server runs independent workers and gRPC and HTTP endpoints under one context.
// Configure it before calling Run. Each server accepts one start attempt.
type Server struct {
	mu            sync.Mutex
	started       bool
	bindings      []*binding
	grpcEndpoints []*grpcEndpoint
	httpEndpoints []*httpEndpoint
	workers       []*worker
	probe         *Probe
	timeout       time.Duration
	err           error
}

type grpcEndpoint struct {
	binding
	options     []GRPCOption
	server      *grpc.Server
	connections connectionSet
}

type httpEndpoint struct {
	binding
	options []HTTPOption
	server  *http.Server
}

// NewServer creates a server with a 10-second timeout per shutdown phase.
func NewServer() *Server {
	return &Server{timeout: 10 * time.Second}
}

// GRPC adds a TCP endpoint at host:port with its own services and interceptors.
// Use :port to listen on all available interfaces.
func (s *Server) GRPC(address string, options ...GRPCOption) *Server {
	return s.addGRPC(binding{address: address}, options)
}

// GRPCListener adds a gRPC endpoint on an existing listener. Run takes
// ownership of the listener, including on startup failure.
func (s *Server) GRPCListener(listener net.Listener, options ...GRPCOption) *Server {
	target := binding{listener: listener}
	if !isNil(listener) {
		target.address = listener.Addr().String()
	} else {
		target.listener = nil
	}

	return s.addGRPC(target, options)
}

func (s *Server) addGRPC(target binding, options []GRPCOption) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		endpoint := &grpcEndpoint{binding: target, options: options}
		s.grpcEndpoints = append(s.grpcEndpoints, endpoint)
		s.bindings = append(s.bindings, &endpoint.binding)
	}

	return s
}

// HTTP adds a TCP endpoint at host:port with its own routes and middleware.
// Use :port to listen on all available interfaces.
func (s *Server) HTTP(address string, options ...HTTPOption) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started {
		endpoint := &httpEndpoint{
			binding: binding{address: address},
			options: options,
		}
		s.httpEndpoints = append(s.httpEndpoints, endpoint)
		s.bindings = append(s.bindings, &endpoint.binding)
	}

	return s
}

// Probe tracks server readiness and enables the health service on all gRPC endpoints.
func (s *Server) Probe(probe *Probe) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started || s.err != nil {
		return s
	}

	switch {
	case probe == nil || probe.health == nil:
		s.err = errors.New("zerv: expected a probe created with NewProbe")
	case s.probe != nil:
		s.err = errors.New("zerv: probe already configured")
	default:
		s.probe = probe
	}

	return s
}

// ShutdownTimeout bounds each shutdown phase independently.
func (s *Server) ShutdownTimeout(timeout time.Duration) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.started && s.err == nil {
		if timeout <= 0 {
			s.err = errors.New("zerv: shutdown timeout must be positive")
		} else {
			s.timeout = timeout
		}
	}

	return s
}

// Run validates the configuration, opens every listener and starts workers.
// It blocks until shutdown or a shutdown timeout.
// Cancellation returns nil on successful shutdown.
func (s *Server) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.started {
		s.mu.Unlock()
		return errors.New("zerv: server already started")
	}

	s.started = true
	s.mu.Unlock()

	if err := s.prepare(ctx); err != nil {
		return errors.Join(err, s.rollback())
	}

	if s.probe != nil {
		s.probe.start()
	}

	return s.serve(ctx)
}

func (s *Server) prepare(ctx context.Context) error {
	if s.err != nil {
		return s.err
	}

	if len(s.bindings) == 0 && len(s.workers) == 0 {
		return errors.New("zerv: no endpoints or workers configured")
	}

	names := make(map[string]bool)
	for _, endpoint := range s.grpcEndpoints {
		if err := endpoint.prepare(s.probe, names); err != nil {
			return fmt.Errorf("zerv: gRPC %q: %w", endpoint.address, err)
		}
	}

	for _, endpoint := range s.httpEndpoints {
		if err := endpoint.prepare(); err != nil {
			return fmt.Errorf("zerv: HTTP %q: %w", endpoint.address, err)
		}
	}

	if s.probe != nil {
		if err := s.probe.bind(names); err != nil {
			return err
		}
	}

	if err := s.open(ctx); err != nil {
		if s.probe != nil {
			s.probe.unbind()
		}

		return err
	}

	return nil
}

func (s *Server) open(ctx context.Context) error {
	for _, target := range s.bindings {
		if err := target.open(ctx); err != nil {
			return fmt.Errorf("zerv: listen for %s on %q: %w", target.kind, target.address, err)
		}
	}

	return s.startWorkers()
}

func (e *grpcEndpoint) prepare(probe *Probe, names map[string]bool) error {
	var cfg grpcConfig
	for i, option := range e.options {
		if option == nil {
			return fmt.Errorf("nil option %d", i+1)
		}

		if err := option(&cfg); err != nil {
			return fmt.Errorf("option %d: %w", i+1, err)
		}
	}

	e.server = grpc.NewServer(cfg.options...)
	e.kind = "gRPC"
	e.serve = func(listener net.Listener) error {
		return e.server.Serve(&trackedListener{Listener: listener, connections: &e.connections})
	}
	e.stopped = grpc.ErrServerStopped
	r := &registry{Server: e.server, names: make(map[string]bool)}
	for _, register := range cfg.services {
		register(r)
	}

	for name := range r.names {
		names[name] = true
	}

	if probe != nil {
		healthpb.RegisterHealthServer(r, probe.health)
	}

	if cfg.reflection {
		reflection.Register(r)
	}

	return r.err
}

func (e *httpEndpoint) prepare() error {
	cfg := httpConfig{mux: http.NewServeMux()}
	for i, option := range e.options {
		if option == nil {
			return fmt.Errorf("nil option %d", i+1)
		}

		if err := option(&cfg); err != nil {
			return fmt.Errorf("option %d: %w", i+1, err)
		}
	}

	var handler http.Handler = cfg.mux
	for i := len(cfg.middleware) - 1; i >= 0; i-- {
		handler = cfg.middleware[i](handler)
		if isNil(handler) {
			return errors.New("middleware returned a nil handler")
		}
	}

	e.server = &http.Server{Addr: e.address, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	e.kind = "HTTP"
	e.serve = e.server.Serve
	e.stopped = http.ErrServerClosed

	return nil
}
