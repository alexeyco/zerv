package zerv

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// Probe tracks readiness independently of the server. Create one per server
// with NewProbe. Its setters are safe for concurrent use before and during Run.
type Probe struct {
	mu       sync.Mutex
	health   *healthService
	services map[string]bool
	ready    bool
	names    map[string]bool
	running  bool
	serving  bool
}

type healthService struct {
	*health.Server
	draining context.Context
	cancel   context.CancelFunc
}

// NewProbe returns a ready probe. Set initial states before attaching it
// with Server.Probe.
func NewProbe() *Probe {
	ctx, cancel := context.WithCancel(context.Background())

	return &Probe{
		health:   &healthService{Server: health.NewServer(), draining: ctx, cancel: cancel},
		services: make(map[string]bool),
		ready:    true,
	}
}

func (p *Probe) bind(names map[string]bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.names != nil {
		return errors.New("zerv: probe already attached to a server")
	}

	for name := range p.services {
		if !names[name] {
			return fmt.Errorf("zerv: unknown service %q", name)
		}
	}

	p.names = names

	return nil
}

// Release a reservation after a failed listen without losing caller updates.
func (p *Probe) unbind() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.names = nil
}

// Handler reports aggregate readiness over HTTP. It returns 200 when ready
// and 503 before startup, during shutdown, or while any target is unavailable.
func (p *Probe) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		p.mu.Lock()
		ready := p.serving
		p.mu.Unlock()

		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
	})
}

// SetReady controls readiness for the entire server. A false value overrides
// individual service states. Restoring readiness preserves those states.
func (p *Probe) SetReady(ready bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.ready = ready
	p.publish()
}

// SetServiceReady updates a service by its fully qualified name. Initial
// names are validated at startup. Later updates reject unknown names immediately.
func (p *Probe) SetServiceReady(name string, ready bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if name == "" || (p.names != nil && !p.names[name]) {
		return fmt.Errorf("zerv: unknown service %q", name)
	}

	p.services[name] = ready
	p.publish()

	return nil
}

func (p *Probe) start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for name := range p.names {
		if _, ok := p.services[name]; !ok {
			p.services[name] = true
		}
	}

	p.running = true
	p.publish()
}

func (p *Probe) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.running = false
	p.serving = false
	p.health.Shutdown()
	p.health.cancel()
}

func (p *Probe) publish() {
	if !p.running {
		return
	}

	all := p.ready
	for name, ready := range p.services {
		p.health.SetServingStatus(name, serving(p.ready && ready))
		all = all && ready
	}

	p.serving = all
	p.health.SetServingStatus("", serving(all))
}

func serving(ready bool) healthpb.HealthCheckResponse_ServingStatus {
	if ready {
		return healthpb.HealthCheckResponse_SERVING
	}

	return healthpb.HealthCheckResponse_NOT_SERVING
}

type healthStream struct {
	healthpb.Health_WatchServer
	ctx context.Context
}

func (s healthStream) Context() context.Context {
	return s.ctx
}

// Watch ends health subscriptions during shutdown so an idle watcher cannot
// hold up graceful shutdown of application RPCs.
func (h *healthService) Watch(request *healthpb.HealthCheckRequest, stream healthpb.Health_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	stop := context.AfterFunc(h.draining, cancel)
	defer stop()

	return h.Server.Watch(request, healthStream{stream, ctx})
}
