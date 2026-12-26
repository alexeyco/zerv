package zerv

import (
	"context"
	"errors"
	"fmt"
	"net"
)

type binding struct {
	kind     string
	serve    func(net.Listener) error
	stopped  error
	address  string
	listener net.Listener
}

func (b *binding) open(ctx context.Context) error {
	if b.listener != nil {
		return nil
	}

	if b.address == "" {
		return errors.New("expected an address or listener")
	}

	var config net.ListenConfig

	listener, err := config.Listen(ctx, "tcp", b.address)
	if err != nil {
		return err
	}

	b.listener = listener

	return nil
}

func (b *binding) close() error {
	if b.listener == nil {
		return nil
	}

	return b.listener.Close()
}

func (s *Server) rollback() error {
	var err error
	for _, endpoint := range s.grpcEndpoints {
		if endpoint.server != nil {
			endpoint.server.Stop()
		}
	}

	for _, target := range s.bindings {
		err = errors.Join(err, target.close())
	}

	return err
}

func (s *Server) serve(ctx context.Context) error {
	pending := len(s.bindings) + len(s.workers)
	results := make(chan error, pending)

	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Stop receiving immediately, but let in-flight deliveries use the
	// remaining shutdown budget to settle their messages.
	delivery, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()

	for _, w := range s.workers {
		go w.execute(workerCtx, delivery, results)
	}

	for _, target := range s.bindings {
		go func() {
			err := target.serve(target.listener)
			if err != nil && !errors.Is(err, target.stopped) {
				results <- fmt.Errorf("%s %q: %w", target.kind, target.address, err)
				return
			}

			results <- nil
		}()
	}

	var err error
	select {
	case <-ctx.Done():
	case err = <-results:
		pending--
	}

	if s.probe != nil {
		s.probe.stop()
	}

	cancel()
	shutdownErr := s.shutdown(ctx, abort)
	err = errors.Join(err, shutdownErr)
	if errors.Is(shutdownErr, ErrShutdownTimeout) {
		// A worker or gRPC handler can outlive the shutdown deadline.
		// Collect completed results without extending the expired budget.
		pending = len(results)
	}

	for range pending {
		err = errors.Join(err, <-results)
	}

	return err
}
