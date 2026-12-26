package zerv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrShutdownTimeout indicates that the server had to force a shutdown.
var ErrShutdownTimeout = errors.New("zerv: shutdown timeout")

func (s *Server) shutdown(ctx context.Context, abort context.CancelFunc) error {
	failures := make([]error, len(s.grpcEndpoints)+len(s.workers))
	var group sync.WaitGroup

	for i, endpoint := range s.grpcEndpoints {
		group.Go(func() {
			stopped := make(chan struct{})
			go func() {
				endpoint.server.GracefulStop()
				close(stopped)
			}()

			select {
			case <-stopped:
			case <-time.After(s.timeout):
				// Stop can also wait for handlers when WaitForHandlers is set.
				go endpoint.server.Stop()
				failures[i] = errors.Join(
					fmt.Errorf("gRPC %q: %w", endpoint.address, ErrShutdownTimeout),
					endpoint.connections.closeAll(),
				)
			}
		})
	}

	for i, w := range s.workers {
		group.Go(func() {
			select {
			case <-w.done:
			case <-time.After(s.timeout):
				failures[len(s.grpcEndpoints)+i] = fmt.Errorf("worker %q: %w", w.name, ErrShutdownTimeout)
				abort()
			}
		})
	}

	group.Wait()

	return errors.Join(errors.Join(failures...), s.shutdownHTTP(ctx))
}

func (s *Server) shutdownHTTP(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
	defer cancel()

	var group sync.WaitGroup

	failures := make([]error, len(s.httpEndpoints))
	for i, endpoint := range s.httpEndpoints {
		group.Go(func() {
			if err := endpoint.server.Shutdown(ctx); err != nil {
				failures[i] = errors.Join(fmt.Errorf("HTTP %q: %w", endpoint.address, ErrShutdownTimeout), err, endpoint.server.Close())
			}
		})
	}

	group.Wait()

	return errors.Join(failures...)
}
