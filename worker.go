package zerv

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrWorkerStopped indicates that a worker returned nil before shutdown.
var ErrWorkerStopped = errors.New("zerv: worker stopped unexpectedly")

// WorkerOption configures one worker's lifecycle.
type WorkerOption func(*worker) error

type worker struct {
	name  string
	run   func(context.Context, context.Context) error
	start func() error
	stop  func()
	done  chan struct{}
}

// Worker adds a named, long-running task. The run function should stop taking
// new work when its context is canceled and finish any work it already owns.
// A return before cancellation initiates shutdown of the entire server.
func (s *Server) Worker(name string, run func(context.Context) error, options ...WorkerOption) *Server {
	if run == nil {
		return s.addWorker(name, nil, options...)
	}

	return s.addWorker(name, func(ctx, _ context.Context) error {
		return run(ctx)
	}, options...)
}

func (s *Server) addWorker(name string, run func(context.Context, context.Context) error, options ...WorkerOption) *Server {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started || s.err != nil {
		return s
	}

	w := &worker{name: name, run: run, done: make(chan struct{})}
	if err := w.configure(options); err != nil {
		s.err = fmt.Errorf("zerv: worker %q: %w", name, err)
		return s
	}

	for _, existing := range s.workers {
		if existing.name == name {
			s.err = fmt.Errorf("zerv: duplicate worker %q", name)
			return s
		}
	}

	s.workers = append(s.workers, w)

	return s
}

func (w *worker) configure(options []WorkerOption) error {
	if strings.TrimSpace(w.name) == "" || w.run == nil {
		return errors.New("expected a name and a run function")
	}

	for _, option := range options {
		if option == nil {
			return errors.New("nil worker option")
		}

		if err := option(w); err != nil {
			return err
		}
	}

	return nil
}

// Start runs setup once after listeners open and before any worker runs.
func Start(start func() error) WorkerOption {
	return func(w *worker) error {
		if start == nil || w.start != nil {
			return errors.New("expected one start function")
		}

		w.start = start

		return nil
	}
}

// Stop releases resources after Run returns, or after a later worker fails
// to start. It never runs concurrently with the same worker's run function.
func Stop(stop func()) WorkerOption {
	return func(w *worker) error {
		if stop == nil || w.stop != nil {
			return errors.New("expected one stop function")
		}

		w.stop = stop

		return nil
	}
}

func (s *Server) startWorkers() error {
	for i, w := range s.workers {
		if w.start == nil {
			continue
		}

		if err := w.start(); err != nil {
			for j := i - 1; j >= 0; j-- {
				s.workers[j].cleanup()
			}

			return fmt.Errorf("zerv: start worker %q: %w", w.name, err)
		}
	}

	return nil
}

func (w *worker) cleanup() {
	if w.stop != nil {
		w.stop()
	}
}

func (w *worker) execute(ctx, delivery context.Context, results chan<- error) {
	defer close(w.done)
	defer w.cleanup()

	// Report an unexpected exit before cleanup, which can itself block.
	results <- w.result(ctx, delivery)
}

func (w *worker) result(ctx, delivery context.Context) error {
	err := w.run(ctx, delivery)
	if canceled := ctx.Err(); canceled != nil && onlyCancellation(err, canceled) {
		return nil
	}

	if err == nil {
		err = ErrWorkerStopped
	}

	return fmt.Errorf("zerv: worker %q: %w", w.name, err)
}

// A joined error can contain a cancellation and a failed cleanup. Suppress
// the result only when every cause is the worker's own cancellation.
func onlyCancellation(err, canceled error) bool {
	if err == nil {
		return true
	}

	if cause := errors.Unwrap(err); cause != nil {
		return onlyCancellation(cause, canceled)
	}

	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			if !onlyCancellation(cause, canceled) {
				return false
			}
		}

		return true
	}

	return errors.Is(err, canceled)
}
