package zerv_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/test/bufconn"
)

func TestWorkerConfiguration(t *testing.T) {
	run := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	start := zerv.Start(func() error { return nil })
	stop := zerv.Stop(func() {})

	for _, tc := range []struct {
		name   string
		server *zerv.Server
	}{
		{"empty name", zerv.NewServer().Worker(" ", run)},
		{"nil run", zerv.NewServer().Worker("tasks", nil)},
		{"duplicate name", zerv.NewServer().Worker("tasks", run).Worker("tasks", run)},
		{"nil option", zerv.NewServer().Worker("tasks", run, nil)},
		{"nil start", zerv.NewServer().Worker("tasks", run, zerv.Start(nil))},
		{"nil stop", zerv.NewServer().Worker("tasks", run, zerv.Stop(nil))},
		{"duplicate start", zerv.NewServer().Worker("tasks", run, start, start)},
		{"duplicate stop", zerv.NewServer().Worker("tasks", run, stop, stop)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			if err := tc.server.Run(ctx); err == nil {
				t.Fatal("expected a configuration error")
			}
		})
	}
}

func TestWorkerOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	started := make(chan struct{})
	events := make(chan string, 4)
	probe := zerv.NewProbe()
	server := zerv.NewServer().
		Worker("tasks", func(ctx context.Context) error {
			events <- "run"
			close(started)
			<-ctx.Done()
			events <- "finish"
			return ctx.Err()
		}, zerv.Start(func() error {
			events <- "start"
			return nil
		}), zerv.Stop(func() { events <- "stop" })).
		Probe(probe)

	check := func(want int) {
		t.Helper()

		response := httptest.NewRecorder()
		probe.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if response.Code != want {
			t.Fatalf("readiness = %d, want %d", response.Code, want)
		}
	}

	check(http.StatusServiceUnavailable)
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	check(http.StatusOK)
	probe.SetReady(false)
	check(http.StatusServiceUnavailable)
	probe.SetReady(true)
	check(http.StatusOK)

	server.Worker("late", nil)
	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}

	check(http.StatusServiceUnavailable)
	close(events)
	var got []string
	for event := range events {
		got = append(got, event)
	}

	if !slices.Equal(got, []string{"start", "run", "finish", "stop"}) {
		t.Fatalf("worker lifecycle = %v", got)
	}
}

func TestWorkerExit(t *testing.T) {
	failure := errors.New("connection lost")
	for _, tc := range []struct {
		name   string
		result error
		want   error
	}{
		{"unexpected return", nil, zerv.ErrWorkerStopped},
		{"failure", failure, failure},
		{"unexpected cancellation", context.Canceled, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			peerStarted := make(chan struct{})
			peerStopped := make(chan struct{})
			err := zerv.NewServer().
				Worker("peer", func(ctx context.Context) error {
					close(peerStarted)
					<-ctx.Done()
					close(peerStopped)
					return nil
				}).
				Worker("consumer", func(context.Context) error {
					<-peerStarted
					return tc.result
				}).
				Run(ctx)

			if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), "consumer") {
				t.Fatalf("worker result = %v, want %v", err, tc.want)
			}

			select {
			case <-peerStopped:
			default:
				t.Fatal("peer still running")
			}
		})
	}
}

func TestWorkerCancellationErrors(t *testing.T) {
	failure := errors.New("flush failed")
	for _, tc := range []struct {
		name        string
		result      func(error) error
		wantFailure bool
	}{
		{"wrapped cancellation", func(err error) error { return fmt.Errorf("receive: %w", err) }, false},
		{"joined cancellation", func(err error) error { return errors.Join(err, fmt.Errorf("receive: %w", err)) }, false},
		{"joined failure", func(err error) error { return errors.Join(err, failure) }, true},
		{"wrapped joined failure", func(err error) error {
			return fmt.Errorf("cleanup: %w", errors.Join(err, failure))
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			err := zerv.NewServer().Worker("flush", func(ctx context.Context) error {
				cancel()
				return tc.result(ctx.Err())
			}).Run(ctx)

			if !tc.wantFailure {
				if err != nil {
					t.Fatalf("expected clean cancellation, got %v", err)
				}
				return
			}

			if !errors.Is(err, failure) || !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "flush") {
				t.Fatalf("expected both causes and the worker name, got %v", err)
			}
		})
	}
}

func TestWorkerStartupRollback(t *testing.T) {
	failure := errors.New("subscription failed")
	listener := bufconn.Listen(1024)
	probe := zerv.NewProbe()
	var events []string
	run := func(context.Context) error {
		t.Error("worker ran after startup failed")
		return nil
	}
	server := zerv.NewServer().GRPCListener(listener).Probe(probe)
	for _, name := range []string{"one", "two"} {
		server.Worker(name, run, zerv.Start(func() error {
			events = append(events, "start "+name)
			return nil
		}), zerv.Stop(func() {
			events = append(events, "stop "+name)
		}))
	}

	err := server.Worker("broken", run, zerv.Start(func() error { return failure })).Run(t.Context())
	if !errors.Is(err, failure) || !strings.Contains(err.Error(), "broken") {
		t.Fatalf("startup = %v", err)
	}

	if !slices.Equal(events, []string{"start one", "start two", "stop two", "stop one"}) {
		t.Fatalf("rollback = %v", events)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	conn, err := listener.DialContext(ctx)
	if err == nil {
		t.Error("listener still open")
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}

	fresh := zerv.NewServer().Probe(probe).Worker("retry", func(context.Context) error { return failure })
	if err := fresh.Run(ctx); !errors.Is(err, failure) {
		t.Fatalf("probe reuse = %v", err)
	}
}

func TestWorkerDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	address := freeAddress(t)
	probe := zerv.NewProbe()
	started := make(chan struct{})
	draining := make(chan struct{})
	release := make(chan struct{})

	server := zerv.NewServer().
		GRPCListener(bufconn.Listen(1024), zerv.Service(pb.RegisterTestServiceServer)(echo{})).
		Worker("consumer", func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(draining)
			<-release
			return nil
		}).
		HTTP(address, zerv.Handler("GET /readyz", probe.Handler())).
		Probe(probe)

	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()

	check := func(want int) {
		t.Helper()

		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address+"/readyz", nil)
		if err != nil {
			t.Fatal(err)
		}

		deadline := time.Now().Add(time.Second)
		for {
			response, err := client.Do(request)
			if err != nil {
				t.Fatal(err)
			}

			if err := response.Body.Close(); err != nil {
				t.Fatal(err)
			}

			if response.StatusCode == want {
				return
			}

			if time.Now().After(deadline) {
				t.Fatalf("readiness = %d, want %d", response.StatusCode, want)
			}

			time.Sleep(time.Millisecond)
		}
	}

	check(http.StatusOK)
	name := pb.TestService_ServiceDesc.ServiceName
	if err := probe.SetServiceReady(name, false); err != nil {
		t.Fatal(err)
	}

	check(http.StatusServiceUnavailable)
	if err := probe.SetServiceReady(name, true); err != nil {
		t.Fatal(err)
	}

	check(http.StatusOK)
	cancel()
	select {
	case <-draining:
	case <-time.After(time.Second):
		t.Fatal("worker did not receive cancellation")
	}

	check(http.StatusServiceUnavailable)
	close(release)
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerTimeout(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	entered := make(chan struct{})
	release := make(chan struct{})
	stopped := make(chan struct{})
	server := zerv.NewServer().
		Worker("stuck", func(ctx context.Context) error {
			close(entered)
			<-ctx.Done()
			<-release
			return nil
		}, zerv.Stop(func() { close(stopped) })).
		ShutdownTimeout(50 * time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()

	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()
	err := wait(t, done)
	close(release)
	if !errors.Is(err, zerv.ErrShutdownTimeout) || !strings.Contains(err.Error(), "stuck") {
		t.Fatalf("shutdown = %v", err)
	}

	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("expected cleanup after the worker returned")
	}
}
