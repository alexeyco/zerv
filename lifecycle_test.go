package zerv_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	"google.golang.org/grpc"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/test/bufconn"
)

func freeAddress(t *testing.T) string {
	t.Helper()

	var config net.ListenConfig

	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	return address
}

func TestRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	address := freeAddress(t)
	metrics := freeAddress(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	interceptor := func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		close(entered)
		select {
		case <-release:
			return next(ctx, request)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	done := make(chan error, 1)
	go func() {
		done <- zerv.NewServer().
			GRPC(address, zerv.Service(pb.RegisterTestServiceServer)(echo{}), zerv.Interceptor(interceptor)).
			HTTP(metrics, zerv.Handler("GET /metrics", handler)).
			Run(ctx)
	}()

	conn := dial(t, address)
	rpc := make(chan error, 1)
	go func() {
		_, err := pb.NewTestServiceClient(conn).UnaryCall(t.Context(), &pb.SimpleRequest{}, grpc.WaitForReady(true))
		rpc <- err
	}()

	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("server exited early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+metrics+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}

	client := &http.Client{Timeout: time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}

	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}

	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("metrics status = %d", response.StatusCode)
	}

	close(release)
	if err := wait(t, rpc); err != nil {
		t.Fatal(err)
	}

	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestForcedShutdown(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)

	interceptor := func(_ any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
		close(entered)
		<-stream.Context().Done()
		<-release
		return stream.Context().Err()
	}

	server := zerv.NewServer().ShutdownTimeout(50 * time.Millisecond)
	conn, cancel, done := start(t, server,
		zerv.Service(pb.RegisterTestServiceServer)(echo{}),
		zerv.StreamInterceptor(interceptor),
		zerv.GRPCOptions(grpc.WaitForHandlers(true)),
	)

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	_, err := pb.NewTestServiceClient(conn).FullDuplexCall(ctx)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()
	if err := wait(t, done); !errors.Is(err, zerv.ErrShutdownTimeout) {
		t.Fatalf("shutdown = %v, want timeout", err)
	}
}

func TestShutdownDuringHandshake(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- zerv.NewServer().
			GRPCListener(listener).
			ShutdownTimeout(50 * time.Millisecond).
			Run(ctx)
	}()

	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()

	// The server sends its HTTP/2 settings before reading the client preface.
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	if _, err := io.ReadFull(conn, make([]byte, 9)); err != nil {
		t.Fatal(err)
	}

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, zerv.ErrShutdownTimeout) {
			t.Fatalf("shutdown = %v, want timeout", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown blocked on the incomplete handshake")
	}

	if _, err := io.Copy(io.Discard, conn); err != nil {
		t.Fatalf("expected the server to close the connection: %v", err)
	}
}

type failingListener struct {
	net.Listener
	err error
}

func (l failingListener) Accept() (net.Conn, error) {
	return nil, l.err
}

func TestListenerFailure(t *testing.T) {
	failure := errors.New("accept failed")
	listener := failingListener{Listener: bufconn.Listen(1024), err: failure}
	other := bufconn.Listen(1024)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	err := zerv.NewServer().GRPCListener(listener).GRPCListener(other).Run(ctx)
	if !errors.Is(err, failure) {
		t.Fatalf("expected listener failure, got %v", err)
	}

	conn, err := other.DialContext(ctx)
	if err == nil {
		t.Error("second listener remained open")
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}
}

type delayedListener struct {
	net.Listener
	accepted chan struct{}
	release  chan struct{}
}

func (l delayedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		close(l.accepted)
		<-l.release
	}

	return conn, err
}

func TestLateAcceptAfterShutdown(t *testing.T) {
	listener := bufconn.Listen(1024)
	delayed := delayedListener{Listener: listener, accepted: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- zerv.NewServer().GRPCListener(delayed).ShutdownTimeout(50 * time.Millisecond).Run(ctx)
	}()

	conn, err := listener.DialContext(ctx)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()

	select {
	case <-delayed.accepted:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()
	err = wait(t, done)
	close(delayed.release)
	if !errors.Is(err, zerv.ErrShutdownTimeout) {
		t.Fatalf("shutdown = %v, want timeout", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("late connection remained open: %v", err)
	}
}

func TestForcedHTTPShutdown(t *testing.T) {
	entered := make(chan struct{})
	handler := http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	})

	address := freeAddress(t)
	server := zerv.NewServer().HTTP(address, zerv.Handler("/", handler)).ShutdownTimeout(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()

	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+address, nil)
	if err != nil {
		t.Fatal(err)
	}

	client := &http.Client{Timeout: 2 * time.Second}
	go func() {
		for ctx.Err() == nil {
			response, err := client.Do(request)
			if err == nil {
				if err := response.Body.Close(); err != nil {
					t.Error(err)
				}

				return
			}

			time.Sleep(10 * time.Millisecond)
		}
	}()

	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	cancel()
	if err := wait(t, done); !errors.Is(err, zerv.ErrShutdownTimeout) {
		t.Fatalf("shutdown = %v, want timeout", err)
	}
}
