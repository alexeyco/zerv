package zerv_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
)

type recordingListener struct {
	net.Listener
	accepted chan net.Conn
}

func (l recordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err == nil {
		l.accepted <- conn
	}

	return conn, err
}

func TestTCPUserTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options []zerv.GRPCOption
		want    time.Duration
	}{
		{"default", nil, 20 * time.Second},
		{"custom", []zerv.GRPCOption{zerv.GRPCOptions(grpc.KeepaliveParams(
			keepalive.ServerParameters{Timeout: 7 * time.Second},
		))}, 7 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			var config net.ListenConfig

			listener, err := config.Listen(ctx, "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}

			recording := recordingListener{Listener: listener, accepted: make(chan net.Conn, 1)}
			done := make(chan error, 1)
			go func() {
				done <- zerv.NewServer().GRPCListener(recording, tc.options...).Probe(zerv.NewProbe()).Run(ctx)
			}()

			client := healthpb.NewHealthClient(dial(t, listener.Addr().String()))
			if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
				t.Fatal(err)
			}

			conn, ok := (<-recording.accepted).(*net.TCPConn)
			if !ok {
				t.Fatal("expected a TCP connection")
			}

			raw, err := conn.SyscallConn()
			if err != nil {
				t.Fatal(err)
			}

			var timeout int
			var socketErr error
			if err := raw.Control(func(fd uintptr) {
				timeout, socketErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
			}); err != nil {
				t.Fatal(err)
			}

			if socketErr != nil {
				t.Fatal(socketErr)
			}

			if int64(timeout) != tc.want.Milliseconds() {
				t.Fatalf("TCP_USER_TIMEOUT = %d ms, want %d ms", timeout, tc.want.Milliseconds())
			}

			cancel()
			if err := wait(t, done); err != nil {
				t.Fatal(err)
			}
		})
	}
}
