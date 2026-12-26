package zerv_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/keepalive"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func start(t *testing.T, server *zerv.Server, options ...zerv.GRPCOption) (*grpc.ClientConn, context.CancelFunc, <-chan error) {
	t.Helper()

	listener := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	done := make(chan error, 1)
	go func() {
		done <- server.GRPCListener(listener, options...).Run(ctx)
	}()

	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})

	return conn, cancel, done
}

func wait(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("server did not stop")
		return nil
	}
}

func TestOptionalServices(t *testing.T) {
	for _, tc := range []struct {
		name               string
		probe              *zerv.Probe
		options            []zerv.GRPCOption
		health, reflection codes.Code
	}{
		{"default", nil, nil, codes.Unimplemented, codes.Unimplemented},
		{"health", zerv.NewProbe(), nil, codes.OK, codes.Unimplemented},
		{"reflection", nil, []zerv.GRPCOption{zerv.Reflection()}, codes.Unimplemented, codes.OK},
		{"both", zerv.NewProbe(), []zerv.GRPCOption{zerv.Reflection()}, codes.OK, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := zerv.NewServer()
			if tc.probe != nil {
				server.Probe(tc.probe)
			}

			conn, cancel, done := start(t, server, tc.options...)
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()

			_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			if got := status.Code(err); got != tc.health {
				t.Fatalf("health = %v, want %v", got, tc.health)
			}

			stream, err := reflectionpb.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
			if err != nil {
				t.Fatal(err)
			}

			request := &reflectionpb.ServerReflectionRequest{
				MessageRequest: &reflectionpb.ServerReflectionRequest_ListServices{},
			}

			if err := stream.Send(request); err != nil && !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}

			if err := stream.CloseSend(); err != nil {
				t.Fatal(err)
			}

			_, err = stream.Recv()
			if got := status.Code(err); got != tc.reflection {
				t.Fatalf("reflection = %v, want %v", got, tc.reflection)
			}

			stop()
			cancel()
			if err := wait(t, done); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRegistration(t *testing.T) {
	var nilEcho *echo
	var nilRegister func(grpc.ServiceRegistrar, pb.TestServiceServer)

	for _, tc := range []struct {
		name   string
		server *zerv.Server
	}{
		{"empty server", zerv.NewServer()},
		{"empty address", zerv.NewServer().GRPC("")},
		{"nil listener", zerv.NewServer().GRPCListener(nil)},
		{"nil gRPC option", zerv.NewServer().GRPC(":0", nil)},
		{"nil HTTP option", zerv.NewServer().HTTP(":0", nil)},
		{"zero probe", zerv.NewServer().GRPC(":0").Probe(&zerv.Probe{})},
		{"gRPC port without colon", zerv.NewServer().GRPC("9090")},
		{"HTTP port without colon", zerv.NewServer().HTTP("9090")},
		{"nil probe", zerv.NewServer().GRPC(":0").Probe(nil)},
		{"duplicate probe", zerv.NewServer().GRPC(":0").Probe(zerv.NewProbe()).Probe(zerv.NewProbe())},
		{"nil registration", zerv.NewServer().GRPC(":0", zerv.Services(nil))},
		{"nil generated registration", zerv.NewServer().GRPC(":0", zerv.Service(nilRegister)(echo{}))},
		{"nil implementation", zerv.NewServer().GRPC(":0", zerv.Service(pb.RegisterTestServiceServer)(nilEcho))},
		{"duplicate", zerv.NewServer().GRPC(":0",
			zerv.Service(pb.RegisterTestServiceServer)(echo{}),
			zerv.Service(pb.RegisterTestServiceServer)(echo{}))},
		{"invalid implementation", zerv.NewServer().GRPC(":0", zerv.Services(func(r grpc.ServiceRegistrar) {
			r.RegisterService(&pb.TestService_ServiceDesc, struct{}{})
		}))},
		{"invalid descriptor", zerv.NewServer().GRPC(":0", zerv.Services(func(r grpc.ServiceRegistrar) {
			r.RegisterService(nil, echo{})
			r.RegisterService(&pb.TestService_ServiceDesc, echo{})
		}))},
		{"invalid handler type", zerv.NewServer().GRPC(":0", zerv.Services(func(r grpc.ServiceRegistrar) {
			r.RegisterService(&grpc.ServiceDesc{ServiceName: "bad", HandlerType: struct{}{}}, echo{})
		}))},
		{"invalid timeout", zerv.NewServer().GRPC(":0").ShutdownTimeout(0)},
		{"nil handler", zerv.NewServer().HTTP(":0", zerv.Handler("/", nil))},
		{"typed nil handler", zerv.NewServer().HTTP(":0", zerv.Handler("/", http.HandlerFunc(nil)))},
		{"invalid pattern", zerv.NewServer().HTTP(":0", zerv.Handler("GET /{", http.NewServeMux()))},
		{"nil middleware result", zerv.NewServer().HTTP(":0", zerv.Middleware(func(http.Handler) http.Handler {
			return nil
		}))},
		{"duplicate route", zerv.NewServer().HTTP(":0", zerv.Handler("/", http.NewServeMux()), zerv.Handler("/", http.NewServeMux()))},
		{"nil middleware", zerv.NewServer().HTTP(":0", zerv.Middleware(nil))},
		{"nil unary interceptor", zerv.NewServer().GRPC(":0", zerv.Interceptor(nil))},
		{"nil stream interceptor", zerv.NewServer().GRPC(":0", zerv.StreamInterceptor(nil))},
		{"nil native option", zerv.NewServer().GRPC(":0", zerv.GRPCOptions(nil))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			if err := tc.server.Run(ctx); err == nil {
				t.Fatal("expected configuration error")
			}
		})
	}
}

func TestInterceptorOrder(t *testing.T) {
	events := make(chan string, 12)
	unary := func(name string) grpc.UnaryServerInterceptor {
		return func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			events <- name
			defer func() { events <- "/" + name }()

			return next(ctx, request)
		}
	}
	stream := func(name string) grpc.StreamServerInterceptor {
		return func(service any, rpc grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			events <- name
			defer func() { events <- "/" + name }()

			return next(service, rpc)
		}
	}

	conn, cancel, done := start(t, zerv.NewServer(),
		zerv.Service(pb.RegisterTestServiceServer)(echo{}),
		zerv.Interceptor(unary("a"), unary("b")),
		zerv.StreamInterceptor(stream("x"), stream("y")),
		zerv.Interceptor(unary("c")),
		zerv.StreamInterceptor(stream("z")),
	)

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	client := pb.NewTestServiceClient(conn)
	if _, err := client.UnaryCall(ctx, &pb.SimpleRequest{}); err != nil {
		t.Fatal(err)
	}

	rpc, err := client.FullDuplexCall(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := rpc.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unexpected stream result: %v", err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}

	close(events)
	var got []string
	for event := range events {
		got = append(got, event)
	}

	want := []string{"a", "b", "c", "/c", "/b", "/a", "x", "y", "z", "/z", "/y", "/x"}
	if !slices.Equal(got, want) {
		t.Fatalf("interceptor order = %v, want %v", got, want)
	}
}

func TestProbeBinding(t *testing.T) {
	var config net.ListenConfig
	occupied, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := occupied.Close(); err != nil {
			t.Error(err)
		}
	}()

	probe := zerv.NewProbe()
	if err := probe.SetServiceReady("unknown", false); err != nil {
		t.Fatal(err)
	}

	err = zerv.NewServer().GRPC(occupied.Addr().String()).Probe(probe).Run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "unknown service") {
		t.Fatalf("expected unknown service error, got %v", err)
	}

	probe = zerv.NewProbe()
	server := zerv.NewServer().Probe(probe)
	conn, cancel, done := start(t, server)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}

	// A running server must keep its original probe and reject a second Run.
	server.Probe(zerv.NewProbe())
	if err := server.Run(ctx); err == nil || !strings.Contains(err.Error(), "already started") {
		t.Fatalf("expected a single-use server, got %v", err)
	}

	err = zerv.NewServer().GRPC(occupied.Addr().String()).Probe(probe).Run(ctx)
	if err == nil || !strings.Contains(err.Error(), "already attached") {
		t.Fatalf("expected probe reuse error, got %v", err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestReadiness(t *testing.T) {
	probe := zerv.NewProbe()
	first := pb.TestService_ServiceDesc.ServiceName
	second := pb.UnimplementedService_ServiceDesc.ServiceName
	if err := probe.SetServiceReady(first, false); err != nil {
		t.Fatal(err)
	}

	conn, cancel, done := start(t, zerv.NewServer().Probe(probe),
		zerv.Services(func(r grpc.ServiceRegistrar) {
			pb.RegisterTestServiceServer(r, echo{})
			pb.RegisterUnimplementedServiceServer(r, pb.UnimplementedUnimplementedServiceServer{})
		}),
	)

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	health := healthpb.NewHealthClient(conn)
	check := func(name string, ready bool) {
		t.Helper()

		response, err := health.Check(ctx, &healthpb.HealthCheckRequest{Service: name})
		if err != nil {
			t.Fatal(err)
		}

		if got := response.Status == healthpb.HealthCheckResponse_SERVING; got != ready {
			t.Fatalf("%q = %s, want ready = %v", name, response.Status, ready)
		}
	}

	check(first, false)
	check(second, true)
	check("", false)
	if err := probe.SetServiceReady(first, true); err != nil {
		t.Fatal(err)
	}

	check("", true)
	if err := probe.SetServiceReady(first, false); err != nil {
		t.Fatal(err)
	}

	check(first, false)
	check(second, true)
	check("", false)

	probe.SetReady(false)

	check(second, false)
	probe.SetReady(true)

	check(first, false)
	check(second, true)

	if err := probe.SetServiceReady("unknown", true); err == nil {
		t.Fatal("expected unknown service error")
	}

	if _, err := health.Check(ctx, &healthpb.HealthCheckRequest{Service: "unknown"}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown service = %v", err)
	}

	watch, err := health.Watch(ctx, &healthpb.HealthCheckRequest{Service: second})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := watch.Recv(); err != nil {
		t.Fatal(err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentReadiness(t *testing.T) {
	probe := zerv.NewProbe()
	name := pb.TestService_ServiceDesc.ServiceName
	conn, cancel, done := start(t, zerv.NewServer().Probe(probe),
		zerv.Service(pb.RegisterTestServiceServer)(echo{}),
	)

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	client := healthpb.NewHealthClient(conn)
	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}

	var group sync.WaitGroup
	for range 4 {
		group.Go(func() {
			for i := range 20 {
				probe.SetReady(i%2 == 0)
				if err := probe.SetServiceReady(name, i%2 == 1); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}

	group.Wait()
	probe.SetReady(true)
	response, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || response.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("aggregate health = %v, error = %v", response, err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestConnectionAge(t *testing.T) {
	conn, cancel, done := start(t, zerv.NewServer().Probe(zerv.NewProbe()),
		zerv.GRPCOptions(grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      200 * time.Millisecond,
			MaxConnectionAgeGrace: 50 * time.Millisecond,
		})),
	)

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	client := healthpb.NewHealthClient(conn)
	watch, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := watch.Recv(); err != nil {
		t.Fatal(err)
	}

	if _, err := watch.Recv(); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected the old connection to close, got %v", err)
	}

	if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestStartupRollback(t *testing.T) {
	var config net.ListenConfig

	occupied, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		if err := occupied.Close(); err != nil {
			t.Error(err)
		}
	}()

	listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	probe := zerv.NewProbe()
	server := zerv.NewServer().
		Probe(probe).
		GRPC("127.0.0.1:0", zerv.Service(pb.RegisterTestServiceServer)(echo{})).
		GRPCListener(listener).
		HTTP("127.0.0.1:0").
		HTTP(occupied.Addr().String())

	if err := server.Run(t.Context()); err == nil || !strings.Contains(err.Error(), occupied.Addr().String()) {
		t.Fatalf("expected HTTP bind error, got %v", err)
	}

	reopened, err := config.Listen(t.Context(), "tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	if err := server.Run(t.Context()); err == nil {
		t.Fatal("expected a single-use server")
	}

	conn, cancel, done := start(t, zerv.NewServer().Probe(probe))
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()

	if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}
