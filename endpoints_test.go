package zerv_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/alexeyco/zerv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

func dial(t *testing.T, address string) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})

	return conn
}

func TestIndependentGRPCEndpoints(t *testing.T) {
	first, second := freeAddress(t), freeAddress(t)
	probe := zerv.NewProbe()
	reject := func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		return nil, status.Error(codes.PermissionDenied, "private")
	}

	server := zerv.NewServer().
		GRPC(first, zerv.Service(pb.RegisterTestServiceServer)(echo{})).
		GRPC(second, zerv.Service(pb.RegisterUnimplementedServiceServer)(pb.UnimplementedUnimplementedServiceServer{}),
			zerv.Service(pb.RegisterTestServiceServer)(pb.UnimplementedTestServiceServer{}),
			zerv.Interceptor(reject)).
		Probe(probe)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()

	public := dial(t, first)
	private := dial(t, second)
	_, err := pb.NewTestServiceClient(public).UnaryCall(ctx, &pb.SimpleRequest{}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatal(err)
	}

	_, err = pb.NewUnimplementedServiceClient(public).UnimplementedCall(ctx, &pb.Empty{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("public endpoint exposed private service: %v", err)
	}

	_, err = pb.NewTestServiceClient(private).UnaryCall(ctx, &pb.SimpleRequest{}, grpc.WaitForReady(true))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("private interceptor: %v", err)
	}

	if err := probe.SetServiceReady(pb.UnimplementedService_ServiceDesc.ServiceName, false); err != nil {
		t.Fatal(err)
	}

	response, err := healthpb.NewHealthClient(public).Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || response.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("aggregate health = %v, error = %v", response, err)
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}

func TestIndependentHTTPEndpoints(t *testing.T) {
	first, second := freeAddress(t), freeAddress(t)
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	wrap := func(name string) func(http.Handler) http.Handler {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Add("X-Chain", name)
				next.ServeHTTP(w, r)
			})
		}
	}

	server := zerv.NewServer().
		HTTP(first, zerv.Handler("GET /one", handler), zerv.Middleware(wrap("a")),
			zerv.Handler("GET /two", handler), zerv.Middleware(wrap("b"))).
		HTTP(second, zerv.Handler("GET /one", handler))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()

	for _, tc := range []struct {
		address string
		path    string
		code    int
		chain   string
	}{
		{first, "/one", http.StatusNoContent, "a,b"},
		{first, "/two", http.StatusNoContent, "a,b"},
		{second, "/one", http.StatusNoContent, ""},
		{second, "/two", http.StatusNotFound, ""},
	} {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+tc.address+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}

		response, err := client.Do(request)
		for err != nil && ctx.Err() == nil {
			time.Sleep(10 * time.Millisecond)
			response, err = client.Do(request)
		}

		if err != nil {
			t.Fatal(err)
		}

		if err := response.Body.Close(); err != nil {
			t.Fatal(err)
		}

		chain := strings.Join(response.Header.Values("X-Chain"), ",")
		if response.StatusCode != tc.code || chain != tc.chain {
			t.Fatalf("%s%s: status = %d, chain = %s", tc.address, tc.path, response.StatusCode, chain)
		}
	}

	cancel()
	if err := wait(t, done); err != nil {
		t.Fatal(err)
	}
}
