package zerv_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/signal"
	"time"

	"github.com/alexeyco/zerv"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/test/bufconn"
)

type echo struct {
	pb.UnimplementedTestServiceServer
}

func (echo) UnaryCall(_ context.Context, request *pb.SimpleRequest) (*pb.SimpleResponse, error) {
	return &pb.SimpleResponse{Payload: request.Payload}, nil
}

func ExampleServer_Run() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	err := zerv.NewServer().
		GRPC("127.0.0.1:50051", zerv.Service(pb.RegisterTestServiceServer)(echo{})).
		Run(ctx)
	if err != nil {
		fmt.Println(err)
	}
}

func ExampleServer_Worker() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consume := func(ctx context.Context) error {
		fmt.Println("consuming")
		cancel()
		<-ctx.Done()
		fmt.Println("finished current delivery")
		return nil
	}

	err := zerv.NewServer().
		Worker("email", consume,
			zerv.Start(func() error {
				fmt.Println("subscribed")
				return nil
			}),
			zerv.Stop(func() { fmt.Println("unsubscribed") }),
		).
		Run(ctx)
	fmt.Println(err)
	// Output:
	// subscribed
	// consuming
	// finished current delivery
	// unsubscribed
	// <nil>
}

func serveExample(ctx context.Context, server *zerv.Server) (*grpc.ClientConn, func()) {
	listener := bufconn.Listen(1 << 20)
	done := make(chan error, 1)
	go func() {
		done <- server.GRPCListener(listener, zerv.Service(pb.RegisterTestServiceServer)(echo{})).Run(ctx)
	}()

	conn, err := grpc.NewClient("passthrough:///echo",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		panic(err)
	}

	return conn, func() {
		if err := conn.Close(); err != nil {
			panic(err)
		}

		fmt.Println(<-done)
	}
}

func ExampleServer_GRPCListener() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	server := zerv.NewServer()

	conn, finish := serveExample(ctx, server)
	client := pb.NewTestServiceClient(conn)
	response, err := client.UnaryCall(ctx, &pb.SimpleRequest{
		Payload: &pb.Payload{Body: []byte("hello")},
	})
	if err != nil {
		panic(err)
	}

	fmt.Println(string(response.Payload.Body))

	cancel()
	finish()
	// Output:
	// hello
	// <nil>
}

func ExampleProbe_SetReady() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	probe := zerv.NewProbe()
	probe.SetReady(false)

	server := zerv.NewServer().Probe(probe)

	conn, finish := serveExample(ctx, server)
	client := healthpb.NewHealthClient(conn)
	request := &healthpb.HealthCheckRequest{Service: pb.TestService_ServiceDesc.ServiceName}
	check := func() {
		response, err := client.Check(ctx, request)
		if err != nil {
			panic(err)
		}

		fmt.Println(response.Status)
	}

	check()
	probe.SetReady(true)

	check()
	cancel()
	finish()
	// Output:
	// NOT_SERVING
	// SERVING
	// <nil>
}
