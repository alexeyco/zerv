package zerv

import (
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc"
)

// GRPCOption configures one gRPC endpoint.
type GRPCOption func(*grpcConfig) error

type grpcConfig struct {
	services   []func(grpc.ServiceRegistrar)
	options    []grpc.ServerOption
	reflection bool
}

// Service binds a generated registration function to its service interface.
// The compiler checks the implementation passed to the returned function.
func Service[T any](register func(grpc.ServiceRegistrar, T)) func(T) GRPCOption {
	return func(implementation T) GRPCOption {
		return func(cfg *grpcConfig) error {
			// Generated functions can dereference the implementation before
			// calling the registrar to check embedded server types.
			if register == nil || isNil(implementation) {
				return errors.New("expected a registration function and a service implementation")
			}

			cfg.services = append(cfg.services, func(registrar grpc.ServiceRegistrar) {
				register(registrar, implementation)
			})

			return nil
		}
	}
}

// Services registers groups of services through callbacks in declaration order.
func Services(register ...func(grpc.ServiceRegistrar)) GRPCOption {
	return func(cfg *grpcConfig) error {
		for _, fn := range register {
			if fn == nil {
				return errors.New("nil registration function")
			}
		}

		cfg.services = append(cfg.services, register...)

		return nil
	}
}

// Interceptor appends unary interceptors. The first wraps all subsequent
// interceptors and the RPC handler.
func Interceptor(interceptors ...grpc.UnaryServerInterceptor) GRPCOption {
	return func(cfg *grpcConfig) error {
		for _, interceptor := range interceptors {
			if interceptor == nil {
				return errors.New("nil unary interceptor")
			}
		}

		cfg.options = append(cfg.options, grpc.ChainUnaryInterceptor(interceptors...))

		return nil
	}
}

// StreamInterceptor appends stream interceptors in declaration order.
func StreamInterceptor(interceptors ...grpc.StreamServerInterceptor) GRPCOption {
	return func(cfg *grpcConfig) error {
		for _, interceptor := range interceptors {
			if interceptor == nil {
				return errors.New("nil stream interceptor")
			}
		}

		cfg.options = append(cfg.options, grpc.ChainStreamInterceptor(interceptors...))

		return nil
	}
}

// GRPCOptions passes native server options such as credentials and message limits.
func GRPCOptions(options ...grpc.ServerOption) GRPCOption {
	return func(cfg *grpcConfig) error {
		for _, option := range options {
			if option == nil {
				return errors.New("nil gRPC option")
			}
		}

		cfg.options = append(cfg.options, options...)

		return nil
	}
}

// Reflection enables reflection v1 and v1alpha on this endpoint.
func Reflection() GRPCOption {
	return func(cfg *grpcConfig) error {
		cfg.reflection = true

		return nil
	}
}

// HTTPOption configures one HTTP endpoint.
type HTTPOption func(*httpConfig) error

type httpConfig struct {
	mux        *http.ServeMux
	middleware []func(http.Handler) http.Handler
}

// Handler registers a route using the standard HTTP pattern syntax.
func Handler(pattern string, handler http.Handler) HTTPOption {
	return func(cfg *httpConfig) (err error) {
		if isNil(handler) {
			return errors.New("nil HTTP handler")
		}

		// ServeMux reports invalid and conflicting patterns by panicking.
		defer func() {
			if value := recover(); value != nil {
				err = fmt.Errorf("HTTP pattern %q: %v", pattern, value)
			}
		}()

		cfg.mux.Handle(pattern, handler)

		return nil
	}
}

// Middleware wraps the entire endpoint, including routes declared before and
// after it. The first middleware is the outermost wrapper.
func Middleware(middleware ...func(http.Handler) http.Handler) HTTPOption {
	return func(cfg *httpConfig) error {
		for _, wrap := range middleware {
			if wrap == nil {
				return errors.New("nil HTTP middleware")
			}
		}

		cfg.middleware = append(cfg.middleware, middleware...)

		return nil
	}
}
