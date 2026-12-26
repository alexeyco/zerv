package zerv

import (
	"errors"
	"fmt"
	"reflect"

	"google.golang.org/grpc"
)

// Validate registrations before handing them to gRPC, which exits the
// process on duplicate service names or incompatible implementations.
type registry struct {
	*grpc.Server
	names map[string]bool
	err   error
}

func (r *registry) RegisterService(desc *grpc.ServiceDesc, implementation any) {
	if r.err != nil {
		return
	}

	if desc == nil || desc.ServiceName == "" {
		r.err = errors.New("invalid service descriptor")
		return
	}

	name := desc.ServiceName
	if r.names[name] {
		r.err = fmt.Errorf("duplicate service %q", name)
		return
	}

	handler := reflect.TypeOf(desc.HandlerType)
	if handler == nil || handler.Kind() != reflect.Pointer || handler.Elem().Kind() != reflect.Interface {
		r.err = fmt.Errorf("invalid handler type for %q", name)
		return
	}

	if isNil(implementation) || !reflect.TypeOf(implementation).Implements(handler.Elem()) {
		r.err = fmt.Errorf("invalid implementation for %q", name)
		return
	}

	r.names[name] = true
	r.Server.RegisterService(desc, implementation)
}

func isNil(value any) bool {
	v := reflect.ValueOf(value)
	return !v.IsValid() || ((v.Kind() == reflect.Pointer || v.Kind() == reflect.Func) && v.IsNil())
}
