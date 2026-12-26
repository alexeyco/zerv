package zerv

import (
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"weak"
)

// gRPC waits for handshakes even in Stop. Track connections from Accept
// so the shutdown deadline also covers clients that never send a preface.
type connectionSet struct {
	mu     sync.Mutex
	active map[io.Closer]struct{}
	closed bool
}

type trackedListener struct {
	net.Listener
	connections *connectionSet
}

func (l *trackedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	set := l.connections
	set.mu.Lock()
	defer set.mu.Unlock()

	if set.closed {
		return nil, errors.Join(net.ErrClosed, conn.Close())
	}

	if set.active == nil {
		set.active = make(map[io.Closer]struct{})
	}

	// gRPC needs the original *net.TCPConn to apply TCP_USER_TIMEOUT.
	// A weak reference lets us interrupt a handshake without retaining
	// closed sockets after gRPC releases them.
	if tcp, ok := conn.(*net.TCPConn); ok {
		ref := tcpRef{weak.Make(tcp)}
		set.active[ref] = struct{}{}
		runtime.AddCleanup(tcp, set.forget, io.Closer(ref))

		return tcp, nil
	}

	tracked := &trackedConn{Conn: conn, set: set}
	set.active[tracked] = struct{}{}

	return tracked, nil
}

type tcpRef struct {
	weak.Pointer[net.TCPConn]
}

func (ref tcpRef) Close() error {
	if tcp := ref.Value(); tcp != nil {
		return tcp.Close()
	}

	return nil
}

func (s *connectionSet) forget(conn io.Closer) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.active, conn)
}

type trackedConn struct {
	net.Conn
	set *connectionSet
}

func (c *trackedConn) Close() error {
	c.set.forget(c)

	return c.Conn.Close()
}

func (s *connectionSet) closeAll() error {
	s.mu.Lock()
	s.closed = true
	active := s.active
	s.active = nil
	s.mu.Unlock()

	var err error
	for conn := range active {
		if closeErr := conn.Close(); !errors.Is(closeErr, net.ErrClosed) {
			err = errors.Join(err, closeErr)
		}
	}

	return err
}
