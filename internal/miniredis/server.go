package miniredis

import (
	"bufio"
	"context"
	"net"
	"sync"
)

type Server struct {
	listener     net.Listener
	connections  map[net.Conn]struct{}
	stopChan     chan struct{}
	registerCh   chan net.Conn
	unregisterCh chan net.Conn
	connWg       sync.WaitGroup
	closeOnce    sync.Once
}

func NewServer() *Server {
	return &Server{
		connections:  make(map[net.Conn]struct{}),
		stopChan:     make(chan struct{}),
		registerCh:   make(chan net.Conn),
		unregisterCh: make(chan net.Conn),
	}
}

func (s *Server) Listen(address string) error {
	if address == "" {
		address = "127.0.0.1:0"
	}
	var err error
	s.listener, err = net.Listen("tcp", address)

	return err
}

func (s *Server) Start() {
	go func() {
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				return
			}

			s.connWg.Go(func() {
				s.registerCh <- conn
				s.handleConn(conn)
				// 发送注销连接
				select {
				case <-s.stopChan:
					return
				case s.unregisterCh <- conn:
				}
			})
		}
	}()

	go func() {
		for {
			select {
			case conn := <-s.registerCh:
				s.connections[conn] = struct{}{}
			case conn := <-s.unregisterCh:
				delete(s.connections, conn)
			case <-s.stopChan:
				return
			}
		}
	}()
}

func (s *Server) handleConn(conn net.Conn) {
	defer func() {
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	for {
		msg, err := reader.ReadString('\n')
		if err != nil {
			return
		}

		b := []byte(msg)
		_, err = conn.Write(b)
		if err != nil {
			return
		}
	}
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.closeOnce.Do(func() {
		if s.listener != nil {
			_ = s.listener.Close()
		}
		close(s.stopChan)
	})

	done := make(chan struct{})
	go func() {
		s.connWg.Wait()
		close(done)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

func (s *Server) Addr() string {
	return s.listener.Addr().String()
}
