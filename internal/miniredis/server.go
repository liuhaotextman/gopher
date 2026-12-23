package miniredis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
)

type Server struct {
	listener     net.Listener
	connections  map[net.Conn]struct{}
	stopChan     chan struct{}
	registerCh   chan net.Conn
	unregisterCh chan net.Conn
	connWg       sync.WaitGroup
	acceptWg     sync.WaitGroup
	closeOnce    sync.Once
	doneChan     chan struct{}
	doneOnce     sync.Once
	store        *Store
	connHandler  func(net.Conn)
}

func NewServer() *Server {
	return &Server{
		connections:  make(map[net.Conn]struct{}),
		stopChan:     make(chan struct{}),
		registerCh:   make(chan net.Conn),
		unregisterCh: make(chan net.Conn),
		doneChan:     make(chan struct{}),
		store:        NewStore(),
	}
}

func NewServerWithHandler(connHandler func(conn net.Conn)) *Server {
	server := NewServer()
	if connHandler != nil {
		server.connHandler = connHandler
	}

	return server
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
	s.acceptWg.Go(func() {
		for {
			conn, err := s.listener.Accept()
			if err != nil {
				return
			}

			s.connWg.Go(func() {
				select {
				case s.registerCh <- conn:
					if s.connHandler != nil {
						s.connHandler(conn)
					} else {
						s.handleConn(conn)
					}
				case <-s.stopChan:
					_ = conn.Close()
					return
				}
				//// 发送注销连接
				select {
				case <-s.doneChan:
					return
				case s.unregisterCh <- conn:
				}
			})
		}
	})

	go func() {
		for {
			select {
			case conn := <-s.registerCh:
				s.connections[conn] = struct{}{}
			case conn := <-s.unregisterCh:
				delete(s.connections, conn)
			case <-s.doneChan:
				for connection := range s.connections {
					_ = connection.Close()
				}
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
		args, err := Parse(reader)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return
			}
			_ = respErr("ERR " + err.Error()).Encode(conn)
			return
		}

		if len(args) == 0 {
			continue
		}

		resp := s.handleCommand(args)
		err = resp.Encode(conn)
		if err != nil {
			return
		}
	}
}

func (s *Server) handleCommand(args [][]byte) *Resp {
	if len(args) == 0 {
		return respErr("ERR empty command")
	}

	cmd := strings.ToUpper(string(args[0]))
	switch cmd {
	case "PING":
		if len(args) > 2 {
			return respErr("ERR wrong number of arguments for 'ping' command")
		}
		pong, err := s.store.Ping()
		if err != nil {
			return respErr("ERR " + err.Error())
		}
		if len(args) == 2 {
			return &Resp{Type: RespBulkString, Data: args[1]}
		}
		return &Resp{Type: RespSimpleString, Data: pong}

	case "GET":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'get' command")
		}
		val, err := s.store.Get(string(args[1]))
		if errors.Is(err, ErrKeyNotFound) {
			return &Resp{Type: RespBulkString, Data: nil}
		}
		if err != nil {
			return respErr("ERR " + err.Error())
		}
		return &Resp{Type: RespBulkString, Data: val}

	case "SET":
		argsLen := len(args)
		if argsLen != 3 && argsLen != 5 {
			return respErr("ERR wrong number of arguments for 'set' command")
		}
		if argsLen == 3 {
			if err := s.store.Set(string(args[1]), args[2]); err != nil {
				return respErr("ERR " + err.Error())
			}
		}
		if argsLen == 5 {
			if !strings.EqualFold(string(args[3]), "EX") {
				return respErr("ERR wrong command")
			}
			expire, err := strconv.Atoi(string(args[4]))
			if err != nil {
				return respErr("ERR " + err.Error())
			}
			if expire <= 0 {
				return respErr("ERR wrong expire")
			}
			if err := s.store.SetEx(string(args[1]), args[2], uint64(expire)); err != nil {
				return respErr("ERR " + err.Error())
			}
		}

		return &Resp{Type: RespSimpleString, Data: []byte("OK")}

	case "DEL":
		if len(args) < 2 {
			return respErr("ERR wrong number of arguments for 'del' command")
		}
		keys := make([]string, len(args)-1)
		for i, k := range args[1:] {
			keys[i] = string(k)
		}
		deleted, err := s.store.Del(keys...)
		if err != nil {
			return respErr("ERR " + err.Error())
		}
		return &Resp{Type: RespInteger, Integer: int64(deleted)}

	case "EXPIRE":
		if len(args) != 3 {
			return respErr("ERR wrong number of arguments for 'expire' command")
		}
		expire, err := strconv.Atoi(string(args[2]))
		if err != nil {
			return respErr("ERR " + err.Error())
		}
		if expire <= 0 {
			return respErr("ERR wrong expire")
		}
		result, err := s.store.Expire(string(args[1]), uint64(expire))
		if err != nil {
			return respErr("ERR " + err.Error())
		}
		return &Resp{Type: RespInteger, Integer: result}

	case "TTL":
		if len(args) != 2 {
			return respErr("ERR wrong number of arguments for 'ttl' command")
		}
		ttl, err := s.store.GetTTL(string(args[1]))
		if err != nil {
			return respErr("ERR " + err.Error())
		}
		return &Resp{Type: RespInteger, Integer: ttl}

	default:
		return respErr(fmt.Sprintf("ERR unknown command %q", string(args[0])))
	}
}

func respErr(msg string) *Resp {
	return &Resp{Type: RespError, Err: errors.New(msg)}
}

func (s *Server) Shutdown(ctx context.Context) error {
	s.closeOnce.Do(func() {
		if s.listener != nil {
			_ = s.listener.Close()
		}
		close(s.stopChan)
	})

	// 确保 Accept 协程已完全退出，不再有新的 connWg.Go 调用后再等待活跃连接收尾。
	s.acceptWg.Wait()

	done := make(chan struct{})
	go func() {
		s.connWg.Wait()
		close(done)
	}()
	select {
	case <-ctx.Done():
		s.done()
		return ctx.Err()
	case <-done:
		s.done()
		return nil
	}
}

func (s *Server) done() {
	s.doneOnce.Do(func() {
		close(s.doneChan)
		_ = s.store.Close()
	})
}

func (s *Server) Addr() string {
	return s.listener.Addr().String()
}
