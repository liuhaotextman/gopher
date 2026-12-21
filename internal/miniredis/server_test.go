package miniredis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

func startTestServer(t *testing.T) *Server {
	t.Helper()

	srv := NewServer()
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	srv.Start()
	return srv
}

func startEchoTestServer(t *testing.T) *Server {
	t.Helper()

	srv := NewServerWithHandler(func(conn net.Conn) {
		defer func() {
			_ = conn.Close()
		}()
		_, _ = io.Copy(conn, conn)
	})
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	srv.Start()
	return srv
}

func TestServerConcurrentEcho(t *testing.T) {
	srv := startEchoTestServer(t)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown failed: %v", err)
		}
	}()

	const (
		clientCount = 10
		msgPerConn  = 5
	)

	var wg sync.WaitGroup
	for i := range clientCount {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
			if err != nil {
				t.Errorf("client %d dial failed: %v", id, err)
				return
			}
			defer conn.Close()

			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			reader := bufio.NewReader(conn)

			for j := range msgPerConn {
				want := fmt.Sprintf("client-%d-msg-%d\n", id, j)
				if _, err := conn.Write([]byte(want)); err != nil {
					t.Errorf("client %d write failed: %v", id, err)
					return
				}
				got, err := reader.ReadString('\n')
				if err != nil {
					t.Errorf("client %d read failed: %v", id, err)
					return
				}
				if got != want {
					t.Errorf("client %d got %q, want %q", id, got, want)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestServerShutdownWaitsForCleanDisconnectBeforeTimeout(t *testing.T) {
	srv := startEchoTestServer(t)

	conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	// 先完成一次正常收发，确保连接已接入处理循环。
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte("ping\n")); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	if got, err := bufio.NewReader(conn).ReadString('\n'); err != nil || got != "ping\n" {
		t.Fatalf("initial echo = (%q, %v), want (%q, nil)", got, err, "ping\n")
	}

	shutdownDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		shutdownDone <- srv.Shutdown(ctx)
	}()

	// 客户端稍后主动断开，Shutdown 应在远小于 2s 超时的时间内顺利返回 nil。
	time.Sleep(30 * time.Millisecond)
	_ = conn.Close()

	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown = %v, want nil", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Shutdown did not return promptly after client disconnected")
	}
}

func TestServerShutdownForceClosesIdleClientsAndRejectsNewDial(t *testing.T) {
	srv := startTestServer(t)
	addr := srv.Addr()

	idleConn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer idleConn.Close()

	// 给服务端一点时间完成 Accept 并登记 idleConn。
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	err = srv.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want context.DeadlineExceeded", err)
	}

	// 空闲连接应已被服务端强关，客户端 Read 应立刻返回非超时错误（如 EOF/连接关闭）。
	_ = idleConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 16)
	_, err = idleConn.Read(buf)
	if err == nil {
		t.Fatal("expected idle client read to fail after server shutdown, got nil")
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("idle client read timed out (%v); server did not close idle connection on Shutdown timeout", err)
	}

	// 服务端停止后不再接受新连接。
	if conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
		_ = conn.Close()
		t.Fatal("expected dial after Shutdown to fail, but succeeded")
	}
}

func TestServerShutdownIdempotentAndBeforeListen(t *testing.T) {
	unstarted := NewServer()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := unstarted.Shutdown(ctx); err != nil {
		t.Fatalf("unstarted Shutdown = %v, want nil", err)
	}

	srv := startTestServer(t)
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("first Shutdown = %v, want nil", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("second Shutdown = %v, want nil", err)
	}
}

func TestServerConcurrentDialAndShutdownNoLeak(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	for range 5 {
		srv := startTestServer(t)
		addr := srv.Addr()

		var clientWg sync.WaitGroup
		for range 8 {
			clientWg.Add(1)
			go func() {
				defer clientWg.Done()
				conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
				if err != nil {
					return
				}
				defer conn.Close()
				_ = conn.SetDeadline(time.Now().Add(200 * time.Millisecond))
				_, _ = conn.Write([]byte("hello\n"))
				_, _ = bufio.NewReader(conn).ReadString('\n')
			}()
		}

		time.Sleep(15 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		_ = srv.Shutdown(ctx)
		cancel()
		clientWg.Wait()
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("possible goroutine leak: got %d goroutines, baseline %d", runtime.NumGoroutine(), baseGoroutines)
}
