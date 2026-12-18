package miniredis

import (
	"bufio"
	"bytes"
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

func TestStoreBasicOperations(t *testing.T) {
	store := NewStore()
	defer store.Close()

	pong, err := store.Ping()
	if err != nil {
		t.Fatalf("Ping() unexpected error: %v", err)
	}
	if string(pong) != "PONG" {
		t.Fatalf("Ping() = %q, want %q", pong, "PONG")
	}

	if _, err := store.Get("missing"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(missing) err = %v, want ErrKeyNotFound", err)
	}

	if err := store.Set("k1", []byte("he\r\nll\x00o")); err != nil {
		t.Fatalf("Set(k1) unexpected error: %v", err)
	}
	got, err := store.Get("k1")
	if err != nil {
		t.Fatalf("Get(k1) unexpected error: %v", err)
	}
	if !bytes.Equal(got, []byte("he\r\nll\x00o")) {
		t.Fatalf("Get(k1) = %q, want binary value", got)
	}

	// Empty value should be distinguishable from missing key.
	if err := store.Set("empty", []byte{}); err != nil {
		t.Fatalf("Set(empty) unexpected error: %v", err)
	}
	gotEmpty, err := store.Get("empty")
	if err != nil || gotEmpty == nil || len(gotEmpty) != 0 {
		t.Fatalf("Get(empty) = (%#v, %v), want non-nil empty slice", gotEmpty, err)
	}

	// Overwrite existing key.
	if err := store.Set("k1", []byte("v2")); err != nil {
		t.Fatalf("Set(k1, v2) unexpected error: %v", err)
	}
	got, err = store.Get("k1")
	if err != nil || string(got) != "v2" {
		t.Fatalf("Get(k1) after overwrite = (%q, %v), want %q", got, err, "v2")
	}

	// Del counts only existing keys and does not fail on missing keys.
	deleted, err := store.Del("k1", "not-exist", "empty")
	if err != nil {
		t.Fatalf("Del unexpected error: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("Del deleted = %d, want 2", deleted)
	}
	if _, err := store.Get("k1"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(k1) after Del err = %v, want ErrKeyNotFound", err)
	}
	if deletedZero, err := store.Del("k1"); err != nil || deletedZero != 0 {
		t.Fatalf("Del(missing) = (%d, %v), want (0, nil)", deletedZero, err)
	}
}

func TestStoreSliceIsolation(t *testing.T) {
	store := NewStore()
	defer store.Close()

	input := []byte("abc")
	if err := store.Set("k", input); err != nil {
		t.Fatalf("Set unexpected error: %v", err)
	}
	input[0] = 'X'

	got, err := store.Get("k")
	if err != nil {
		t.Fatalf("Get unexpected error: %v", err)
	}
	if string(got) != "abc" {
		t.Fatalf("mutating Set input corrupted stored value: got %q, want %q", got, "abc")
	}

	got[0] = 'Y'
	gotAgain, err := store.Get("k")
	if err != nil {
		t.Fatalf("second Get unexpected error: %v", err)
	}
	if string(gotAgain) != "abc" {
		t.Fatalf("mutating Get output corrupted stored value: got %q, want %q", gotAgain, "abc")
	}
}

func TestStoreClosedAndConcurrency(t *testing.T) {
	store := NewStore()

	const workers = 8
	const opsPerWorker = 50
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				key := fmt.Sprintf("k-%d-%d", id, i%5)
				val := fmt.Appendf(nil, "v-%d-%d", id, i)
				_ = store.Set(key, val)
				_, _ = store.Get(key)
				if i%3 == 0 {
					_, _ = store.Del(key)
				}
			}
		}(w)
	}
	wg.Wait()

	if err := store.Close(); err != nil {
		t.Fatalf("first Close error: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close error: %v", err)
	}

	if _, err := store.Ping(); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("Ping after Close err = %v, want StoreIsClosed", err)
	}
	if _, err := store.Get("k-0-0"); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("Get after Close err = %v, want StoreIsClosed", err)
	}
	if err := store.Set("k-0-0", []byte("v")); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("Set after Close err = %v, want StoreIsClosed", err)
	}
	if _, err := store.Del("k-0-0"); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("Del after Close err = %v, want StoreIsClosed", err)
	}
}

func TestStoreCloseNoGoroutineLeak(t *testing.T) {
	base := runtime.NumGoroutine()
	for range 10 {
		s := NewStore()
		_ = s.Set("k", []byte("v"))
		_ = s.Close()
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= base+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("possible goroutine leak: got %d goroutines, baseline %d", runtime.NumGoroutine(), base)
}

func sendRESPCommand(t *testing.T, conn net.Conn, r *bufio.Reader, args ...string) *Resp {
	t.Helper()
	items := make([]*Resp, len(args))
	for i, arg := range args {
		items[i] = &Resp{Type: RespBulkString, Data: []byte(arg)}
	}
	req := &Resp{Type: RespArray, Array: items}
	if err := req.Encode(conn); err != nil {
		t.Fatalf("Encode(%v) error: %v", args, err)
	}
	reply := &Resp{}
	if err := reply.Decode(r); err != nil {
		t.Fatalf("Decode reply for %v error: %v", args, err)
	}
	return reply
}

func TestServerRESPEndToEnd(t *testing.T) {
	srv := NewServer()
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	srv.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown failed: %v", err)
		}
	}()

	t.Run("commands, errors keep conn alive, and sticky pipeline", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
		if err != nil {
			t.Fatalf("Dial failed: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		r := bufio.NewReader(conn)

		if got := sendRESPCommand(t, conn, r, "ping"); got.Type != RespSimpleString || string(got.Data) != "PONG" {
			t.Fatalf("PING = %#v, want +PONG", got)
		}
		if got := sendRESPCommand(t, conn, r, "PING", "hello"); got.Type != RespBulkString || string(got.Data) != "hello" {
			t.Fatalf("PING hello = %#v, want $5 hello", got)
		}
		if got := sendRESPCommand(t, conn, r, "GET", "missing"); got.Type != RespBulkString || got.Data != nil {
			t.Fatalf("GET missing = %#v, want null bulk string", got)
		}
		if got := sendRESPCommand(t, conn, r, "set", "foo", "bar"); got.Type != RespSimpleString || string(got.Data) != "OK" {
			t.Fatalf("SET = %#v, want +OK", got)
		}
		if got := sendRESPCommand(t, conn, r, "GET", "foo"); got.Type != RespBulkString || string(got.Data) != "bar" {
			t.Fatalf("GET foo = %#v, want bar", got)
		}
		if got := sendRESPCommand(t, conn, r, "DEL", "foo", "nope"); got.Type != RespInteger || got.Integer != 1 {
			t.Fatalf("DEL = %#v, want :1", got)
		}

		// Semantic errors return -ERR and keep connection open.
		if got := sendRESPCommand(t, conn, r, "UNKNOWN"); got.Type != RespError {
			t.Fatalf("UNKNOWN = %#v, want RespError", got)
		}
		if got := sendRESPCommand(t, conn, r, "SET", "onlykey"); got.Type != RespError {
			t.Fatalf("SET arity err = %#v, want RespError", got)
		}

		// Sticky/pipelined commands in one write still work after semantic errors.
		pipelined := "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n"
		if _, err := io.WriteString(conn, pipelined); err != nil {
			t.Fatalf("write pipelined failed: %v", err)
		}
		rep1 := &Resp{}
		if err := rep1.Decode(r); err != nil || rep1.Type != RespSimpleString || string(rep1.Data) != "OK" {
			t.Fatalf("pipelined rep1 = (%#v, %v), want +OK", rep1, err)
		}
		rep2 := &Resp{}
		if err := rep2.Decode(r); err != nil || rep2.Type != RespBulkString || string(rep2.Data) != "1" {
			t.Fatalf("pipelined rep2 = (%#v, %v), want $1 1", rep2, err)
		}
	})

	t.Run("protocol error writes ERR and closes connection", func(t *testing.T) {
		conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
		if err != nil {
			t.Fatalf("Dial failed: %v", err)
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

		if _, err := io.WriteString(conn, "*1\r\n$5\r\nhelloXX"); err != nil {
			t.Fatalf("Write invalid frame failed: %v", err)
		}
		r := bufio.NewReader(conn)
		rep := &Resp{}
		if err := rep.Decode(r); err != nil || rep.Type != RespError {
			t.Fatalf("protocol error reply = (%#v, %v), want RespError", rep, err)
		}
		if err := (&Resp{}).Decode(r); !errors.Is(err, io.EOF) {
			t.Fatalf("expected connection closed after protocol error, got err = %v", err)
		}
	})

	t.Run("concurrent clients", func(t *testing.T) {
		const clients = 10
		const iters = 10
		var wg sync.WaitGroup
		for c := range clients {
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
				r := bufio.NewReader(conn)

				for i := range iters {
					key := fmt.Sprintf("c-%d-%d", id, i)
					val := fmt.Sprintf("v-%d-%d", id, i)
					if rep := sendRESPCommand(t, conn, r, "SET", key, val); rep.Type != RespSimpleString || string(rep.Data) != "OK" {
						t.Errorf("client %d SET got %#v", id, rep)
						return
					}
					if rep := sendRESPCommand(t, conn, r, "GET", key); rep.Type != RespBulkString || string(rep.Data) != val {
						t.Errorf("client %d GET got %#v, want %q", id, rep, val)
						return
					}
				}
			}(c)
		}
		wg.Wait()
	})
}
