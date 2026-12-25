package miniredis

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(now time.Time) *fakeClock {
	return &fakeClock{now: now}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func assertTTL(t *testing.T, store *Store, key string, want int64) {
	t.Helper()
	got, err := store.GetTTL(key)
	if err != nil {
		t.Fatalf("GetTTL(%q) error: %v", key, err)
	}
	if got != want {
		t.Fatalf("GetTTL(%q) = %d, want %d", key, got, want)
	}
}

func assertStoreValue(t *testing.T, store *Store, key, want string) {
	t.Helper()
	got, err := store.Get(key)
	if err != nil {
		t.Fatalf("Get(%q) error: %v", key, err)
	}
	if !bytes.Equal(got, []byte(want)) {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

func TestStoreTTLBoundaries(t *testing.T) {
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	store := newStoreWithTicks(clock.Now, nil, nil)
	defer store.Close()

	if err := store.SetEx("k", []byte("v"), 10); err != nil {
		t.Fatalf("SetEx error: %v", err)
	}
	assertTTL(t, store, "k", 10)
	assertStoreValue(t, store, "k", "v")

	clock.Advance(3 * time.Second)
	assertTTL(t, store, "k", 7)

	clock.Advance(6 * time.Second)
	assertTTL(t, store, "k", 1)

	// 不足 1 秒时仍有效，且 TTL 按向下取整返回 0。
	clock.Advance(500 * time.Millisecond)
	assertStoreValue(t, store, "k", "v")
	assertTTL(t, store, "k", 0)

	// 恰好到期时仍按未过期处理（now.After 严格大于）。
	clock.Advance(500 * time.Millisecond)
	assertStoreValue(t, store, "k", "v")
	assertTTL(t, store, "k", 0)

	clock.Advance(time.Nanosecond)
	if _, err := store.Get("k"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get after expiry err = %v, want ErrKeyNotFound", err)
	}
	assertTTL(t, store, "k", -2)

	// 永久键、缺失键的 TTL 语义。
	if err := store.Set("p", []byte("v")); err != nil {
		t.Fatalf("Set(p) error: %v", err)
	}
	assertTTL(t, store, "p", -1)
	assertTTL(t, store, "missing", -2)

	// Expire 不存在返回 0；存在返回 1，且可续期。
	if n, err := store.Expire("missing", 5); err != nil || n != 0 {
		t.Fatalf("Expire(missing) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := store.Expire("p", 5); err != nil || n != 1 {
		t.Fatalf("Expire(p) = (%d, %v), want (1, nil)", n, err)
	}
	assertTTL(t, store, "p", 5)
	if n, err := store.Expire("p", 20); err != nil || n != 1 {
		t.Fatalf("Expire(p) re-renew = (%d, %v), want (1, nil)", n, err)
	}
	assertTTL(t, store, "p", 20)

	// SET 覆盖清除旧 TTL；SET EX 覆盖替换 TTL。
	if err := store.Set("p", []byte("v2")); err != nil {
		t.Fatalf("Set(p, v2) error: %v", err)
	}
	assertTTL(t, store, "p", -1)
	if err := store.SetEx("p", []byte("v3"), 100); err != nil {
		t.Fatalf("SetEx(p, v3) error: %v", err)
	}
	assertTTL(t, store, "p", 100)
	if err := store.Set("p", []byte("v4")); err != nil {
		t.Fatalf("Set(p, v4) error: %v", err)
	}
	assertTTL(t, store, "p", -1)

	// 过期键上的 SET EX 会重新建立键与 TTL。
	if err := store.SetEx("x", []byte("old"), 5); err != nil {
		t.Fatalf("SetEx(x) error: %v", err)
	}
	clock.Advance(6 * time.Second)
	if _, err := store.Get("x"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get expired x err = %v, want ErrKeyNotFound", err)
	}
	if err := store.SetEx("x", []byte("new"), 7); err != nil {
		t.Fatalf("SetEx(x) after expiry error: %v", err)
	}
	assertStoreValue(t, store, "x", "new")
	assertTTL(t, store, "x", 7)

	// DEL 不统计已过期键，并清理其 TTL。
	if err := store.SetEx("d", []byte("v"), 5); err != nil {
		t.Fatalf("SetEx(d) error: %v", err)
	}
	clock.Advance(6 * time.Second)
	if n, err := store.Del("d"); err != nil || n != 0 {
		t.Fatalf("Del(expired) = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := store.Get("d"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(d) after Del err = %v, want ErrKeyNotFound", err)
	}
	if err := store.SetEx("d", []byte("v"), 5); err != nil {
		t.Fatalf("SetEx(d) again error: %v", err)
	}
	if n, err := store.Del("d"); err != nil || n != 1 {
		t.Fatalf("Del(live) = (%d, %v), want (1, nil)", n, err)
	}
	assertTTL(t, store, "d", -2)

	// 过期键上的 EXPIRE 应返回 0，不能续活该键。
	if err := store.SetEx("exp-renew", []byte("old"), 5); err != nil {
		t.Fatalf("SetEx(exp-renew) error: %v", err)
	}
	clock.Advance(6 * time.Second)
	if n, err := store.Expire("exp-renew", 20); err != nil || n != 0 {
		t.Fatalf("Expire(expired) = (%d, %v), want (0, nil)", n, err)
	}
	assertTTL(t, store, "exp-renew", -2)

	// DEL 混合存活/已过期/缺失键时，只统计存活键。
	if err := store.Set("mix-live", []byte("v")); err != nil {
		t.Fatalf("Set(mix-live) error: %v", err)
	}
	if err := store.SetEx("mix-exp", []byte("v"), 5); err != nil {
		t.Fatalf("SetEx(mix-exp) error: %v", err)
	}
	clock.Advance(6 * time.Second)
	if n, err := store.Del("mix-live", "mix-exp", "mix-missing"); err != nil || n != 1 {
		t.Fatalf("Del(mixed) = (%d, %v), want (1, nil)", n, err)
	}

	// 非法的秒数参数。
	if err := store.SetEx("bad", []byte("v"), 0); err == nil {
		t.Fatal("SetEx with 0 seconds should fail")
	}
	if err := store.SetEx("bad", []byte("v"), MaxKeyTTL+1); err == nil {
		t.Fatal("SetEx beyond MaxKeyTTL should fail")
	}
	if _, err := store.Expire("p", 0); err == nil {
		t.Fatal("Expire with 0 seconds should fail")
	}
	if _, err := store.Expire("p", MaxKeyTTL+1); err == nil {
		t.Fatal("Expire beyond MaxKeyTTL should fail")
	}
}

func sendSweepTick(t *testing.T, ticks chan<- time.Time) {
	t.Helper()
	select {
	case ticks <- time.Now():
	case <-time.After(time.Second):
		t.Fatal("store did not consume sweep tick")
	}
}

func TestStorePeriodicSweep(t *testing.T) {
	t.Run("removes only expired keys", func(t *testing.T) {
		clock := newFakeClock(time.Unix(1_700_000_000, 0))
		ticks := make(chan time.Time)
		stopped := make(chan struct{})
		store := newStoreWithTicks(clock.Now, ticks, func() { close(stopped) })
		defer store.Close()

		if err := store.Set("permanent", []byte("v")); err != nil {
			t.Fatalf("Set(permanent) error: %v", err)
		}
		if err := store.SetEx("expired", []byte("v"), 10); err != nil {
			t.Fatalf("SetEx(expired) error: %v", err)
		}
		if err := store.SetEx("alive", []byte("v"), 100); err != nil {
			t.Fatalf("SetEx(alive) error: %v", err)
		}

		clock.Advance(11 * time.Second)
		sendSweepTick(t, ticks)
		if err := store.Close(); err != nil {
			t.Fatalf("Close error: %v", err)
		}

		// Close 已等待 loop 退出，此时直接检查内部两张表不存在数据竞争。
		if _, ok := store.data["expired"]; ok {
			t.Fatal("expired data key was not swept")
		}
		if _, ok := store.dataExpires["expired"]; ok {
			t.Fatal("expired TTL entry was not swept")
		}
		if _, ok := store.data["alive"]; !ok {
			t.Fatal("unexpired key was swept")
		}
		if _, ok := store.dataExpires["alive"]; !ok {
			t.Fatal("unexpired TTL was swept")
		}
		if _, ok := store.data["permanent"]; !ok {
			t.Fatal("permanent key was swept")
		}
		if _, ok := store.dataExpires["permanent"]; ok {
			t.Fatal("permanent key should not have a TTL entry")
		}
		select {
		case <-stopped:
		default:
			t.Fatal("sweep ticker was not stopped on Close")
		}
	})

	t.Run("exact deadline is kept until clock advances", func(t *testing.T) {
		clock := newFakeClock(time.Unix(1_700_000_000, 0))
		ticks := make(chan time.Time)
		store := newStoreWithTicks(clock.Now, ticks, nil)
		defer store.Close()

		if err := store.SetEx("exact", []byte("v"), 10); err != nil {
			t.Fatalf("SetEx(exact) error: %v", err)
		}
		clock.Advance(10 * time.Second)
		sendSweepTick(t, ticks)
		if err := store.Close(); err != nil {
			t.Fatalf("Close error: %v", err)
		}

		if _, ok := store.data["exact"]; !ok {
			t.Fatal("key at exact deadline was swept")
		}
		if _, ok := store.dataExpires["exact"]; !ok {
			t.Fatal("TTL at exact deadline was swept")
		}
	})

	// GetTTL/Expire/Del 触发的惰性过期也应物理清理两张表。
	t.Run("lazy expiry cleans both maps", func(t *testing.T) {
		clock := newFakeClock(time.Unix(1_700_000_000, 0))
		store := newStoreWithTicks(clock.Now, nil, nil)
		defer store.Close()

		if err := store.SetEx("lazy-ttl", []byte("v"), 5); err != nil {
			t.Fatalf("SetEx(lazy-ttl) error: %v", err)
		}
		if err := store.SetEx("lazy-expire", []byte("v"), 5); err != nil {
			t.Fatalf("SetEx(lazy-expire) error: %v", err)
		}
		if err := store.SetEx("lazy-del", []byte("v"), 5); err != nil {
			t.Fatalf("SetEx(lazy-del) error: %v", err)
		}

		clock.Advance(6 * time.Second)
		assertTTL(t, store, "lazy-ttl", -2)
		if n, err := store.Expire("lazy-expire", 10); err != nil || n != 0 {
			t.Fatalf("Expire(lazy-expire) = (%d, %v), want (0, nil)", n, err)
		}
		if n, err := store.Del("lazy-del"); err != nil || n != 0 {
			t.Fatalf("Del(lazy-del) = (%d, %v), want (0, nil)", n, err)
		}

		if err := store.Close(); err != nil {
			t.Fatalf("Close error: %v", err)
		}
		for _, k := range []string{"lazy-ttl", "lazy-expire", "lazy-del"} {
			if _, ok := store.data[k]; ok {
				t.Fatalf("data[%q] was not lazily deleted", k)
			}
			if _, ok := store.dataExpires[k]; ok {
				t.Fatalf("dataExpires[%q] was not lazily deleted", k)
			}
		}
	})

	t.Run("multiple sweeps clean keys expiring later", func(t *testing.T) {
		clock := newFakeClock(time.Unix(1_700_000_000, 0))
		ticks := make(chan time.Time)
		store := newStoreWithTicks(clock.Now, ticks, nil)
		defer store.Close()

		if err := store.SetEx("short", []byte("v"), 5); err != nil {
			t.Fatalf("SetEx(short) error: %v", err)
		}
		if err := store.SetEx("long", []byte("v"), 20); err != nil {
			t.Fatalf("SetEx(long) error: %v", err)
		}

		clock.Advance(6 * time.Second)
		sendSweepTick(t, ticks)
		assertStoreValue(t, store, "long", "v")

		clock.Advance(15 * time.Second)
		sendSweepTick(t, ticks)
		if err := store.Close(); err != nil {
			t.Fatalf("Close error: %v", err)
		}
		if len(store.data) != 0 || len(store.dataExpires) != 0 {
			t.Fatalf("expected all keys swept, got data=%d expires=%d", len(store.data), len(store.dataExpires))
		}
	})
}

func TestStoreTTLConcurrentOperationsWithSweep(t *testing.T) {
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	ticks := make(chan time.Time)
	store := newStoreWithTicks(clock.Now, ticks, nil)
	defer store.Close()

	const workers = 8
	const opsPerWorker = 100
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				key := fmt.Sprintf("k-%d-%d", id, i%5)
				_ = store.SetEx(key, []byte("v"), uint64(1+i%5))
				_, _ = store.Get(key)
				_, _ = store.GetTTL(key)
				_, _ = store.Expire(key, uint64(1+i%3))
				if i%3 == 0 {
					_, _ = store.Del(key)
				}
				clock.Advance(time.Second)
				if i%10 == 0 {
					select {
					case ticks <- time.Now():
					default:
					}
				}
			}
		}(w)
	}
	wg.Wait()

	clock.Advance(time.Hour)
	sendSweepTick(t, ticks)
	if err := store.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

func TestStoreTTLMethodsAfterClose(t *testing.T) {
	store := NewStore()
	if err := store.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}

	if err := store.SetEx("k", []byte("v"), 10); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("SetEx after Close err = %v, want StoreIsClosed", err)
	}
	if _, err := store.Expire("k", 10); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("Expire after Close err = %v, want StoreIsClosed", err)
	}
	if _, err := store.GetTTL("k"); !errors.Is(err, StoreIsClosed) {
		t.Fatalf("GetTTL after Close err = %v, want StoreIsClosed", err)
	}
}

func TestServerTTLCommands(t *testing.T) {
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

	conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(conn)

	if got := sendRESPCommand(t, conn, r, "SET", "permanent", "v"); got.Type != RespSimpleString || string(got.Data) != "OK" {
		t.Fatalf("SET permanent = %#v, want +OK", got)
	}
	if got := sendRESPCommand(t, conn, r, "SET", "temp", "v", "EX", "100"); got.Type != RespSimpleString || string(got.Data) != "OK" {
		t.Fatalf("SET temp EX 100 = %#v, want +OK", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "temp"); got.Type != RespInteger || got.Integer <= 0 || got.Integer > 100 {
		t.Fatalf("TTL temp = %#v, want integer in (0, 100]", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "permanent"); got.Type != RespInteger || got.Integer != -1 {
		t.Fatalf("TTL permanent = %#v, want -1", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "missing"); got.Type != RespInteger || got.Integer != -2 {
		t.Fatalf("TTL missing = %#v, want -2", got)
	}
	if got := sendRESPCommand(t, conn, r, "EXPIRE", "temp", "200"); got.Type != RespInteger || got.Integer != 1 {
		t.Fatalf("EXPIRE temp = %#v, want :1", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "temp"); got.Type != RespInteger || got.Integer <= 0 || got.Integer > 200 {
		t.Fatalf("TTL temp after EXPIRE = %#v, want integer in (0, 200]", got)
	}
	if got := sendRESPCommand(t, conn, r, "EXPIRE", "missing", "10"); got.Type != RespInteger || got.Integer != 0 {
		t.Fatalf("EXPIRE missing = %#v, want :0", got)
	}
	if got := sendRESPCommand(t, conn, r, "EXPIRE", "temp", "0"); got.Type != RespError {
		t.Fatalf("EXPIRE temp 0 = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "SET", "temp", "v", "EX", "0"); got.Type != RespError {
		t.Fatalf("SET temp EX 0 = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "SET", "temp", "v", "EX", "-1"); got.Type != RespError {
		t.Fatalf("SET temp EX -1 = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "SET", "temp", "v", "FOO", "10"); got.Type != RespError {
		t.Fatalf("SET temp FOO 10 = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "EXPIRE", "temp", "-5"); got.Type != RespError {
		t.Fatalf("EXPIRE temp -5 = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "EXPIRE", "temp", "10", "extra"); got.Type != RespError {
		t.Fatalf("EXPIRE extra arg = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL"); got.Type != RespError {
		t.Fatalf("TTL no arg = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "a", "b"); got.Type != RespError {
		t.Fatalf("TTL two args = %#v, want RespError", got)
	}
	if got := sendRESPCommand(t, conn, r, "SET", "lower", "v", "ex", "50"); got.Type != RespSimpleString || string(got.Data) != "OK" {
		t.Fatalf("SET lower ex 50 = %#v, want +OK", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "lower"); got.Type != RespInteger || got.Integer <= 0 || got.Integer > 50 {
		t.Fatalf("TTL lower = %#v, want integer in (0, 50]", got)
	}
	if got := sendRESPCommand(t, conn, r, "SET", "temp", "v2"); got.Type != RespSimpleString || string(got.Data) != "OK" {
		t.Fatalf("SET temp overwrite = %#v, want +OK", got)
	}
	if got := sendRESPCommand(t, conn, r, "TTL", "temp"); got.Type != RespInteger || got.Integer != -1 {
		t.Fatalf("TTL temp after overwrite = %#v, want -1", got)
	}
}
