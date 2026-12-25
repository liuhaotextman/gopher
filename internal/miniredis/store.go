package miniredis

import (
	"bytes"
	"errors"
	"sync"
	"time"
)

const (
	opGet = iota
	opSet
	opDel
	opTTL
	opGetTTL
)

var ErrKeyNotFound = errors.New("key not found")
var StoreIsClosed = errors.New("store is closed")
var OperationNotFound = errors.New("operation not found")

const MaxKeyTTL = 10 * 365 * 86400

const defaultSweepInterval = time.Second

type req struct {
	op      int
	key     string
	keys    []string
	val     []byte
	replyCh chan<- reply
	ttl     time.Time
}

type reply struct {
	val        []byte
	ok         bool
	err        error
	effectNum  uint
	ttl        time.Time
	ttlSeconds int64
}

type Store struct {
	data        map[string][]byte
	dataExpires map[string]time.Time
	reqCh       chan req
	closeCh     chan struct{}
	closeOnce   sync.Once
	timeNow     func() time.Time
	wg          sync.WaitGroup
	sweepTicks  <-chan time.Time
	stopSweep   func()
}

func NewStore() *Store {
	return NewStoreWithClock(nil)
}

func NewStoreWithClock(timeNow func() time.Time) *Store {
	ticker := time.NewTicker(defaultSweepInterval)

	return newStoreWithTicks(timeNow, ticker.C, ticker.Stop)
}

// newStoreWithTicks 允许注入定期清理的 tick 来源，测试可用通道确定性触发清理。
func newStoreWithTicks(timeNow func() time.Time, sweepTicks <-chan time.Time, stopSweep func()) *Store {
	if stopSweep == nil {
		stopSweep = func() {}
	}
	store := &Store{
		data:        make(map[string][]byte),
		dataExpires: make(map[string]time.Time),
		reqCh:       make(chan req),
		closeCh:     make(chan struct{}),
		timeNow:     timeNow,
		sweepTicks:  sweepTicks,
		stopSweep:   stopSweep,
	}
	store.wg.Go(func() {
		store.loop()
	})

	return store
}

func (s *Store) getTimeNow() time.Time {
	if s.timeNow != nil {
		return s.timeNow()
	}

	return time.Now()
}

func (s *Store) loop() {
	defer s.stopSweep()

	getHandler := func(key string, now time.Time) reply {
		var result reply
		val, ok := s.data[key]
		result.ok = ok
		if !ok {
			result.err = ErrKeyNotFound
			return result
		}

		expire, expireOk := s.dataExpires[key]
		if expireOk && expired(expire, now) {
			delete(s.data, key)
			delete(s.dataExpires, key)
			result.ok = false
			result.err = ErrKeyNotFound
			return result
		}
		result.val = bytes.Clone(val)
		result.ttl = expire

		return result
	}
	setHandler := func(r req) reply {
		var result reply
		cp := make([]byte, len(r.val))
		copy(cp, r.val)
		s.data[r.key] = cp

		if r.ttl.IsZero() {
			delete(s.dataExpires, r.key)
		} else {
			s.dataExpires[r.key] = r.ttl
		}
		result.ok = true

		return result
	}
	delHandler := func(keys []string, now time.Time) reply {
		var result reply
		var successNum uint
		for _, key := range keys {
			_, ok := s.data[key]
			if !ok {
				continue
			}
			delete(s.data, key)
			expire, expireOk := s.dataExpires[key]
			if expireOk {
				delete(s.dataExpires, key)
			}
			if !expireOk || !expired(expire, now) {
				successNum++
			}
		}
		result.ok = true
		result.effectNum = successNum

		return result
	}
	ttlHandler := func(key string, ttl time.Time, now time.Time) reply {
		result := getHandler(key, now)
		if result.err != nil {
			return result
		}
		s.dataExpires[key] = ttl

		return result
	}
	getTTLHandler := func(key string, now time.Time) reply {
		res := getHandler(key, now)
		if errors.Is(res.err, ErrKeyNotFound) {
			return reply{ok: true, ttlSeconds: -2}
		}
		if res.err != nil {
			return res
		}
		if res.ttl.IsZero() {
			return reply{ok: true, ttlSeconds: -1}
		}
		remaining := res.ttl.Sub(now)
		return reply{ok: true, ttlSeconds: int64(remaining / time.Second)}
	}
	for {
		select {
		case req := <-s.reqCh:
			res := reply{}
			switch req.op {
			case opGet:
				res = getHandler(req.key, s.getTimeNow())

			case opSet:
				res = setHandler(req)

			case opDel:
				res = delHandler(req.keys, s.getTimeNow())
			case opTTL:
				res = ttlHandler(req.key, req.ttl, s.getTimeNow())
			case opGetTTL:
				res = getTTLHandler(req.key, s.getTimeNow())
			default:
				res.err = OperationNotFound
			}
			req.replyCh <- res
		case <-s.sweepTicks:
			s.sweepExpired(s.getTimeNow())
		case <-s.closeCh:
			return
		}
	}
}

func expired(deadline, now time.Time) bool {
	return now.After(deadline)
}

func (s *Store) sweepExpired(now time.Time) {
	for key, expire := range s.dataExpires {
		if !expired(expire, now) {
			continue
		}
		delete(s.data, key)
		delete(s.dataExpires, key)
	}
}

func (s *Store) Ping() ([]byte, error) {
	select {
	case <-s.closeCh:
		return nil, StoreIsClosed
	default:
		return []byte("PONG"), nil
	}
}

func (s *Store) Get(key string) ([]byte, error) {
	r := req{op: opGet, key: key}
	res := s.operate(r)

	return res.val, res.err
}

func (s *Store) Set(key string, value []byte) error {
	r := req{op: opSet, key: key, val: value}
	res := s.operate(r)

	return res.err
}

func (s *Store) SetEx(key string, value []byte, expireSeconds uint64) error {
	if expireSeconds == 0 || expireSeconds > MaxKeyTTL {
		return errors.New("expire seconds out of range")
	}
	r := req{op: opSet, key: key, val: value, ttl: s.getTimeNow().Add(time.Duration(expireSeconds) * time.Second)}
	res := s.operate(r)

	return res.err
}

func (s *Store) Expire(key string, expireSeconds uint64) (int64, error) {
	if expireSeconds == 0 || expireSeconds > MaxKeyTTL {
		return 0, errors.New("expire seconds out of range")
	}
	expireTime := s.getTimeNow().Add(time.Duration(expireSeconds) * time.Second)

	return s.TTL(key, expireTime)
}

func (s *Store) TTL(key string, expire time.Time) (int64, error) {
	r := req{op: opTTL, key: key, ttl: expire}
	res := s.operate(r)
	if errors.Is(res.err, ErrKeyNotFound) {
		return 0, nil
	}
	if res.err != nil {
		return 0, res.err
	}
	return 1, nil
}

func (s *Store) GetTTL(key string) (int64, error) {
	r := req{op: opGetTTL, key: key}
	res := s.operate(r)
	if res.err != nil {
		return 0, res.err
	}
	return res.ttlSeconds, nil
}

func (s *Store) Del(keys ...string) (uint, error) {
	r := req{op: opDel, keys: keys}
	res := s.operate(r)

	return res.effectNum, res.err
}

func (s *Store) operate(r req) reply {
	var res reply
	ch := make(chan reply, 1)
	r.replyCh = ch

	select {
	case s.reqCh <- r:
	case <-s.closeCh:
		res.err = StoreIsClosed
		return res
	}

	select {
	case res = <-ch:
		return res
	case <-s.closeCh:
		res.err = StoreIsClosed
		return res
	}
}

func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		close(s.closeCh)
	})
	s.wg.Wait()

	return nil
}
