package miniredis

import (
	"bytes"
	"errors"
	"sync"
)

const (
	opGet = iota
	opSet
	opDel
)

var ErrKeyNotFound = errors.New("key not found")
var StoreIsClosed = errors.New("store is closed")

type req struct {
	op      int
	key     string
	keys    []string
	val     []byte
	replyCh chan<- reply
}

type reply struct {
	val       []byte
	ok        bool
	err       error
	effectNum uint
}

type Store struct {
	data      map[string][]byte
	reqCh     chan req
	closeCh   chan struct{}
	closeOnce sync.Once
}

func NewStore() *Store {
	store := &Store{
		data:    make(map[string][]byte),
		reqCh:   make(chan req),
		closeCh: make(chan struct{}),
	}
	go func() {
		store.loop()
	}()

	return store
}

func (s *Store) loop() {
	for {
		select {
		case req := <-s.reqCh:
			res := reply{}
			switch req.op {
			case opGet:
				val, ok := s.data[req.key]
				res.ok = ok
				if ok == false {
					res.err = ErrKeyNotFound
				} else {
					res.val = bytes.Clone(val)
				}
			case opSet:
				cp := make([]byte, len(req.val))
				copy(cp, req.val)
				s.data[req.key] = cp
				res.ok = true
			case opDel:
				var successNum uint
				for _, key := range req.keys {
					_, ok := s.data[key]
					if !ok {
						continue
					}
					delete(s.data, key)
					successNum++
				}
				res.ok = true
				res.effectNum = successNum
			}
			req.replyCh <- res
		case <-s.closeCh:
			return
		}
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
	ch := make(chan reply, 1)
	r := req{op: opGet, key: key, replyCh: ch}
	select {
	case s.reqCh <- r:
	case <-s.closeCh:
		return nil, StoreIsClosed
	}

	select {
	case res := <-ch:
		return res.val, res.err
	case <-s.closeCh:
		return nil, StoreIsClosed
	}
}

func (s *Store) Set(key string, value []byte) error {
	ch := make(chan reply, 1)
	r := req{op: opSet, key: key, val: value, replyCh: ch}
	select {
	case s.reqCh <- r:
	case <-s.closeCh:
		return StoreIsClosed
	}

	select {
	case res := <-ch:
		return res.err
	case <-s.closeCh:
		return StoreIsClosed
	}
}

func (s *Store) Del(keys ...string) (uint, error) {
	ch := make(chan reply, 1)
	r := req{op: opDel, keys: keys, replyCh: ch}
	select {
	case s.reqCh <- r:
	case <-s.closeCh:
		return 0, StoreIsClosed
	}

	select {
	case res := <-ch:
		return res.effectNum, res.err
	case <-s.closeCh:
		return 0, StoreIsClosed
	}
}

func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		close(s.closeCh)
	})

	return nil
}
