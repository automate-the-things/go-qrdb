// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package kvstoretest

import (
	"bytes"
	"context"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// lateInner is the store a LateStore forwards to: what the metadata stores
// with a guarded batch have in common.
type lateInner interface {
	kvstore.GuardedBatchReporter

	Get(ctx context.Context, key string) ([]byte, error)
	Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
	List(ctx context.Context, prefix string) ([]string, error)
	Exists(ctx context.Context, key string) (bool, error)

	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error)
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
	CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
	PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error)

	Close() error
}

// LateStore delivers writes late. While it holds, a write waits as one does
// that is on its way to the store: its caller is answered with the caller's
// context error once that context ends, and the write itself is forwarded
// unchanged to the wrapped store when the test calls Release. It does not
// honour cancellation, which is its purpose: a real transport may apply a
// write its caller has given up on. Reads are never held.
type LateStore struct {
	lateInner

	mu   sync.Mutex
	held chan struct{} // non-nil while holding; closed at the first held write
	late []*lateWrite
}

// lateWrite is one held write.
type lateWrite struct {
	apply   func(ctx context.Context) (bool, error)
	done    chan struct{}
	outcome LateOutcome
}

// LateOutcome is what the wrapped store answered a released write. Applied
// is true for a successful write that has no condition.
type LateOutcome struct {
	Applied bool
	Err     error
}

// NewLateStore returns a LateStore over inner that holds nothing yet.
func NewLateStore(inner lateInner) *LateStore { return &LateStore{lateInner: inner} }

// Hold holds every write from now on. The returned channel is closed when
// the first one has arrived.
func (s *LateStore) Hold() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held == nil {
		s.held = make(chan struct{})
	}
	return s.held
}

// Release delivers the held writes to the wrapped store in the order they
// arrived, whether or not their callers still wait, and returns the store's
// answers in that order. Later writes are not held.
func (s *LateStore) Release() []LateOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	outcomes := make([]LateOutcome, 0, len(s.late))
	for _, w := range s.late {
		w.outcome.Applied, w.outcome.Err = w.apply(context.Background())
		close(w.done)
		outcomes = append(outcomes, w.outcome)
	}
	s.late, s.held = nil, nil
	return outcomes
}

// write forwards apply, or holds it.
func (s *LateStore) write(ctx context.Context, apply func(ctx context.Context) (bool, error)) (bool, error) {
	s.mu.Lock()
	if s.held == nil {
		s.mu.Unlock()
		return apply(ctx)
	}
	w := &lateWrite{apply: apply, done: make(chan struct{})}
	s.late = append(s.late, w)
	if len(s.late) == 1 {
		close(s.held)
	}
	s.mu.Unlock()
	select {
	case <-w.done:
		return w.outcome.Applied, w.outcome.Err
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// Put implements kvstore.KVStore.
func (s *LateStore) Put(ctx context.Context, key string, value []byte) error {
	value = bytes.Clone(value)
	_, err := s.write(ctx, func(ctx context.Context) (bool, error) {
		err := s.lateInner.Put(ctx, key, value)
		return err == nil, err
	})
	return err
}

// Delete implements kvstore.KVStore.
func (s *LateStore) Delete(ctx context.Context, key string) error {
	_, err := s.write(ctx, func(ctx context.Context) (bool, error) {
		err := s.lateInner.Delete(ctx, key)
		return err == nil, err
	})
	return err
}

// PutIfAbsent implements kvstore.AtomicKVStore.
func (s *LateStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	value = bytes.Clone(value)
	return s.write(ctx, func(ctx context.Context) (bool, error) {
		return s.lateInner.PutIfAbsent(ctx, key, value)
	})
}

// CompareAndSwap implements kvstore.AtomicKVStore.
func (s *LateStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	expected, next = bytes.Clone(expected), bytes.Clone(next)
	return s.write(ctx, func(ctx context.Context) (bool, error) {
		return s.lateInner.CompareAndSwap(ctx, key, expected, next)
	})
}

// CompareAndDelete implements kvstore.AtomicKVStore.
func (s *LateStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	expected = bytes.Clone(expected)
	return s.write(ctx, func(ctx context.Context) (bool, error) {
		return s.lateInner.CompareAndDelete(ctx, key, expected)
	})
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore:
// PutAllIfAllUnchanged with a single guard.
func (s *LateStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore.
func (s *LateStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	guards, writes = slices.Clone(guards), slices.Clone(writes)
	for i := range guards {
		guards[i].Value = bytes.Clone(guards[i].Value)
	}
	for i := range writes {
		writes[i].Value = bytes.Clone(writes[i].Value)
	}
	return s.write(ctx, func(ctx context.Context) (bool, error) {
		return s.lateInner.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}
