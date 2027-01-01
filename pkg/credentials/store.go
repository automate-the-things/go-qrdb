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

package credentials

import (
	"context"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// Store is the record store the barrier strategy keeps every credential
// record in: values, version history and the metadata record that carries
// the rotation policy and claim. A node binds the system shard's replicated
// KV, whose PutIfAbsent and CompareAndSwap are Raft transactions, so a
// conditional write decides once for the whole cluster; a tenant's store is
// its home store (NewKVStore), replicated the same way under the tenant's
// own key. Get reports a missing
// key with seal.ErrSecretNotFound.
type Store interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]string, error)
	PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error)
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
	// PutAllIfAllUnchanged applies every write in one commit, and only
	// while every guard's key still holds its expected value (a nil
	// Guard.Value means the key must be absent). It reports false with a
	// nil error, having written nothing, when a guard did not hold.
	PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error)
}

var (
	_ Store = (*seal.StorageBarrier)(nil)
	_ Store = (*boundStore)(nil)
	_ Store = kvStore{}
)

// atomicBatchKV is the kvstore surface a Store needs: conditional writes on
// one key and the guarded batch that commits several records at once.
type atomicBatchKV interface {
	kvstore.AtomicKVStore
	kvstore.MultiGuardedBatchKVStore
}

// kvStore is a Store over a kvstore.AtomicKVStore that also serves the
// guarded batch, the shape of a tenant's home store. kvstore reports a
// missing key as nil, nil; a Store reports it as seal.ErrSecretNotFound.
type kvStore struct{ atomicBatchKV }

// NewKVStore returns a Store over kv, which must serve conditional writes
// (kvstore.AtomicKVStore) and the guarded batch
// (kvstore.MultiGuardedBatchKVStore): a tenant's home store on a cluster
// decides them in its Raft group, so a rotation claim taken through one
// node fences every other and a rotation commits its records in one write.
// It returns ErrNilStore for a nil kv and ErrStoreNotAtomic for one that
// serves no conditional writes or no guarded batch.
func NewKVStore(kv kvstore.KVStore) (Store, error) {
	if kv == nil {
		return nil, ErrNilStore
	}
	atomicKV, ok := kv.(atomicBatchKV)
	if !ok {
		return nil, ErrStoreNotAtomic
	}
	// A barrier store always offers the batch by type and forwards it to
	// its backend, which may have none: ask, so the store is refused here
	// rather than at its first write.
	if !seal.HasGuardedBatch(kv) {
		return nil, ErrStoreNotAtomic
	}
	return kvStore{atomicKV}, nil
}

// Get returns key's value, or seal.ErrSecretNotFound when it is absent.
func (s kvStore) Get(ctx context.Context, key string) ([]byte, error) {
	data, err := s.atomicBatchKV.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, seal.ErrSecretNotFound
	}
	return data, nil
}

// storeBox lets an interface value sit behind an atomic.Pointer.
type storeBox struct{ Store }

// boundStore is the Store a service holds. A node builds the credential
// service with its seal subsystem, before the system shard's KV exists, and
// binds the replicated store once it does; until then every call fails
// closed with ErrStoreUnavailable. The swap is lock-free, so a bind never
// blocks a call in flight.
type boundStore struct {
	p atomic.Pointer[storeBox]
}

// newBoundStore returns a boundStore over st, or an unbound one for a nil st.
func newBoundStore(st Store) *boundStore {
	b := &boundStore{}
	if st != nil {
		b.p.Store(&storeBox{st})
	}
	return b
}

// bind attaches st; a nil st is refused with ErrNilStore.
func (b *boundStore) bind(st Store) error {
	if st == nil {
		return ErrNilStore
	}
	b.p.Store(&storeBox{st})
	return nil
}

// current returns the bound store, or ErrStoreUnavailable.
func (b *boundStore) current() (Store, error) {
	box := b.p.Load()
	if box == nil {
		return nil, ErrStoreUnavailable
	}
	return box.Store, nil
}

// Get implements Store.
func (b *boundStore) Get(ctx context.Context, key string) ([]byte, error) {
	st, err := b.current()
	if err != nil {
		return nil, err
	}
	return st.Get(ctx, key)
}

// Put implements Store.
func (b *boundStore) Put(ctx context.Context, key string, value []byte) error {
	st, err := b.current()
	if err != nil {
		return err
	}
	return st.Put(ctx, key, value)
}

// Delete implements Store.
func (b *boundStore) Delete(ctx context.Context, key string) error {
	st, err := b.current()
	if err != nil {
		return err
	}
	return st.Delete(ctx, key)
}

// List implements Store.
func (b *boundStore) List(ctx context.Context, prefix string) ([]string, error) {
	st, err := b.current()
	if err != nil {
		return nil, err
	}
	return st.List(ctx, prefix)
}

// PutIfAbsent implements Store.
func (b *boundStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	st, err := b.current()
	if err != nil {
		return false, err
	}
	return st.PutIfAbsent(ctx, key, value)
}

// CompareAndSwap implements Store.
func (b *boundStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	st, err := b.current()
	if err != nil {
		return false, err
	}
	return st.CompareAndSwap(ctx, key, expected, next)
}

// PutAllIfAllUnchanged implements Store.
func (b *boundStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	st, err := b.current()
	if err != nil {
		return false, err
	}
	return st.PutAllIfAllUnchanged(ctx, guards, writes)
}

// HasGuardedBatch reports what the bound store reports
// (kvstore.GuardedBatchReporter); false while nothing is bound.
func (b *boundStore) HasGuardedBatch() bool {
	st, err := b.current()
	if err != nil {
		return false
	}
	return kvstore.HasGuardedBatch(st)
}
