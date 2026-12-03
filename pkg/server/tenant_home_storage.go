package server

import (
	"context"
	"errors"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// homeKV is the logical key-value surface of an isolated tenant's home
// store: its barrier (seal.TenantBarrier), which decrypts on read and
// encrypts on write under the tenant's own key.
type homeKV interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, value []byte) error
	Delete(ctx context.Context, key string) error
	Exists(ctx context.Context, key string) (bool, error)
	List(ctx context.Context, prefix string) ([]string, error)
	PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error)
}

// ErrHomeBatchConflict is returned when a staged home-store batch could
// not be committed in one atomic write.
var ErrHomeBatchConflict = errors.New("server: tenant home store batch was not committed")

// homeStorage presents a tenant's home store (the logical view through its
// barrier) as a storage.Storage, the unit part a standalone backup captures
// and restores. Every value crosses the barrier, so a captured value is the
// plaintext the backup re-encrypts under the tenant's backup key, and a
// restored one is encrypted under the target tenant's own barrier key:
// nothing is ever written to disk unencrypted. The barrier's own key
// records (under reserved) are not data and are never part of the view.
type homeStorage struct {
	kv       homeKV
	reserved string
}

// newHomeStorage returns the home store of tenantID over its barrier.
func newHomeStorage(tenantID string, kv homeKV) *homeStorage {
	return &homeStorage{kv: kv, reserved: "tenant/" + tenantID + "/"}
}

// view reads the whole logical store into an in-memory copy. A standalone
// capture calls it inside the backup fence, so the copy is a consistent cut.
func (h *homeStorage) view() (storage.Storage, error) {
	ctx := context.Background()
	// Enumerate keys first and skip the barrier's own records before any
	// value is read: the root-key and metadata records under the reserved
	// prefix are stored raw, so decrypting them would fail.
	keys, err := h.kv.List(ctx, "")
	if err != nil {
		return nil, err
	}
	mem := memory.NewStorage()
	for _, key := range keys {
		if strings.HasPrefix(key, h.reserved) {
			continue
		}
		value, gerr := h.kv.Get(ctx, key)
		if errors.Is(gerr, seal.ErrSecretNotFound) {
			continue
		}
		if gerr == nil {
			gerr = mem.Set([]byte(key), value)
		}
		if gerr != nil {
			_ = mem.Close()
			return nil, gerr
		}
	}
	return mem, nil
}

func (h *homeStorage) Get(key []byte) ([]byte, error) {
	v, err := h.kv.Get(context.Background(), string(key))
	if errors.Is(err, seal.ErrSecretNotFound) {
		return nil, nil
	}
	return v, err
}

func (h *homeStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	mem, err := h.view()
	if err != nil {
		return &errIterator{err: err}
	}
	return mem.NewIterator(opts)
}

func (h *homeStorage) Set(key, value []byte) error {
	return h.kv.Put(context.Background(), string(key), value)
}

func (h *homeStorage) Delete(key []byte) error {
	err := h.kv.Delete(context.Background(), string(key))
	if errors.Is(err, seal.ErrSecretNotFound) {
		return nil
	}
	return err
}

func (h *homeStorage) DeleteRange(start, end []byte) error {
	if err := storage.ValidateRange(start, end); err != nil {
		return err
	}
	keys, err := h.keysIn(start, end)
	if err != nil {
		return err
	}
	for _, k := range keys {
		if err := h.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func (h *homeStorage) keysIn(start, end []byte) ([][]byte, error) {
	mem, err := h.view()
	if err != nil {
		return nil, err
	}
	defer func() { _ = mem.Close() }()
	it := mem.NewIterator(&storage.IteratorOptions{LowerBound: start, UpperBound: end, OnlyKeys: true})
	defer func() { _ = it.Close() }()
	var out [][]byte
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		out = append(out, append([]byte(nil), it.Key()...))
	}
	return out, it.Error()
}

func (h *homeStorage) List(prefix []byte) ([][]byte, error) {
	var end []byte
	if len(prefix) > 0 {
		end = storage.PrefixEnd(prefix)
	}
	return h.keysIn(prefix, end)
}

func (h *homeStorage) Exists(key []byte) (bool, error) {
	return h.kv.Exists(context.Background(), string(key))
}

func (h *homeStorage) Batch() storage.Batch {
	return &homeBatch{store: h}
}

func (h *homeStorage) Snapshot() (storage.Snapshot, error) {
	mem, err := h.view()
	if err != nil {
		return nil, err
	}
	return &memSnapshot{Storage: mem}, nil
}

// Close does nothing: the barrier belongs to the registry.
func (h *homeStorage) Close() error { return nil }

// memSnapshot is a point-in-time copy of a home store.
type memSnapshot struct{ storage.Storage }

// homeBatch stages a restore's writes and commits them as one atomic
// barrier write, so a unit whose other part fails leaves none of them.
type homeBatch struct {
	store   *homeStorage
	writes  []kvstore.KV
	deletes [][]byte
}

func (b *homeBatch) Get(key []byte) ([]byte, error) { return b.store.Get(key) }

func (b *homeBatch) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	return b.store.NewIterator(opts)
}

func (b *homeBatch) Set(key, value []byte) error {
	b.writes = append(b.writes, kvstore.KV{Key: string(key), Value: append([]byte(nil), value...)})
	return nil
}

func (b *homeBatch) Delete(key []byte) error {
	b.deletes = append(b.deletes, append([]byte(nil), key...))
	return nil
}

func (b *homeBatch) DeleteRange(start, end []byte) error {
	keys, err := b.store.keysIn(start, end)
	if err != nil {
		return err
	}
	b.deletes = append(b.deletes, keys...)
	return nil
}

func (b *homeBatch) Commit() error {
	for _, k := range b.deletes {
		if err := b.store.Delete(k); err != nil {
			return err
		}
	}
	if len(b.writes) > 0 {
		ok, err := b.store.kv.PutAllIfAllUnchanged(context.Background(), nil, b.writes)
		if err != nil {
			return err
		}
		if !ok {
			return ErrHomeBatchConflict
		}
	}
	b.writes, b.deletes = nil, nil
	return nil
}

func (b *homeBatch) Rollback() error {
	b.writes, b.deletes = nil, nil
	return nil
}

func (b *homeBatch) Close() error { return b.Rollback() }

// errIterator is an iterator that holds only the error its view failed with.
type errIterator struct{ err error }

func (e *errIterator) SeekToFirst() bool { return false }
func (e *errIterator) SeekToLast() bool  { return false }
func (e *errIterator) Seek([]byte) bool  { return false }
func (e *errIterator) Next() bool        { return false }
func (e *errIterator) Prev() bool        { return false }
func (e *errIterator) Valid() bool       { return false }
func (e *errIterator) Key() []byte       { return nil }
func (e *errIterator) Value() []byte     { return nil }
func (e *errIterator) Error() error      { return e.err }
func (e *errIterator) Close() error      { return nil }

// StandaloneTenantHooks returns the TenantUnitHooks of a standalone node:
// Home is the tenant's barrier view; Create registers a tenant the target
// does not hold yet (its barrier, under a fresh tenant key wrapped by the
// target's own system barrier, and its volume pool assignment, so the
// tenant host has a data root); Discard closes the tenant host, removes
// the barrier and deletes the data roots Create made. The tenant's backup
// envelope key is resolved by the restore from the backup itself before
// any import, so Create handles no key material.
func StandaloneTenantHooks(barriers *seal.BarrierRegistry, hosts *TenantHostRegistry) TenantUnitHooks {
	return TenantUnitHooks{
		Home: func(_ context.Context, tenantID string) (storage.Storage, error) {
			tb, err := barriers.GetTenant(tenantID)
			if err != nil {
				return nil, err
			}
			return newHomeStorage(tenantID, tb), nil
		},
		Create: func(ctx context.Context, tenantID string) error {
			if _, err := barriers.RegisterBarrierTenant(ctx, tenantID, true); err != nil {
				return err
			}
			// A fresh registration is neither initialized nor unsealed: the
			// import needs an open barrier, so initialize it under its
			// system-managed strategy now, as tenant creation does, and drop
			// the registration if that fails.
			if err := barriers.InitializeTenant(ctx, tenantID, seal.Credentials{}); err != nil {
				return errors.Join(err, barriers.UnregisterTenant(tenantID))
			}
			return nil
		},
		Discard: func(ctx context.Context, tenantID string) error {
			var errs []error
			if hosts != nil {
				errs = append(errs, hosts.Close(tenantID))
			}
			// Reverse the registration fully, as DestroyTenant does: the
			// barrier and its per-tenant store close (ReleaseTenant), the
			// data roots go, and last the records naming them -- the
			// barrier posture, the volume assignment and its capacity
			// reservation (DropTenantRecords) -- so a retry, or a tenant
			// created later under the id, finds nothing of this one.
			roots, rerr := barriers.TenantDataRootCandidates(ctx, tenantID)
			errs = append(errs, rerr)
			if err := barriers.ReleaseTenant(ctx, tenantID); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
				errs = append(errs, err)
			}
			for _, root := range roots {
				errs = append(errs, barriers.RemoveDataRoot(ctx, root))
			}
			errs = append(errs, barriers.DropTenantRecords(ctx, tenantID))
			return errors.Join(errs...)
		},
	}
}
