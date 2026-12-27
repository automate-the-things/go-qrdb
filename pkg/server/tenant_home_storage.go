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

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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
	// ScanStored reads records as the barrier stores them, still encrypted
	// under the tenant's key; Decrypt opens one. Snapshot pins with the
	// first and decrypts with the second only once its pin is read.
	ScanStored(ctx context.Context, prefix string, fn func(key string, stored []byte) error) error
	Decrypt(stored []byte) ([]byte, error)
}

// Compile-time interface assertions.
var (
	_ homeKV           = (*seal.TenantBarrier)(nil)
	_ storage.Storage  = (*homeStorage)(nil)
	_ storage.Batch    = (*homeBatch)(nil)
	_ storage.Snapshot = (*pinnedSnapshot)(nil)
	_ storage.Iterator = (*errIterator)(nil)
)

// errHomeBatchConflict is returned when a staged home-store batch could
// not be committed in one atomic write.
var errHomeBatchConflict = errors.New("server: tenant home store batch was not committed")

// errHomeReservedKey refuses a write to one of the barrier's own records
// (its wrapped root key and metadata) through the home store view.
var errHomeReservedKey = errors.New("server: key is reserved for the tenant's barrier")

// homeStorage presents a tenant's home store (the logical view through its
// barrier) as a storage.Storage, the unit part a standalone backup captures
// and restores. Every value crosses the barrier, so a captured value is the
// plaintext the backup re-encrypts under the tenant's backup key, and a
// restored one is encrypted under the target tenant's own barrier key:
// nothing is ever written to disk unencrypted. The barrier's own key
// records (under reserved) are not data and are never part of the view: they
// read as absent, and a write to one is refused.
type homeStorage struct {
	kv       homeKV
	reserved string
}

// newHomeStorage returns the home store of tenantID over its barrier.
func newHomeStorage(tenantID string, kv homeKV) *homeStorage {
	return &homeStorage{kv: kv, reserved: "tenant/" + tenantID + "/"}
}

// isReserved reports whether key is one of the barrier's own records.
func (h *homeStorage) isReserved(key string) bool {
	return strings.HasPrefix(key, h.reserved)
}

// checkWrite refuses a key the view does not let a caller write.
func (h *homeStorage) checkWrite(key []byte) error {
	if len(key) == 0 {
		return storage.ErrEmptyKey
	}
	if h.isReserved(string(key)) {
		return fmt.Errorf("%w: %q", errHomeReservedKey, key)
	}
	return nil
}

// view reads the whole logical store, decrypted, into an in-memory copy.
// A capture never calls it under its backup fence: Snapshot pins without
// decrypting.
func (h *homeStorage) view() (storage.Storage, error) {
	// Enumerate keys first and skip the barrier's own records before any
	// value is read: the root-key and metadata records under the reserved
	// prefix are stored raw, so decrypting them would fail.
	keys, err := h.keysIn(nil, nil)
	if err != nil {
		return nil, err
	}
	mem := memory.NewStorage()
	for _, key := range keys {
		value, err := h.Get(key)
		if err == nil && value == nil {
			continue // deleted since it was listed
		}
		if err == nil {
			err = mem.Set(key, value)
		}
		if err != nil {
			_ = mem.Close()
			return nil, fmt.Errorf("server: read tenant home store key %q: %w", key, err)
		}
	}
	return mem, nil
}

// Get returns the decrypted value of key, or nil when the store holds none.
// A stored empty value reads as empty, never as nil.
func (h *homeStorage) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, storage.ErrEmptyKey
	}
	if h.isReserved(string(key)) {
		return nil, nil
	}
	v, err := h.kv.Get(context.Background(), string(key))
	if errors.Is(err, seal.ErrSecretNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if v == nil {
		// Decrypting an empty value yields nil, which would read as absent.
		v = []byte{}
	}
	return v, nil
}

// NewIterator iterates over a decrypted copy of the store taken now. A
// store that cannot be read yields an iterator that holds the error.
func (h *homeStorage) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	mem, err := h.view()
	if err != nil {
		return &errIterator{err: err}
	}
	// The iterator steps through its own copy of the tree, so the view can
	// close at once.
	defer func() { _ = mem.Close() }()
	return mem.NewIterator(opts)
}

func (h *homeStorage) Set(key, value []byte) error {
	if err := h.checkWrite(key); err != nil {
		return err
	}
	return h.kv.Put(context.Background(), string(key), value)
}

func (h *homeStorage) Delete(key []byte) error {
	if err := h.checkWrite(key); err != nil {
		return err
	}
	err := h.kv.Delete(context.Background(), string(key))
	if errors.Is(err, seal.ErrSecretNotFound) {
		return nil
	}
	return err
}

// DeleteRange removes the data keys in [start, end) one by one; a caller that
// needs all of them or none uses Batch. The barrier's own records inside the
// range stay.
func (h *homeStorage) DeleteRange(start, end []byte) error {
	if err := storage.ValidateRange(start, end); err != nil {
		return err
	}
	keys, err := h.keysIn(start, end)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := h.Delete(key); err != nil {
			return fmt.Errorf("server: delete tenant home store key %q: %w", key, err)
		}
	}
	return nil
}

// keysIn returns the data keys in [start, end) in key order, without reading
// a value. An empty start or end is unbounded.
func (h *homeStorage) keysIn(start, end []byte) ([][]byte, error) {
	keys, err := h.kv.List(context.Background(), "")
	if err != nil {
		return nil, fmt.Errorf("server: list tenant home store: %w", err)
	}
	sort.Strings(keys)
	var out [][]byte
	for _, key := range keys {
		if !h.isReserved(key) && inKeyRange(key, start, end) {
			out = append(out, []byte(key))
		}
	}
	return out, nil
}

// inKeyRange reports whether key is in [start, end); an empty bound is open.
func inKeyRange(key string, start, end []byte) bool {
	return key >= string(start) && (len(end) == 0 || key < string(end))
}

func (h *homeStorage) List(prefix []byte) ([][]byte, error) {
	return h.keysIn(prefix, storage.PrefixEnd(prefix))
}

func (h *homeStorage) Exists(key []byte) (bool, error) {
	if len(key) == 0 {
		return false, storage.ErrEmptyKey
	}
	if h.isReserved(string(key)) {
		return false, nil
	}
	return h.kv.Exists(context.Background(), string(key))
}

func (h *homeStorage) Batch() storage.Batch {
	return &homeBatch{store: h, staged: make(map[string]kvstore.KV)}
}

// Snapshot pins the store's point without decrypting it: it copies every
// record as the barrier stores it, still under the tenant's key. A
// standalone capture takes it inside its backup fence, so the fence covers
// only that copy; the snapshot decrypts the copy on its first read, which
// the capture makes once the fence is released (#1777).
func (h *homeStorage) Snapshot() (storage.Snapshot, error) {
	sealed := memory.NewStorage()
	err := h.kv.ScanStored(context.Background(), "", func(key string, stored []byte) error {
		// The barrier's own records under the reserved prefix are stored
		// raw and are no part of the logical store. A nil record was
		// deleted between the scan's listing and its read.
		if h.isReserved(key) || stored == nil {
			return nil
		}
		return sealed.Set([]byte(key), stored)
	})
	if err != nil {
		_ = sealed.Close()
		return nil, fmt.Errorf("server: pin tenant home store: %w", err)
	}
	return &pinnedSnapshot{sealed: sealed, decrypt: h.kv.Decrypt}, nil
}

// Close does nothing: the barrier belongs to the registry.
func (h *homeStorage) Close() error { return nil }

// pinnedSnapshot is a home store's records pinned at a point, still
// encrypted under the tenant's key. Its first read decrypts them into a
// plaintext copy, which every read then serves.
type pinnedSnapshot struct {
	sealed  storage.Storage
	decrypt func(stored []byte) ([]byte, error)

	once  sync.Once
	plain storage.Storage
	err   error
}

// open decrypts the pinned records once. A record that does not decrypt
// fails every read of the snapshot: it never serves a partial copy.
func (s *pinnedSnapshot) open() (storage.Storage, error) {
	s.once.Do(func() { s.plain, s.err = s.decryptAll() })
	return s.plain, s.err
}

func (s *pinnedSnapshot) decryptAll() (storage.Storage, error) {
	plain := memory.NewStorage()
	it := s.sealed.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		value, err := s.decrypt(it.Value())
		if err != nil {
			err = &seal.GetError{Key: string(it.Key()), Err: err}
		} else {
			err = plain.Set(it.Key(), value)
		}
		if err != nil {
			_ = plain.Close()
			return nil, err
		}
	}
	if err := it.Error(); err != nil {
		_ = plain.Close()
		return nil, err
	}
	return plain, nil
}

func (s *pinnedSnapshot) Get(key []byte) ([]byte, error) {
	plain, err := s.open()
	if err != nil {
		return nil, err
	}
	return plain.Get(key)
}

func (s *pinnedSnapshot) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	plain, err := s.open()
	if err != nil {
		return &errIterator{err: err}
	}
	return plain.NewIterator(opts)
}

// Close drops both copies. A read after it fails with
// storage.ErrStorageClosed.
func (s *pinnedSnapshot) Close() error {
	s.once.Do(func() { s.err = storage.ErrStorageClosed })
	errs := []error{s.sealed.Close()}
	if s.plain != nil {
		errs = append(errs, s.plain.Close())
	}
	return errors.Join(errs...)
}

// homeBatch stages a restore's writes and commits them as one atomic
// barrier write, so a unit whose other part fails leaves none of them. The
// last operation staged on a key wins, and the batch reads its own writes.
type homeBatch struct {
	store  *homeStorage
	staged map[string]kvstore.KV
}

func (b *homeBatch) Get(key []byte) ([]byte, error) {
	if op, ok := b.staged[string(key)]; ok {
		if op.Delete {
			return nil, nil
		}
		return append([]byte{}, op.Value...), nil
	}
	return b.store.Get(key)
}

// NewIterator iterates over the store as this batch would leave it.
func (b *homeBatch) NewIterator(opts *storage.IteratorOptions) storage.Iterator {
	mem, err := b.store.view()
	if err != nil {
		return &errIterator{err: err}
	}
	defer func() { _ = mem.Close() }()
	for key, op := range b.staged {
		if op.Delete {
			err = mem.Delete([]byte(key))
		} else {
			err = mem.Set([]byte(key), op.Value)
		}
		if err != nil {
			return &errIterator{err: err}
		}
	}
	return mem.NewIterator(opts)
}

func (b *homeBatch) Set(key, value []byte) error {
	if err := b.store.checkWrite(key); err != nil {
		return err
	}
	b.staged[string(key)] = kvstore.KV{Key: string(key), Value: append([]byte{}, value...)}
	return nil
}

func (b *homeBatch) Delete(key []byte) error {
	if err := b.store.checkWrite(key); err != nil {
		return err
	}
	b.stageDelete(string(key))
	return nil
}

func (b *homeBatch) stageDelete(key string) {
	b.staged[key] = kvstore.KV{Key: key, Delete: true}
}

// DeleteRange stages the delete of every data key in [start, end) that the
// store holds now or this batch has set. A key another writer adds to the
// range before Commit is not deleted.
func (b *homeBatch) DeleteRange(start, end []byte) error {
	if err := storage.ValidateRange(start, end); err != nil {
		return err
	}
	keys, err := b.store.keysIn(start, end)
	if err != nil {
		return err
	}
	for _, key := range keys {
		b.stageDelete(string(key))
	}
	for key := range b.staged {
		if inKeyRange(key, start, end) {
			b.stageDelete(key)
		}
	}
	return nil
}

// Commit writes the batch's deletes and puts as one barrier write, so a
// crash leaves all of them or none. A failed commit keeps the batch staged.
func (b *homeBatch) Commit() error {
	if len(b.staged) == 0 {
		return nil
	}
	ops := make([]kvstore.KV, 0, len(b.staged))
	for _, op := range b.staged {
		ops = append(ops, op)
	}
	sort.Slice(ops, func(i, j int) bool { return ops[i].Key < ops[j].Key })
	ok, err := b.store.kv.PutAllIfAllUnchanged(context.Background(), nil, ops)
	if err != nil {
		return fmt.Errorf("server: commit tenant home store batch: %w", err)
	}
	if !ok {
		return errHomeBatchConflict
	}
	return b.Rollback()
}

// Rollback drops the staged operations.
func (b *homeBatch) Rollback() error {
	clear(b.staged)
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

// StandaloneTenantHooks returns the TenantUnitHooks of a standalone node that
// reach a tenant's barrier and tenant host. The caller sets the hooks that
// read the tenant catalog (Databases, Records and BootImported).
//
// Home is the tenant's home store, read and written through its barrier.
// Create registers a tenant the node does not hold yet: its volume pool
// assignment, so that its tenant host has a data root, and its barrier,
// initialized under a fresh key that the node's system barrier wraps. Discard
// removes all of that again. A nil hosts is a node that runs no tenant hosts.
//
// The hooks check no permission: the caller authorizes the access to the
// tenant, and its creation or removal, first.
func StandaloneTenantHooks(barriers *seal.BarrierRegistry, hosts *TenantHostRegistry) TenantUnitHooks {
	discard := func(ctx context.Context, tenantID string) error {
		if hosts != nil {
			// Fenced, so that nothing starts the host again while the
			// tenant goes. A host that does not stop keeps its data: no
			// file is removed under an open handle.
			if err := hosts.CloseFenced(tenantID); err != nil {
				return fmt.Errorf("server: close tenant host: %w", err)
			}
		}
		// DestroyTenant drops the records that name the tenant's data only
		// once the data is gone, so a discard that fails can run again.
		if err := barriers.DestroyTenant(ctx, tenantID); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
			return fmt.Errorf("server: destroy tenant barrier: %w", err)
		}
		return nil
	}
	return TenantUnitHooks{
		Home: func(_ context.Context, tenantID string) (storage.Storage, error) {
			tb, err := barriers.GetTenant(tenantID)
			if err != nil {
				return nil, err
			}
			return newHomeStorage(tenantID, tb), nil
		},
		Create: func(ctx context.Context, u service.BackupUnit) error {
			if err := requireSystemManaged(u); err != nil {
				return err
			}
			if err := registerFresh(ctx, barriers, u); err != nil {
				return err
			}
			// The import needs an open barrier, and a fresh one is neither
			// initialized nor unsealed.
			if err := barriers.InitializeTenant(ctx, u.TenantID, seal.Credentials{}); err != nil {
				return errors.Join(
					fmt.Errorf("server: initialize tenant barrier: %w", err),
					discardTenant(ctx, u.TenantID, discard))
			}
			return nil
		},
		Discard: discard,
	}
}

// requireSystemManaged refuses the tenant of u with
// *TenantPostureUnknownError unless its backed-up catalog record names it as
// a tenant with a barrier of its own that the system barrier unseals. Only
// such a barrier can be created here: a self-managed one is initialized under
// its administrator's credentials, which a restore does not hold, and
// creating it any other way would change who can open the tenant's data. A
// unit that carries a barrier keyring is refused as well.
func requireSystemManaged(u service.BackupUnit) error {
	refuse := func(cause error) error {
		return &TenantPostureUnknownError{TenantID: u.TenantID, Err: cause}
	}
	if len(u.Record) == 0 {
		return refuse(nil)
	}
	var info tenant.TenantInfo
	if err := json.Unmarshal(u.Record, &info); err != nil {
		return refuse(fmt.Errorf("decode the record: %w", err))
	}
	if info.ID != u.TenantID {
		return refuse(fmt.Errorf("the record names tenant %q", info.ID))
	}
	switch iso := info.EffectiveIsolationType(); iso {
	case tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
	default:
		return refuse(fmt.Errorf("isolation type %q has no barrier", iso))
	}
	if !info.BarrierAutoUnseal {
		return &TenantPostureUnknownError{TenantID: u.TenantID, SelfManaged: true}
	}
	if len(u.Keyring) > 0 {
		// Created without it, the tenant would lose the recovery its keyring
		// gives its holders, and nothing would say so.
		return fmt.Errorf("restore: tenant %s: %w", u.TenantID, errTenantKeyringNotImported)
	}
	return nil
}

// registerFresh registers the system-managed barrier of the tenant of u. A
// pool location that already holds data, such as a tenant volume that
// outlived the node's data directory, refuses the unit as an occupied target
// before anything is registered, so no discard reaches that data.
func registerFresh(ctx context.Context, barriers *seal.BarrierRegistry, u service.BackupUnit) error {
	_, err := barriers.RegisterFreshBarrierTenant(ctx, u.TenantID, true)
	if err == nil {
		return nil
	}
	err = fmt.Errorf("server: register tenant barrier: %w", err)
	var occupied *seal.TenantLocationOccupiedError
	if errors.As(err, &occupied) {
		return errors.Join(&service.RestoreTargetNotEmptyError{Unit: u.Name()}, err)
	}
	return err
}

// errTenantKeyringNotImported refuses a unit that carries a barrier keyring.
var errTenantKeyringNotImported = errors.New("the backup carries a barrier keyring, which this restore does not import")

// TenantPostureUnknownError refuses to create a restored tenant whose barrier
// posture, that is who may unseal it, the restore cannot reproduce. Its
// backed-up catalog record is missing, does not decode, names another tenant
// or names no barrier, or it names a self-managed barrier (SelfManaged), whose
// administrator's credentials a restore does not hold.
type TenantPostureUnknownError struct {
	TenantID    string
	SelfManaged bool
	// Err is what is wrong with the record; nil when there is no record and
	// when the barrier is self-managed.
	Err error
}

func (e *TenantPostureUnknownError) Error() string {
	msg := "restore: tenant " + e.TenantID + ": "
	if e.SelfManaged {
		msg += "its barrier is self-managed; a restore cannot initialize it without its administrator's credentials"
	} else {
		msg += "no catalog record names its barrier posture"
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the cause.
func (e *TenantPostureUnknownError) Unwrap() error { return e.Err }
