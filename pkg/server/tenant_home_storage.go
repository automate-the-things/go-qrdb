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
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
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
	// The copy is decrypted later, when its records may have left the store:
	// the key epochs they are under stay until then.
	endRead := func() {}
	if sealhook.BeginRead != nil {
		endRead = sealhook.BeginRead(h.kv)
	}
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
		endRead()
		_ = sealed.Close()
		return nil, fmt.Errorf("server: pin tenant home store: %w", err)
	}
	return &pinnedSnapshot{sealed: sealed, decrypt: h.kv.Decrypt, endRead: endRead}, nil
}

// Close does nothing: the barrier belongs to the registry.
func (h *homeStorage) Close() error { return nil }

// pinnedSnapshot is a home store's records pinned at a point, still
// encrypted under the tenant's key. Its first read decrypts them into a
// plaintext copy, which every read then serves.
type pinnedSnapshot struct {
	sealed  storage.Storage
	decrypt func(stored []byte) ([]byte, error)
	// endRead lets the key epochs of the pinned records be retired. once
	// calls it, after the decryption or when the snapshot is closed unread.
	endRead func()

	once  sync.Once
	plain storage.Storage
	err   error
}

// open decrypts the pinned records once. A record that does not decrypt
// fails every read of the snapshot: it never serves a partial copy.
func (s *pinnedSnapshot) open() (storage.Storage, error) {
	s.once.Do(func() {
		defer s.endRead()
		s.plain, s.err = s.decryptAll()
	})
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
	s.once.Do(func() {
		s.endRead()
		s.err = storage.ErrStorageClosed
	})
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
