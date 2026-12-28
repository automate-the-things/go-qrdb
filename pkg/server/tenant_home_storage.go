package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
// encrypts on write under the tenant's own key, with the tenant's home
// engine beside it on a node that has one (tenantHomeKV).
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

// tenantHomeKV is the homeKV of an isolated tenant on a node with standalone
// homes: the barrier's own logical records as they are, and, beneath the
// tenant.HomeName keyspace, the records of the tenant's home engine
// (tenant.HomeOpener). The barrier itself holds nothing beneath that
// keyspace: a home refuses to open over a barrier that does. Each operation
// opens the home and counts its use of it. It does not pass the home's
// admission, which refuses every other operation while a backup's write
// fence, held by the capture or restore this serves, is closed.
type tenantHomeKV struct {
	homeKV
	tb   *seal.TenantBarrier
	open tenant.HomeOpener
}

// homeKeyspace is the prefix of the home engine's records in the unit.
const homeKeyspace = tenant.HomeName + "/"

// The first byte of a record tenantHomeKV's ScanStored passes on: whether
// the rest is as the barrier stores it or as the home engine returned it.
const (
	storedByBarrier byte = iota
	storedByHome
)

// errHomeRecordUntagged is returned by Decrypt for a record ScanStored did
// not pass on.
var errHomeRecordUntagged = errors.New("server: tenant home record has no known origin")

// errHomeNotListable is returned for a home engine that cannot list every
// record it holds: a unit read from it would be silently partial.
var errHomeNotListable = errors.New("server: tenant home cannot list its internal records")

// scanHome calls fn for every record of s beneath prefix. The store's own
// List and Scan are a caller's enumeration: they leave out the internal
// records a home mostly holds (database catalog, users, roles) and the
// private keys of its CAs, so a store without ScanAll is refused.
func scanHome(ctx context.Context, s tenant.HomeKVStore, prefix string, fn func(key string, value []byte) error) error {
	all, ok := s.(interface {
		ScanAll(ctx context.Context, prefix string, fn func(key string, value []byte) error) error
	})
	if !ok {
		return errHomeNotListable
	}
	return all.ScanAll(ctx, prefix, fn)
}

// homeValue reads key of s; a missing key is seal.ErrSecretNotFound, as the
// barrier answers it.
func homeValue(ctx context.Context, s tenant.HomeKVStore, key string) ([]byte, error) {
	value, err := s.Get(ctx, key)
	if missing := (*service.KeyNotFoundError)(nil); errors.As(err, &missing) || (err == nil && value == nil) {
		return nil, seal.ErrSecretNotFound
	}
	return value, err
}

// home runs fn on the tenant's open home.
func (h *tenantHomeKV) home(ctx context.Context, fn func(tenant.HomeKVStore) error) error {
	store, release, err := h.open.OpenHome(ctx, h.tb)
	if err != nil {
		return err
	}
	if release != nil {
		defer release()
	}
	if store == nil {
		return tenant.ErrHomeStoreUnguarded
	}
	return fn(store)
}

func (h *tenantHomeKV) Get(ctx context.Context, key string) (value []byte, err error) {
	k, ok := strings.CutPrefix(key, homeKeyspace)
	if !ok {
		return h.homeKV.Get(ctx, key)
	}
	err = h.home(ctx, func(s tenant.HomeKVStore) error {
		var gerr error
		value, gerr = homeValue(ctx, s, k)
		return gerr
	})
	return value, err
}

func (h *tenantHomeKV) Put(ctx context.Context, key string, value []byte) error {
	k, ok := strings.CutPrefix(key, homeKeyspace)
	if !ok {
		return h.homeKV.Put(ctx, key, value)
	}
	return h.home(ctx, func(s tenant.HomeKVStore) error { return s.Put(ctx, k, value) })
}

func (h *tenantHomeKV) Delete(ctx context.Context, key string) error {
	k, ok := strings.CutPrefix(key, homeKeyspace)
	if !ok {
		return h.homeKV.Delete(ctx, key)
	}
	return h.home(ctx, func(s tenant.HomeKVStore) error { return s.Delete(ctx, k) })
}

func (h *tenantHomeKV) Exists(ctx context.Context, key string) (found bool, err error) {
	k, ok := strings.CutPrefix(key, homeKeyspace)
	if !ok {
		return h.homeKV.Exists(ctx, key)
	}
	err = h.home(ctx, func(s tenant.HomeKVStore) error {
		var eerr error
		found, eerr = s.Exists(ctx, k)
		return eerr
	})
	return found, err
}

// homePrefix is the part of prefix within the home engine, and whether any
// key beneath prefix can be there.
func homePrefix(prefix string) (string, bool) {
	if k, ok := strings.CutPrefix(prefix, homeKeyspace); ok {
		return k, true
	}
	return "", strings.HasPrefix(homeKeyspace, prefix)
}

func (h *tenantHomeKV) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := h.homeKV.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	in, ok := homePrefix(prefix)
	if !ok {
		return keys, nil
	}
	err = h.home(ctx, func(s tenant.HomeKVStore) error {
		return scanHome(ctx, s, in, func(k string, _ []byte) error {
			keys = append(keys, homeKeyspace+k)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return keys, nil
}

func (h *tenantHomeKV) ScanStored(ctx context.Context, prefix string, fn func(key string, stored []byte) error) error {
	tagged := func(tag byte, value []byte) []byte {
		return append(append(make([]byte, 0, len(value)+1), tag), value...)
	}
	if err := h.homeKV.ScanStored(ctx, prefix, func(key string, stored []byte) error {
		return fn(key, tagged(storedByBarrier, stored))
	}); err != nil {
		return err
	}
	in, ok := homePrefix(prefix)
	if !ok {
		return nil
	}
	return h.home(ctx, func(s tenant.HomeKVStore) error {
		return scanHome(ctx, s, in, func(key string, value []byte) error {
			return fn(homeKeyspace+key, tagged(storedByHome, value))
		})
	})
}

func (h *tenantHomeKV) Decrypt(stored []byte) ([]byte, error) {
	switch {
	case len(stored) > 0 && stored[0] == storedByBarrier:
		return h.homeKV.Decrypt(stored[1:])
	case len(stored) > 0 && stored[0] == storedByHome:
		return bytes.Clone(stored[1:]), nil
	}
	return nil, errHomeRecordUntagged
}

// PutAllIfAllUnchanged writes the records of each store in one atomic write
// of its own, the barrier's first. The two cannot commit together, so when
// the home refuses its write, the barrier's records are put back as they
// were and nothing of the batch stays. Guards are not split: a staged unit
// has none.
func (h *tenantHomeKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if len(guards) > 0 {
		return false, ErrHomeBatchConflict
	}
	var barrier, home, undo []kvstore.KV
	for _, w := range writes {
		k, ok := strings.CutPrefix(w.Key, homeKeyspace)
		if ok {
			w.Key = k
			home = append(home, w)
			continue
		}
		barrier = append(barrier, w)
	}
	if len(home) > 0 {
		for _, w := range barrier {
			prev, err := h.homeKV.Get(ctx, w.Key)
			switch {
			case errors.Is(err, seal.ErrSecretNotFound):
				undo = append(undo, kvstore.KV{Key: w.Key, Delete: true})
			case err != nil:
				return false, err
			default:
				undo = append(undo, kvstore.KV{Key: w.Key, Value: prev})
			}
		}
	}
	if len(barrier) > 0 {
		if ok, err := h.homeKV.PutAllIfAllUnchanged(ctx, nil, barrier); err != nil || !ok {
			return ok, err
		}
	}
	if len(home) == 0 {
		return true, nil
	}
	var applied bool
	err := h.home(ctx, func(s tenant.HomeKVStore) error {
		var werr error
		applied, werr = s.PutAllIfAllUnchanged(ctx, nil, home)
		return werr
	})
	if (err != nil || !applied) && len(undo) > 0 {
		back, uerr := h.homeKV.PutAllIfAllUnchanged(context.WithoutCancel(ctx), nil, undo)
		if uerr == nil && !back {
			uerr = ErrHomeBatchConflict
		}
		err = errors.Join(err, uerr)
	}
	return applied, err
}

// tenantHome returns the logical view of tb's tenant's home: with the
// node's standalone homes attached (SetLocalHomeHolder), the home engine's
// records beneath tenant.HomeName beside the barrier's own.
func (r *TenantHostRegistry) tenantHome(tb *seal.TenantBarrier) homeKV {
	if open, ok := r.localHomeHolder().(tenant.HomeOpener); ok {
		return &tenantHomeKV{homeKV: tb, tb: tb, open: open}
	}
	return tb
}

// localHomeHolder is the holder of the node's standalone homes, nil on a
// node without them.
func (r *TenantHostRegistry) localHomeHolder() LocalHomeHolder {
	if r == nil {
		return nil
	}
	r.localHomesMu.Lock()
	defer r.localHomesMu.Unlock()
	return r.localHomes
}

// newHomeStorage returns the home store of tenantID over its barrier.
func newHomeStorage(tenantID string, kv homeKV) *homeStorage {
	return &homeStorage{kv: kv, reserved: "tenant/" + tenantID + "/"}
}

// view reads the whole logical store, decrypted, into an in-memory copy.
// A capture never calls it under its backup fence: Snapshot pins without
// decrypting.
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

// Snapshot pins the store's point without decrypting it: it copies every
// record as the barrier stores it, still under the tenant's key. A
// standalone capture takes it inside its backup fence, so the fence covers
// only that copy; the snapshot decrypts the copy on its first read, which
// the capture makes once the fence is released (#1777).
func (h *homeStorage) Snapshot() (storage.Snapshot, error) {
	sealed := memory.NewStorage()
	err := h.kv.ScanStored(context.Background(), "", func(key string, stored []byte) error {
		// The barrier's own records under the reserved prefix are stored
		// raw and are no part of the logical store.
		if strings.HasPrefix(key, h.reserved) {
			return nil
		}
		return sealed.Set([]byte(key), bytes.Clone(stored))
	})
	if err != nil {
		_ = sealed.Close()
		return nil, err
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

func (s *pinnedSnapshot) open() (storage.Storage, error) {
	s.once.Do(func() {
		plain := memory.NewStorage()
		it := s.sealed.NewIterator(&storage.IteratorOptions{})
		defer func() { _ = it.Close() }()
		for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
			value, err := s.decrypt(it.Value())
			if err != nil {
				err = &seal.GetError{Key: string(it.Key()), Err: err}
			} else {
				err = plain.Set(bytes.Clone(it.Key()), value)
			}
			if err != nil {
				_ = plain.Close()
				s.err = err
				return
			}
		}
		if err := it.Error(); err != nil {
			_ = plain.Close()
			s.err = err
			return
		}
		s.plain = plain
	})
	return s.plain, s.err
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

// Close drops both copies.
func (s *pinnedSnapshot) Close() error {
	s.once.Do(func() { s.err = storage.ErrStorageClosed })
	errs := []error{s.sealed.Close()}
	if s.plain != nil {
		errs = append(errs, s.plain.Close())
	}
	return errors.Join(errs...)
}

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

// Commit writes the batch's deletes and puts as one barrier write, so a
// crash leaves all of them or none. A key both deleted and set ends set,
// as a delete staged before the put.
func (b *homeBatch) Commit() error {
	if len(b.writes)+len(b.deletes) > 0 {
		set := make(map[string]bool, len(b.writes))
		for _, w := range b.writes {
			set[w.Key] = true
		}
		ops := make([]kvstore.KV, 0, len(b.deletes)+len(b.writes))
		for _, k := range b.deletes {
			if !set[string(k)] {
				ops = append(ops, kvstore.KV{Key: string(k), Delete: true})
			}
		}
		ops = append(ops, b.writes...)
		ok, err := b.store.kv.PutAllIfAllUnchanged(context.Background(), nil, ops)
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
// Home is the tenant's barrier view with its home engine's records; Create
// registers a tenant the target does not hold yet (its barrier, under a
// fresh tenant key wrapped by the
// target's own system barrier, and its volume pool assignment, so the
// tenant host has a data root); Discard closes the tenant host, removes
// the barrier and deletes the data roots Create made. The tenant's backup
// envelope key is resolved by the restore from the backup itself before
// any import, so Create handles no key material.
func StandaloneTenantHooks(barriers *seal.BarrierRegistry, hosts *TenantHostRegistry) TenantUnitHooks {
	discard := func(ctx context.Context, tenantID string) error {
		var errs []error
		if hosts != nil {
			errs = append(errs, hosts.Close(tenantID))
		}
		// The home closes and its files go while the barrier they are
		// encrypted under is still registered, as a tenant's deletion
		// orders it: the retirement refuses a later open over it.
		if homes, ok := hosts.localHomeHolder().(tenant.HomeRetirer); ok {
			errs = append(errs, homes.RetireTenantHome(ctx, tenantID))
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
	}
	return TenantUnitHooks{
		Home: func(_ context.Context, tenantID string) (storage.Storage, error) {
			tb, err := barriers.GetTenant(tenantID)
			if err != nil {
				return nil, err
			}
			return newHomeStorage(tenantID, hosts.tenantHome(tb)), nil
		},
		Create: func(ctx context.Context, u service.BackupUnit) error {
			// The barrier takes the posture the backed-up catalog record
			// names: a self-managed barrier stays self-managed. Without an
			// authenticated record for this tenant the posture cannot be
			// reproduced, so the restore is refused.
			var info tenant.TenantInfo
			if seal.IsRecoveryKeyring(u.Keyring) {
				return importRecoveryKeyring(ctx, barriers, u, discard)
			}
			switch {
			case len(u.Record) == 0 && len(u.Keyring) > 0:
				// A carried keyring is sealed under the tenant's own key:
				// only a self-managed unit carries one, and its
				// authenticated manifest entry names that posture.
			case len(u.Record) == 0 || json.Unmarshal(u.Record, &info) != nil || info.ID != u.TenantID:
				return &TenantPostureUnknownError{TenantID: u.TenantID}
			case info.BarrierAutoUnseal && len(u.Keyring) > 0:
				// A system-managed tenant carries a recovery keyring
				// (above) or nothing, never its sealed root-key blob.
				return &TenantPostureUnknownError{TenantID: u.TenantID}
			}
			if !info.BarrierAutoUnseal {
				// A self-managed barrier initializes under its
				// administrator's credentials, which a restore does not
				// hold: initializing it here would seal the tenant's data
				// under a passphrase the restore chose. Without its
				// carried keyring the restore is refused before anything
				// is provisioned.
				if len(u.Keyring) == 0 {
					return &TenantPostureUnknownError{TenantID: u.TenantID, SelfManaged: true}
				}
				// With it (ruling 1888), the barrier is registered
				// self-managed at a fresh pool assignment and the keyring
				// imported still sealed: only the tenant's own credential
				// unseals it. Never InitializeTenant.
				tb, err := registerFresh(ctx, barriers, u, false)
				if err != nil {
					return err
				}
				if err := tb.Barrier().ImportSealedBlob(ctx, u.Keyring); err != nil {
					return errors.Join(err, discard(ctx, u.TenantID))
				}
				return nil
			}
			if _, err := registerFresh(ctx, barriers, u, true); err != nil {
				return err
			}
			// A fresh registration is neither initialized nor unsealed: the
			// import needs an open barrier, so initialize it under its
			// system-managed strategy now, as tenant creation does, and
			// reverse the registration fully if that fails.
			if err := barriers.InitializeTenant(ctx, u.TenantID, seal.Credentials{}); err != nil {
				return errors.Join(err, discard(ctx, u.TenantID))
			}
			return nil
		},
		Discard: discard,
	}
}

// importRecoveryKeyring registers a system-managed tenant from its carried
// recovery keyring (plan 1777 F18, option (b)): the root key travels sealed
// under the tenant's recovery domain only, so the barrier is registered
// system-managed and imported still sealed, and only a recovery quorum of
// the tenant's holders (OpRecover) opens it. Never InitializeTenant. A
// record that comes with it must name the same tenant, system-managed; a
// self-managed tenant carries its sealed blob, never a recovery keyring.
func importRecoveryKeyring(ctx context.Context, barriers *seal.BarrierRegistry, u service.BackupUnit, discard func(context.Context, string) error) error {
	if len(u.Record) > 0 {
		var info tenant.TenantInfo
		if json.Unmarshal(u.Record, &info) != nil || info.ID != u.TenantID || !info.BarrierAutoUnseal {
			return &TenantPostureUnknownError{TenantID: u.TenantID}
		}
	}
	tb, err := registerFresh(ctx, barriers, u, true)
	if err != nil {
		return err
	}
	if err := tb.Barrier().ImportRecoveryKeyring(ctx, u.Keyring); err != nil {
		return errors.Join(err, discard(ctx, u.TenantID))
	}
	return nil
}

// registerFresh registers the barrier of a tenant a restore recreates
// (seal.BarrierRegistry.RegisterFreshBarrierTenant): a pool location that
// already holds data -- a tenant volume that outlived the node's data
// directory -- refuses the unit as an occupied target before anything is
// registered, so the restore's discard never reaches that data.
func registerFresh(ctx context.Context, barriers *seal.BarrierRegistry, u service.BackupUnit, autoUnseal bool) (*seal.TenantBarrier, error) {
	tb, err := barriers.RegisterFreshBarrierTenant(ctx, u.TenantID, autoUnseal)
	var occupied *seal.TenantLocationOccupiedError
	if errors.As(err, &occupied) {
		return nil, errors.Join(&service.RestoreTargetNotEmptyError{Unit: u.Name()}, err)
	}
	return tb, err
}

// TenantPostureUnknownError refuses to create a restored tenant whose
// barrier posture the restore cannot reproduce: its backed-up catalog
// record is missing, unreadable or names another tenant, or it names a
// self-managed barrier (SelfManaged), whose administrator's credentials a
// restore does not hold.
type TenantPostureUnknownError struct {
	TenantID    string
	SelfManaged bool
}

func (e *TenantPostureUnknownError) Error() string {
	if e.SelfManaged {
		return "restore: tenant " + e.TenantID + ": its barrier is self-managed; a restore cannot initialize it without its administrator's credentials"
	}
	return "restore: tenant " + e.TenantID + ": no catalog record names its barrier posture"
}
