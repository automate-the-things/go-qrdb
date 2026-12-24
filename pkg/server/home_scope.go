// Copyright 2025 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// A barrier-isolated tenant's distributed locks (the lock record, its lease
// and the lease's owner record) and named sequences live in the tenant's home
// store, under the same "<tenant>/<db>/" namespace its other records have in
// the shared store. The counters a table or a collection owns stay with that
// table or collection: TRUNCATE and DROP TABLE change them in one transaction
// with the table's definition, which no two stores can share.

// localLockWait bounds how long one blocking Lock holds a standalone home
// open. A seal and an encryption migration wait for the operations running on
// the home, so a waiter gives the home back and takes it again.
const localLockWait = time.Second

// localHomeOpener returns the opener of the node's standalone homes, or nil
// when the node has none.
func (r *TenantHostRegistry) localHomeOpener() homestorage.Opener {
	if r == nil {
		return nil
	}
	r.localHomesMu.Lock()
	defer r.localHomesMu.Unlock()
	opener, ok := r.localHomes.(homestorage.Opener)
	if !ok {
		return nil
	}
	return opener
}

// localHomeOpener returns the opener of the node's standalone homes, attached
// to the holder or to the registry it holds, or nil when the node has none.
func (h *TenantHostRegistryHolder) localHomeOpener() homestorage.Opener {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	opener, ok := h.localHomes.(homestorage.Opener)
	h.mu.Unlock()
	if ok {
		return opener
	}
	return h.Load().localHomeOpener()
}

// localHomeSource is what a node's standalone homes are attached to. A node
// without tenant isolation has a holder and no registry in it.
type localHomeSource interface {
	tenant.HomeAdmission
	localHomeOpener() homestorage.Opener
}

// Compile-time interface checks.
var (
	_ localHomeSource = (*TenantHostRegistry)(nil)
	_ localHomeSource = (*TenantHostRegistryHolder)(nil)
)

// homesAttachedTo returns homes, or hosts when homes is nil.
func homesAttachedTo(homes *TenantHostRegistryHolder, hosts *TenantHostRegistry) localHomeSource {
	if homes != nil {
		return homes
	}
	return hosts
}

// openLocalHome opens tenantID's standalone home for one operation, admitted
// against the tenant's encryption migration, until release runs.
func openLocalHome(ctx context.Context, homes localHomeSource, opener homestorage.Opener, tenantID string) (*homestorage.Services, func(), error) {
	done, err := homes.AdmitHome(tenantID)
	if err != nil {
		return nil, nil, err
	}
	svcs, release, err := opener.OpenHomeServices(ctx, tenantID)
	if err != nil {
		done()
		return nil, nil, err
	}
	return svcs, func() { release(); done() }, nil
}

// databaseHome is one database's scope in its tenant's home store.
type databaseHome struct {
	tenantID string
	db       string
	fence    databaseFence
	// lockWait bounds one blocking Lock's hold on the home; zero is no bound.
	lockWait time.Duration
	// open returns the home's un-namespaced engines for one operation.
	open func(ctx context.Context) (*DatabaseServices, func(), error)
	// wrap applies the tenant's quota to the namespaced view.
	wrap func(*DatabaseServices) *DatabaseServices
}

// homeOf returns (tenantID, db)'s scope in the tenant's home store, or nil
// when its locks and sequences stay with its data: the system tenant, and a
// tenant that is not barrier-isolated. A home that cannot be reached, or that
// this node does not serve, is not nil: its operations fail rather than fall
// back to the shared store, where a second holder could take a lock already
// held in the home.
func (r *restServiceRegistry) homeOf(tenantID, db string, info *tenant.TenantInfo, fence databaseFence) *databaseHome {
	if info == nil || tenantID == r.systemTenant || info.EffectiveIsolationType() != tenant.IsolationBarrier {
		return nil
	}
	h := &databaseHome{
		tenantID: tenantID,
		db:       db,
		fence:    fence,
		wrap:     func(s *DatabaseServices) *DatabaseServices { return r.applyQuota(s, tenantID, info) },
	}
	homes := homesAttachedTo(r.tenantHomes, r.tenantHosts)
	if opener := homes.localHomeOpener(); opener != nil {
		h.lockWait = localLockWait
		h.open = func(ctx context.Context) (*DatabaseServices, func(), error) {
			svcs, release, err := openLocalHome(ctx, homes, opener, tenantID)
			if err != nil {
				return nil, nil, err
			}
			return &DatabaseServices{
				KV: svcs.KV, MVCC: svcs.MVCC, Transaction: svcs.Transaction, Lease: svcs.Lease, Watch: svcs.Watch,
			}, release, nil
		}
		return h
	}
	if r.raftBackend == nil {
		h.open = func(context.Context) (*DatabaseServices, func(), error) {
			return nil, nil, &tenant.TenantHomeUnavailableError{TenantID: tenantID, Err: tenant.ErrTenantHomeNotAttached}
		}
		return h
	}
	h.open = func(ctx context.Context) (*DatabaseServices, func(), error) {
		svcs, err := openRaftHome(ctx, r.raftBackend, tenantID)
		return svcs, func() {}, err
	}
	return h
}

// errHomeJoining is why a home whose replica on this node is joining its
// group is unavailable.
var errHomeJoining = errors.New("server: the tenant's home replica on this node is still catching up")

// openRaftHome returns the engines of tenantID's home group. A replica that
// joins the group serves nothing until its first snapshot is applied: its
// store is still empty, so a held lock would read as free. It is refused, and
// so is a node that knows no home group for the tenant.
func openRaftHome(ctx context.Context, homes homeFenceSource, tenantID string) (*DatabaseServices, error) {
	svcs, err := homes.Services(ctx, tenantID, database.TenantHomeName)
	if errors.Is(err, ErrRaftDatabaseUnknown) {
		return nil, &tenant.TenantHomeUnavailableError{TenantID: tenantID, Err: err}
	}
	if err != nil {
		return nil, err
	}
	if homes.IsShardJoining(svcs.ShardID) {
		return nil, &tenant.TenantHomeUnavailableError{TenantID: tenantID, Err: errHomeJoining}
	}
	return svcs, nil
}

// homeDataProbe is the isolation-change probe: service.TenantDataProbe over
// the tenant's data, and then the locks and sequences in the tenant's home,
// which that probe does not read.
type homeDataProbe struct {
	data *service.TenantDataProbe
	reg  service.TenantDataResolver
}

// newHomeDataProbe creates the probe over the transports' registry.
func newHomeDataProbe(reg service.TenantDataResolver) homeDataProbe {
	return homeDataProbe{data: service.NewTenantDataProbe(reg), reg: reg}
}

// TenantHasData reports whether tenantID holds any stored data. A home that
// cannot be read is an error, so the isolation change is refused.
func (p homeDataProbe) TenantHasData(ctx context.Context, tenantID string) (bool, error) {
	has, err := p.data.TenantHasData(ctx, tenantID)
	reg, ok := p.reg.(*restServiceRegistry)
	if has || err != nil || !ok {
		return has, err
	}
	svcs, err := reg.resolve(tenantID, "")
	if err != nil || svcs.home == nil {
		return false, err
	}
	home, release, err := svcs.home.open(ctx)
	if errors.Is(err, ErrRaftDatabaseUnknown) {
		return false, nil // no home group was ever placed
	}
	if err != nil {
		return false, err
	}
	defer release()
	keys, err := home.KV.ListAll(ctx, tenantID+"/")
	if err != nil {
		return false, err
	}
	for _, key := range keys {
		// "<tenant>/<database>/<key>": every database of the tenant counts.
		_, rest, _ := strings.Cut(strings.TrimPrefix(key, tenantID+"/"), "/")
		if strings.HasPrefix(rest, "__sys:lock/") || strings.HasPrefix(rest, "__seq:") {
			return true, nil
		}
	}
	return false, nil
}

// do runs op over the database's namespaced view of the home. A write refused
// because the home holds no fence marker for the database -- one created
// before its locks and sequences lived here -- writes the marker of the
// database's incarnation and runs op once more. That second run is decided by
// the marker the home then holds, whoever wrote it: another first write of
// this incarnation admits it, and a tombstone or a successor's marker refuses
// it. A drop leaves its tombstone even where no marker was, so a dropped
// database is never marked live again.
func (h *databaseHome) do(ctx context.Context, op func(*DatabaseServices) error) error {
	base, release, err := h.open(ctx)
	if err != nil {
		return err
	}
	defer release()
	prefix := tenant.ComposeNamespace(h.tenantID, h.db)
	view := h.fence.apply(&DatabaseServices{
		KV: base.KV, MVCC: base.MVCC, Transaction: base.Transaction, Lease: base.Lease,
	}, prefix, true)
	view.Watch = newNamespacedWatchService(base.Watch, prefix)
	nameView(view, h.db)
	view = h.wrap(view)

	err = op(view)
	var dropping *database.DroppingError
	incarnation := h.fence.binding.Incarnation
	if incarnation == "" || !errors.As(err, &dropping) {
		return err
	}
	if _, merr := base.KV.PutIfAbsent(ctx, service.DropFenceKey(h.tenantID, h.db), []byte(incarnation)); merr != nil {
		return errors.Join(err, merr)
	}
	return op(view)
}

// homeLocks serves a database's distributed locks from its tenant's home, and
// the writer locks of its SQLite files from data, the store holding the pages:
// a page commit compares the lock record in its own transaction. data is nil
// when that store has no engine for locks.
type homeLocks struct {
	home *databaseHome
	data service.LockServicer
}

// Compile-time interface check.
var _ service.LockServicer = homeLocks{}

// isSQLiteWriterLock reports whether key is the writer lock of a SQLite file.
func isSQLiteWriterLock(key string) bool {
	file, ok := strings.CutPrefix(key, "sqlite/")
	if !ok {
		return false
	}
	if file, ok = strings.CutSuffix(file, "/writer"); !ok {
		return false
	}
	want, err := sqlitevfs.WriterLockKey(file)
	return err == nil && want == key
}

// onHeldLock is onLock for the operations that answer a lock: a lease ID in
// the home is tagged as the home's.
func onHeldLock(ctx context.Context, l homeLocks, key string, op func(service.LockServicer) (*lock.Lock, error)) (*lock.Lock, error) {
	held, err := onLock(ctx, l, key, op)
	if isSQLiteWriterLock(key) {
		return held, err
	}
	return tagLock(held), err
}

// onLock runs op over the lock service of the store that holds the lock key.
func onLock[T any](ctx context.Context, l homeLocks, key string, op func(service.LockServicer) (T, error)) (T, error) {
	if !isSQLiteWriterLock(key) {
		return lockCall(ctx, l.home, op)
	}
	if l.data == nil {
		var none T
		return none, notImplemented("lock", "")
	}
	return op(l.data)
}

// lockCall runs op over a lock service built on the home's engines.
func lockCall[T any](ctx context.Context, h *databaseHome, op func(service.LockServicer) (T, error)) (T, error) {
	var out T
	err := h.do(ctx, func(svcs *DatabaseServices) error {
		locks, err := service.NewLockService(svcs.Transaction, svcs.Lease, svcs.Watch, svcs.MVCC, nil)
		if err != nil {
			return err
		}
		out, err = op(locks)
		return err
	})
	return out, err
}

// homeLeaseTag marks the ID of a lease the home's lessor granted. The home
// and the store holding the data number their leases separately, so without it
// a lock's lease and one the lease service granted could have one ID. The tag
// is far above any ID a lessor allocates, and a tagged ID is still exact in a
// JSON number.
const homeLeaseTag int64 = 1 << 52

// tagLock returns held with its lease ID tagged as the home's.
func tagLock(held *lock.Lock) *lock.Lock {
	if held == nil || held.LeaseID == 0 {
		return held
	}
	out := *held
	out.LeaseID += homeLeaseTag
	return &out
}

// tagLease returns l with its ID tagged as the home's.
func tagLease(l *lease.Lease) *lease.Lease {
	if l == nil {
		return nil
	}
	out := *l
	out.ID += homeLeaseTag
	return &out
}

// tagLeaseErr returns err naming the home's lease by its tagged ID.
func tagLeaseErr(err error) error {
	var missing *service.LeaseNotFoundError
	if errors.As(err, &missing) {
		return &service.LeaseNotFoundError{LeaseID: missing.LeaseID + homeLeaseTag}
	}
	var stale *service.LeaseTTLNotLeaderError
	if errors.As(err, &stale) {
		return &service.LeaseTTLNotLeaderError{NotLeaderError: stale.NotLeaderError, Lease: tagLease(stale.Lease)}
	}
	return err
}

// homeLeases serves a database's leases: those its locks hold in the tenant's
// home, which carry homeLeaseTag, and every other from data, the store holding
// the keys the leases are attached to.
type homeLeases struct {
	home *databaseHome
	data service.LeaseServicer
}

// Compile-time interface check.
var _ service.LeaseServicer = homeLeases{}

// one runs op over the store that holds lease id, with the ID it has there.
func (l homeLeases) one(ctx context.Context, id int64, op func(service.LeaseServicer, int64) (*lease.Lease, error)) (*lease.Lease, error) {
	if id < homeLeaseTag {
		return op(l.data, id)
	}
	var out *lease.Lease
	err := l.home.do(ctx, func(svcs *DatabaseServices) error {
		var err error
		out, err = op(svcs.Lease, id-homeLeaseTag)
		return err
	})
	if err != nil {
		return nil, tagLeaseErr(err)
	}
	return tagLease(out), nil
}

// Grant implements service.LeaseServicer.
func (l homeLeases) Grant(ctx context.Context, ttl int64) (*lease.Lease, error) {
	return l.data.Grant(ctx, ttl)
}

// Revoke implements service.LeaseServicer.
func (l homeLeases) Revoke(ctx context.Context, leaseID int64) error {
	_, err := l.one(ctx, leaseID, func(s service.LeaseServicer, id int64) (*lease.Lease, error) {
		return nil, s.Revoke(ctx, id)
	})
	return err
}

// KeepAlive implements service.LeaseServicer.
func (l homeLeases) KeepAlive(ctx context.Context, leaseID int64) (*lease.Lease, error) {
	return l.one(ctx, leaseID, func(s service.LeaseServicer, id int64) (*lease.Lease, error) {
		return s.KeepAlive(ctx, id)
	})
}

// TimeToLive implements service.LeaseServicer.
func (l homeLeases) TimeToLive(ctx context.Context, leaseID int64) (*lease.Lease, error) {
	return l.one(ctx, leaseID, func(s service.LeaseServicer, id int64) (*lease.Lease, error) {
		return s.TimeToLive(ctx, id)
	})
}

// Leases implements service.LeaseServicer. It lists the leases of both stores.
func (l homeLeases) Leases(ctx context.Context) ([]*lease.Lease, error) {
	out, err := l.data.Leases(ctx)
	if err != nil {
		return nil, err
	}
	var held []*lease.Lease
	err = l.home.do(ctx, func(svcs *DatabaseServices) error {
		var err error
		held, err = svcs.Lease.Leases(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	for _, h := range held {
		out = append(out, tagLease(h))
	}
	return out, nil
}

// Lock implements service.LockServicer. It waits in rounds of the home's
// lockWait, giving the home back between them.
func (l homeLocks) Lock(ctx context.Context, key, holderID string, ttl time.Duration, reentrant bool) (*lock.Lock, error) {
	if isSQLiteWriterLock(key) {
		return onLock(ctx, l, key, func(s service.LockServicer) (*lock.Lock, error) {
			return s.Lock(ctx, key, holderID, ttl, reentrant)
		})
	}
	for {
		round, cancel := ctx, context.CancelFunc(func() {})
		if l.home.lockWait > 0 {
			round, cancel = context.WithTimeout(ctx, l.home.lockWait)
		}
		held, err := lockCall(round, l.home, func(s service.LockServicer) (*lock.Lock, error) {
			return s.Lock(round, key, holderID, ttl, reentrant)
		})
		expired := round.Err() != nil && ctx.Err() == nil
		cancel()
		if err == nil || !expired {
			return tagLock(held), err
		}
	}
}

// TryLock implements service.LockServicer.
func (l homeLocks) TryLock(ctx context.Context, key, holderID string, ttl time.Duration, reentrant bool) (*lock.Lock, error) {
	return onHeldLock(ctx, l, key, func(s service.LockServicer) (*lock.Lock, error) {
		return s.TryLock(ctx, key, holderID, ttl, reentrant)
	})
}

// Unlock implements service.LockServicer.
func (l homeLocks) Unlock(ctx context.Context, key string, fencingToken int64) error {
	_, err := onLock(ctx, l, key, func(s service.LockServicer) (struct{}, error) {
		return struct{}{}, s.Unlock(ctx, key, fencingToken)
	})
	return err
}

// Extend implements service.LockServicer.
func (l homeLocks) Extend(ctx context.Context, key string, fencingToken int64) (*lock.Lock, error) {
	return onHeldLock(ctx, l, key, func(s service.LockServicer) (*lock.Lock, error) {
		return s.Extend(ctx, key, fencingToken)
	})
}

// Status implements service.LockServicer.
func (l homeLocks) Status(ctx context.Context, key string) (*lock.Lock, error) {
	return onHeldLock(ctx, l, key, func(s service.LockServicer) (*lock.Lock, error) {
		return s.Status(ctx, key)
	})
}

// List implements service.LockServicer. It lists the locks of both stores.
func (l homeLocks) List(ctx context.Context, prefix string) ([]*lock.Lock, error) {
	held, err := lockCall(ctx, l.home, func(s service.LockServicer) ([]*lock.Lock, error) {
		return s.List(ctx, prefix)
	})
	for i := range held {
		held[i] = tagLock(held[i])
	}
	if err != nil || l.data == nil {
		return held, err
	}
	stored, err := l.data.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	for _, writer := range stored {
		if isSQLiteWriterLock(writer.Key) {
			held = append(held, writer)
		}
	}
	return held, nil
}

// homeSequences serves a database's named sequences from its tenant's home,
// and the counters its tables own from data, the store holding the tables.
type homeSequences struct {
	home *databaseHome
	data service.SequenceServicer
}

// Compile-time interface check.
var _ service.SequenceServicer = homeSequences{}

// call runs op over the store that holds the sequence name.
func (q homeSequences) call(ctx context.Context, name string, op func(service.SequenceServicer) error) error {
	if !strings.HasPrefix(name, service.UserSequenceName("")) {
		return op(q.data)
	}
	return q.home.do(ctx, func(svcs *DatabaseServices) error {
		return op(service.NewSequenceService(svcs.MVCC, svcs.Transaction))
	})
}

// Allocate implements service.SequenceServicer.
func (q homeSequences) Allocate(ctx context.Context, db, name string, n uint64) (first, epoch uint64, err error) {
	err = q.call(ctx, name, func(s service.SequenceServicer) error {
		var err error
		first, epoch, err = s.Allocate(ctx, db, name, n)
		return err
	})
	return first, epoch, err
}

// Peek implements service.SequenceServicer.
func (q homeSequences) Peek(ctx context.Context, db, name string) (value uint64, err error) {
	err = q.call(ctx, name, func(s service.SequenceServicer) error {
		var err error
		value, err = s.Peek(ctx, db, name)
		return err
	})
	return value, err
}

// Epoch implements service.SequenceServicer.
func (q homeSequences) Epoch(ctx context.Context, db, name string) (epoch uint64, err error) {
	err = q.call(ctx, name, func(s service.SequenceServicer) error {
		var err error
		epoch, err = s.Epoch(ctx, db, name)
		return err
	})
	return epoch, err
}

// Advance implements service.SequenceServicer.
func (q homeSequences) Advance(ctx context.Context, db, name string, atLeast uint64) error {
	return q.call(ctx, name, func(s service.SequenceServicer) error { return s.Advance(ctx, db, name, atLeast) })
}

// Reset implements service.SequenceServicer.
func (q homeSequences) Reset(ctx context.Context, db, name string) error {
	return q.call(ctx, name, func(s service.SequenceServicer) error { return s.Reset(ctx, db, name) })
}

// Delete implements service.SequenceServicer.
func (q homeSequences) Delete(ctx context.Context, db, name string) error {
	return q.call(ctx, name, func(s service.SequenceServicer) error { return s.Delete(ctx, db, name) })
}

// sequences returns the sequence service of the database svcs serves.
func (s *DatabaseServices) sequences() service.SequenceServicer {
	data := service.NewSequenceService(s.MVCC, s.Transaction)
	if s.home == nil {
		return data
	}
	return homeSequences{home: s.home, data: data}
}

// localHomeKV is a standalone home's store as DROP DATABASE fences and
// reclaims it: each call opens the home for that call alone.
type localHomeKV struct {
	homes    localHomeSource
	opener   homestorage.Opener
	tenantID string
}

// Compile-time interface check.
var _ service.ReclaimKV = localHomeKV{}

// homeKVCall runs op over the home's KV engine.
func homeKVCall[T any](ctx context.Context, h localHomeKV, op func(service.KVServicer) (T, error)) (T, error) {
	svcs, release, err := openLocalHome(ctx, h.homes, h.opener, h.tenantID)
	if err != nil {
		var zero T
		return zero, err
	}
	defer release()
	return op(svcs.KV)
}

// ListAll implements service.ReclaimKV.
func (h localHomeKV) ListAll(ctx context.Context, prefix string) ([]string, error) {
	return homeKVCall(ctx, h, func(kv service.KVServicer) ([]string, error) { return kv.ListAll(ctx, prefix) })
}

// Delete implements service.ReclaimKV.
func (h localHomeKV) Delete(ctx context.Context, key string) error {
	_, err := homeKVCall(ctx, h, func(kv service.KVServicer) (struct{}, error) { return struct{}{}, kv.Delete(ctx, key) })
	return err
}

// Put implements service.ReclaimKV.
func (h localHomeKV) Put(ctx context.Context, key string, value []byte) error {
	_, err := homeKVCall(ctx, h, func(kv service.KVServicer) (struct{}, error) { return struct{}{}, kv.Put(ctx, key, value) })
	return err
}

// Get implements service.ReclaimKV.
func (h localHomeKV) Get(ctx context.Context, key string) ([]byte, error) {
	return homeKVCall(ctx, h, func(kv service.KVServicer) ([]byte, error) { return kv.Get(ctx, key) })
}

// PutIfAbsent implements service.ReclaimKV.
func (h localHomeKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return homeKVCall(ctx, h, func(kv service.KVServicer) (bool, error) { return kv.PutIfAbsent(ctx, key, value) })
}

// CompareAndSwap implements service.ReclaimKV.
func (h localHomeKV) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return homeKVCall(ctx, h, func(kv service.KVServicer) (bool, error) { return kv.CompareAndSwap(ctx, key, expected, next) })
}

// CompareAndDelete implements service.ReclaimKV.
func (h localHomeKV) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return homeKVCall(ctx, h, func(kv service.KVServicer) (bool, error) { return kv.CompareAndDelete(ctx, key, expected) })
}
