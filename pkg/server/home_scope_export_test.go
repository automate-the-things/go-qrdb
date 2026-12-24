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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The home-scope test is in package server_test, because the standalone home
// comes from pkg/server/lifecycle, which imports this package. These hand it
// the package-internal fixtures it needs.

// HomeScope is a registry serving one barrier tenant whose locks and
// sequences are in its home.
type HomeScope struct {
	reg *restServiceRegistry
}

// NewHomeScope builds the registry over the shared set svcs, with the given
// home sources.
func NewHomeScope(svcs *DatabaseServices, barriers *seal.BarrierRegistry, hosts *TenantHostRegistry, raft *RaftBackendFactory) *HomeScope {
	dbs := NewDatabaseServiceRegistry("default")
	dbs.Register("default", svcs)
	dbs.Register(lockTestDB, svcs)
	return &HomeScope{reg: newRESTRegistry(dbs, barriers, "system",
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationBarrier}),
		withTenantHostRegistry(hosts), withRaftBackendFactory(raft))}
}

// NewHomeScopeOfHolder is NewHomeScope on a node with no tenant-host registry,
// whose homes are attached to holder.
func NewHomeScopeOfHolder(svcs *DatabaseServices, barriers *seal.BarrierRegistry, holder *TenantHostRegistryHolder) *HomeScope {
	h := NewHomeScope(svcs, barriers, nil, nil)
	withTenantHomes(holder)(h.reg)
	return h
}

// Lock returns the lock service of (tenantID, db).
func (h *HomeScope) Lock(tenantID, db string) (service.LockServicer, error) {
	return h.reg.LockService(tenantID, db)
}

// Sequence returns the sequence service of (tenantID, db).
func (h *HomeScope) Sequence(tenantID, db string) (service.SequenceServicer, error) {
	return h.reg.SequenceService(tenantID, db)
}

// Lease returns the lease service of (tenantID, db).
func (h *HomeScope) Lease(tenantID, db string) (service.LeaseServicer, error) {
	return h.reg.LeaseService(tenantID, db)
}

// MVCC returns the MVCC service of (tenantID, db).
func (h *HomeScope) MVCC(tenantID, db string) (service.MVCCKVServicer, error) {
	return h.reg.MVCCService(tenantID, db)
}

// Incarnation returns the lock and sequence services of incarnation of
// (tenantID, db), as a handle resolved while it was live holds them.
func (h *HomeScope) Incarnation(t *testing.T, tenantID, db, incarnation string) (service.LockServicer, service.SequenceServicer) {
	t.Helper()
	fence, err := newDatabaseFence(tenantID, db, incarnation, nil)
	if err != nil {
		t.Fatalf("newDatabaseFence: %v", err)
	}
	home := h.reg.homeOf(tenantID, db, &tenant.TenantInfo{ID: tenantID, IsolationType: tenant.IsolationBarrier}, fence)
	if home == nil {
		t.Fatal("homeOf = nil, want the tenant's home")
	}
	return homeLocks{home: home}, homeSequences{home: home}
}

// MarkerRace is what another writer does to a database's marker in the home
// between a refused first write and the marker that write puts.
type MarkerRace struct {
	// Won is the marker the other writer left there first.
	Won string
	// Err fails the write of the marker.
	Err error
}

// IncarnationInRace is Incarnation over a home where race happens.
func (h *HomeScope) IncarnationInRace(t *testing.T, tenantID, db, incarnation string, race MarkerRace) (service.LockServicer, service.SequenceServicer) {
	t.Helper()
	locks, seqs := h.Incarnation(t, tenantID, db, incarnation)
	home := locks.(homeLocks).home
	open := home.open
	home.open = func(ctx context.Context) (*DatabaseServices, func(), error) {
		svcs, release, err := open(ctx)
		if err != nil {
			return nil, nil, err
		}
		raced := *svcs
		raced.KV = racedMarkerKV{KVServicer: svcs.KV, race: race}
		return &raced, release, nil
	}
	return locks, seqs
}

type racedMarkerKV struct {
	service.KVServicer
	race MarkerRace
}

func (k racedMarkerKV) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if k.race.Err != nil {
		return false, k.race.Err
	}
	if _, err := k.KVServicer.PutIfAbsent(ctx, key, []byte(k.race.Won)); err != nil {
		return false, err
	}
	return k.KVServicer.PutIfAbsent(ctx, key, value)
}

// CommitAndRestoreSQLite commits a SQLite file of tenantID twice under its
// writer lock and restores the first commit, as `qrdb sqlite` does: each
// compares the writer lock's record in the transaction that writes the pages.
func (h *HomeScope) CommitAndRestoreSQLite(t *testing.T, tenantID string) {
	t.Helper()
	w := newWiringStore(t, h.reg, tenantID, "writer-1")
	first := w.commitPages(t, 0x11, 0x22)
	w.commitPages(t, 0x33, 0x44)
	w.assertPages(t, 0x33, 0x44)

	key, err := sqlitevfs.WriterLockKey(wiringDB)
	if err != nil {
		t.Fatal(err)
	}
	locks := lockSvcFor(t, h.reg, tenantID)
	held, err := locks.Lock(t.Context(), key, "writer-2", lockTTL, false)
	if err != nil {
		t.Fatalf("Lock(%s): %v", key, err)
	}
	listed, err := locks.List(t.Context(), "sqlite/")
	if err != nil || len(listed) != 1 || listed[0].Key != key {
		t.Fatalf("List under a held writer lock = %v, %v, want %s", listed, err, key)
	}
	res, err := restoreScope(t, h.reg, tenantID, "sqlite/", first, false)
	if err != nil || res.Conflicted == 0 || res.Applied != 0 {
		t.Fatalf("restore under a held writer lock = %+v, %v, want a conflict", res, err)
	}
	if err := locks.Unlock(t.Context(), key, held.FencingToken); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
	res, err = restoreScope(t, h.reg, tenantID, "sqlite/", first, false)
	if err != nil || res.Conflicted != 0 || res.Applied == 0 {
		t.Fatalf("restore = %+v, %v, want it applied", res, err)
	}
	newWiringStore(t, h.reg, tenantID, "writer-3").assertPages(t, 0x11, 0x22)
}

// HasData reports what the isolation-change probe answers for tenantID.
func (h *HomeScope) HasData(ctx context.Context, tenantID string) (bool, error) {
	return newHomeDataProbe(h.reg).TenantHasData(ctx, tenantID)
}

// RefuseHome makes every open of tenantID's home fail as it does while the
// tenant's encryption migration runs, and returns the error it fails with. A
// Raft home already open keeps serving, so it is called before the first use.
func (h *HomeScope) RefuseHome(tenantID string) error {
	if h.reg.raftBackend != nil {
		h.reg.raftBackend.migrating.Store(tenantID, struct{}{})
		return ErrShardMigrationInProgress
	}
	h.reg.tenantHosts.migrating.Store(tenantID, struct{}{})
	return ErrTenantMigrationInProgress
}

// ReclaimStore returns the store DROP DATABASE fences and reclaims
// (tenantID, db)'s locks and named sequences in.
func (h *HomeScope) ReclaimStore(ctx context.Context, tenantID, db string) (service.ReclaimKV, bool, error) {
	store, ok, err := h.resolver().LogFenceTarget(ctx, tenantID, db, "inc-1")
	return store.KV, ok, err
}

// RevokeLeases revokes the leases of (tenantID, db)'s locks in the home as a
// drop does, under a guard on the marker holding value.
func (h *HomeScope) RevokeLeases(t *testing.T, tenantID, db, value string) error {
	t.Helper()
	guard, err := service.DropFenceGuard(tenantID, db, value)
	if err != nil {
		t.Fatalf("DropFenceGuard: %v", err)
	}
	return h.resolver().RevokeHomeLeases(service.WithWriteGuard(t.Context(), guard), tenantID, db)
}

// Reclaimer returns the DROP DATABASE reclaim service over the shared store.
func (h *HomeScope) Reclaimer(svcs *DatabaseServices) *service.KeyspaceReclaimService {
	s := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: svcs.KV, Index: svcs.Index})
	s.SetStoreResolver(h.resolver())
	return s
}

// FaultyHomeReclaimer is Reclaimer over a home whose store can be made to
// refuse deletes or lease revocations, or not to resolve at all.
func (h *HomeScope) FaultyHomeReclaimer(svcs *DatabaseServices, fault *HomeFault) *service.KeyspaceReclaimService {
	s := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: svcs.KV, Index: svcs.Index})
	s.SetStoreResolver(faultyHomeResolver{storeResolver: h.resolver(), fault: fault})
	return s
}

// HomeFault is what fails in a home while a database is dropped; a nil error
// fails nothing.
type HomeFault struct {
	Delete, LocksInHome, Revoke error
}

type faultyHomeResolver struct {
	*storeResolver
	fault *HomeFault
}

func (r faultyHomeResolver) LogFenceTarget(ctx context.Context, tenantID, db, incarnation string) (service.FenceStore, bool, error) {
	store, ok, err := r.storeResolver.LogFenceTarget(ctx, tenantID, db, incarnation)
	if store.KV != nil {
		store.KV = faultyHomeKV{ReclaimKV: store.KV, fault: r.fault}
	}
	return store, ok, err
}

func (r faultyHomeResolver) LocksInHome(ctx context.Context, tenantID, db string) (bool, error) {
	if r.fault.LocksInHome != nil {
		return false, r.fault.LocksInHome
	}
	return r.storeResolver.LocksInHome(ctx, tenantID, db)
}

func (r faultyHomeResolver) RevokeHomeLeases(ctx context.Context, tenantID, db string) error {
	if r.fault.Revoke != nil {
		return r.fault.Revoke
	}
	return r.storeResolver.RevokeHomeLeases(ctx, tenantID, db)
}

type faultyHomeKV struct {
	service.ReclaimKV
	fault *HomeFault
}

func (k faultyHomeKV) Delete(ctx context.Context, key string) error {
	if k.fault.Delete != nil {
		return k.fault.Delete
	}
	return k.ReclaimKV.Delete(ctx, key)
}

// resolver returns DROP DATABASE's store resolver over the home sources.
func (h *HomeScope) resolver() *storeResolver {
	resolver := &storeResolver{
		tenantSvc:    h.reg.tenantSvc,
		systemTenant: h.reg.systemTenant,
		localHomes:   homesAttachedTo(h.reg.tenantHomes, h.reg.tenantHosts),
	}
	if h.reg.raftBackend != nil {
		resolver.barrier = h.reg.raftBackend
	}
	return resolver
}

// NewHomeScopeJoiningRaft is NewHomeScopeRaft on a node whose replica of the
// home group joins it late: it is started and has no snapshot yet.
func NewHomeScopeJoiningRaft(t *testing.T, barriers *seal.BarrierRegistry, tenantID string) *RaftBackendFactory {
	t.Helper()
	host, _ := newSharedTestHost(t)
	store := newPlacementStore(t)
	if err := store.Put(t.Context(), &placement.Placement{
		TenantID: tenantID, Database: database.TenantHomeName, ShardID: 2511, RF: 1, LeaderReplicaID: sharedHostReplicaID,
		Replicas: []placement.Replica{{
			ReplicaID: sharedHostReplicaID, NodeID: sharedHostRaftAddr, RaftAddr: sharedHostRaftAddr,
			State: placement.ReplicaStateObserver,
		}},
	}); err != nil {
		t.Fatalf("placement Put: %v", err)
	}
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, barriers, newFakeRaftInfoSource(),
		volTestLogger(), WithPlacementInfoSource(store, sharedHostRaftAddr, barriers.LocalTenantDataRoot))
	t.Cleanup(func() { _ = f.CloseAll() })
	return f
}

// ErrHomeJoining is why a joining replica's home is refused.
var ErrHomeJoining = errHomeJoining

// A home is refused while its replica joins the group, and served once the
// replica has caught up.
func TestOpenRaftHome_ServedOnceJoined(t *testing.T) {
	home := &stubBarrierFence{kv: newMockKVService(), joining: true}
	var unavailable *tenant.TenantHomeUnavailableError
	if svcs, err := openRaftHome(t.Context(), home, "acme"); svcs != nil || !errors.As(err, &unavailable) || !errors.Is(err, errHomeJoining) {
		t.Fatalf("joining: (%v, %v), want the home refused", svcs, err)
	}
	home.joining = false
	if svcs, err := openRaftHome(t.Context(), home, "acme"); err != nil || svcs.KV != home.kv {
		t.Fatalf("joined: (%v, %v), want the home", svcs, err)
	}
}

// A not-leader refusal for a home's lease names the leader and carries the
// lease under the ID its caller knows it by; any other error is unchanged.
func TestTagLeaseErr(t *testing.T) {
	err := tagLeaseErr(&service.LeaseTTLNotLeaderError{
		NotLeaderError: service.NotLeaderError{LeaderID: 3}, Lease: &lease.Lease{ID: 7}})
	var stale *service.LeaseTTLNotLeaderError
	if !errors.As(err, &stale) || stale.LeaderID != 3 || stale.Lease.ID != 7+homeLeaseTag {
		t.Errorf("tagLeaseErr(not leader) = %#v, want leader 3 and the tagged lease", err)
	}
	other := errors.New("other")
	if got := tagLeaseErr(other); got != other {
		t.Errorf("tagLeaseErr(%v) = %v, want it unchanged", other, got)
	}
}

// A dropped tenant's databases have no home to fence. A tenant lookup that
// failed says nothing about the tenant, so the drop is refused with its error.
func TestHomeScope_LogFenceTargetTenantLookup(t *testing.T) {
	failed := errors.New("tenant store unreachable")
	for _, tc := range []struct {
		lookup, want error
		dedicated    bool
	}{
		{lookup: tenant.ErrTenantNotFound},
		{lookup: failed, want: failed, dedicated: true},
	} {
		home := &stubBarrierFence{kv: newMockKVService()}
		r := &storeResolver{barrier: home, tenantSvc: &isolatedTenantServicer{err: tc.lookup}, systemTenant: "system"}
		store, dedicated, err := r.LogFenceTarget(context.Background(), "acme", "orders", "inc-1")
		if !errors.Is(err, tc.want) || dedicated != tc.dedicated || store.KV != nil || len(home.asks) != 0 {
			t.Errorf("lookup %v: (store, dedicated, err) = (%v, %v, %v), want (none, %v, %v) without opening the home",
				tc.lookup, store.KV, dedicated, err, tc.dedicated, tc.want)
		}
	}
}

// NewHomeScopeBarriers returns a pooled barrier registry holding the
// registered, unsealed tenant tenantID, and the tenant's data root.
func NewHomeScopeBarriers(t *testing.T, tenantID string) (*seal.BarrierRegistry, string) {
	t.Helper()
	reg := newVolumePooledRegistry(t)
	root, _ := registerVolumeTenant(t, reg, tenantID)
	return reg, root
}

// NewHomeScopeHosts returns a tenant-host registry with no hosts, the gate a
// standalone node's homes attach to.
func NewHomeScopeHosts(barriers *seal.BarrierRegistry) *TenantHostRegistry {
	return NewTenantHostRegistry(barriers, nil, volTestLogger())
}

// NewHomeScopeRaft returns a Raft backend serving tenantID's home group.
func NewHomeScopeRaft(t *testing.T, barriers *seal.BarrierRegistry, tenantID, root string) *RaftBackendFactory {
	t.Helper()
	host, mux := newSharedTestHostAt(t, t.TempDir(), newTestSystemBarrier(t))
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, barriers, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	src.add(tenantID, database.TenantHomeName, 2510, root)
	src.setDedicated(tenantID, database.TenantHomeName)
	return f
}
