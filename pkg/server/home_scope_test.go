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

package server_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/homestorage"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const homeTenant = "acme"

// homeScopeFixture is a node serving homeTenant, a barrier tenant.
type homeScopeFixture struct {
	*server.HomeScope
	// standalone reports that the home is a local store, not a Raft group.
	standalone bool
	system     *server.DatabaseServices
	barriers   *seal.BarrierRegistry
	// homeKeys lists every key of the tenant's home.
	homeKeys func(t *testing.T) []string
	// homeLeases lists every lease of the tenant's home.
	homeLeases func(t *testing.T) []*lease.Lease
}

// newSystemServices returns the shared store's services over a node, and the
// node, whose isolated tenants' homes are not attached.
func newSystemServices(t *testing.T, barriers *seal.BarrierRegistry) (*server.DatabaseServices, *lifecycle.Node) {
	t.Helper()
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	eng, err := lifecycle.NewLocalEngine(database.BackendMemory, memory.NewStorage(), hub, lease.NewLessor())
	require.NoError(t, err)
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	node, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{
		Host:            host,
		WatchHub:        hub,
		DataDir:         t.TempDir(),
		SealBarrier:     barriers.SystemBarrier(),
		BarrierRegistry: barriers,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Stop(context.Background()) })
	return &server.DatabaseServices{
		Name:        "default",
		KV:          service.NewKVService(host, 0),
		MVCC:        service.NewMVCCKVService(host, 0),
		Transaction: service.NewTransactionService(host, 0),
		Lease:       service.NewLeaseService(host, 0),
		Index:       service.NewIndexService(host, 0),
		Watch:       service.NewWatchService(hub),
	}, node
}

func newStandaloneHomeScope(t *testing.T) *homeScopeFixture {
	t.Helper()
	barriers, _ := server.NewHomeScopeBarriers(t, homeTenant)
	system, node := newSystemServices(t, barriers)
	hosts := server.NewHomeScopeHosts(barriers)
	holder := &capturingGate{TenantHostRegistry: hosts}
	require.True(t, lifecycle.AttachLocalTenantHomes(node, barriers, holder))
	require.NotNil(t, holder.opener, "the attached homes serve their engines")
	return &homeScopeFixture{
		HomeScope:  server.NewHomeScope(system, barriers, hosts, nil),
		standalone: true,
		system:     system,
		barriers:   barriers,
		homeKeys: func(t *testing.T) []string {
			svcs, release, err := holder.opener.OpenHomeServices(context.Background(), homeTenant)
			require.NoError(t, err)
			defer release()
			return storeKeys(t, svcs.KV, svcs.MVCC)
		},
		homeLeases: func(t *testing.T) []*lease.Lease {
			svcs, release, err := holder.opener.OpenHomeServices(context.Background(), homeTenant)
			require.NoError(t, err)
			defer release()
			leases, err := svcs.Lease.Leases(context.Background())
			require.NoError(t, err)
			return leases
		},
	}
}

// capturingGate keeps the opener the lifecycle hands the host registry, so
// the test can read the home itself.
type capturingGate struct {
	*server.TenantHostRegistry
	opener homestorage.Opener
}

func (g *capturingGate) SetLocalHomeHolder(h server.LocalHomeHolder) {
	g.opener, _ = h.(homestorage.Opener)
	g.TenantHostRegistry.SetLocalHomeHolder(h)
}

func newRaftHomeScope(t *testing.T) *homeScopeFixture {
	t.Helper()
	barriers, root := server.NewHomeScopeBarriers(t, homeTenant)
	system, _ := newSystemServices(t, barriers)
	raft := server.NewHomeScopeRaft(t, barriers, homeTenant, root)
	return &homeScopeFixture{
		HomeScope: server.NewHomeScope(system, barriers, nil, raft),
		system:    system,
		barriers:  barriers,
		homeKeys: func(t *testing.T) []string {
			svcs, err := raft.Services(context.Background(), homeTenant, database.TenantHomeName)
			require.NoError(t, err)
			return storeKeys(t, svcs.KV, svcs.MVCC)
		},
		homeLeases: func(t *testing.T) []*lease.Lease {
			svcs, err := raft.Services(context.Background(), homeTenant, database.TenantHomeName)
			require.NoError(t, err)
			leases, err := svcs.Lease.Leases(context.Background())
			require.NoError(t, err)
			return leases
		},
	}
}

// storeKeys lists every key of a store, those of the plain engine and those of
// the MVCC engine: a lease's owner record is written through MVCC alone.
func storeKeys(t *testing.T, kv service.KVServicer, mvcc service.MVCCKVServicer) []string {
	t.Helper()
	keys, err := kv.ListAll(context.Background(), "")
	require.NoError(t, err)
	revisions, _, _, err := mvcc.Range(context.Background(), []byte{0}, []byte{0xff})
	require.NoError(t, err)
	for _, r := range revisions {
		keys = append(keys, string(r.Key))
	}
	return keys
}

// eachHomeScope runs test on a standalone node and in Raft mode.
func eachHomeScope(t *testing.T, test func(t *testing.T, f *homeScopeFixture)) {
	t.Run("standalone", func(t *testing.T) { test(t, newStandaloneHomeScope(t)) })
	t.Run("raft", func(t *testing.T) { test(t, newRaftHomeScope(t)) })
}

// matching returns the keys that contain part.
func matching(keys []string, part string) []string {
	var out []string
	for _, k := range keys {
		if strings.Contains(k, part) {
			out = append(out, k)
		}
	}
	return out
}

// A barrier tenant's lock record, the owner record of the lock's lease and
// its named sequence are written to its home, and a scan of the system store
// finds none of them.
func TestLocksAndSequences_LiveInTenantHome_StandaloneAndRaft(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		locks, err := f.Lock(homeTenant, "")
		require.NoError(t, err)
		held, err := locks.Lock(ctx, "job", "worker-1", time.Minute, false)
		require.NoError(t, err)

		seqs, err := f.Sequence(homeTenant, "")
		require.NoError(t, err)
		first, _, err := seqs.Allocate(ctx, "shop", service.UserSequenceName("invoice"), 5)
		require.NoError(t, err)
		next, _, err := seqs.Allocate(ctx, "shop", service.UserSequenceName("invoice"), 1)
		require.NoError(t, err)
		assert.Equal(t, first+5, next)

		home := f.homeKeys(t)
		for _, part := range []string{"__sys:lock/job", "__sys:lease-owner/", "__usq:invoice"} {
			assert.NotEmpty(t, matching(home, part), "%s is in the tenant's home", part)
		}
		// The scan reads both engines of the system store.
		require.NoError(t, f.system.KV.Put(ctx, "scan/plain", nil))
		_, err = f.system.MVCC.PutWithLease(ctx, "scan/mvcc", nil, 0)
		require.NoError(t, err)
		system := storeKeys(t, f.system.KV, f.system.MVCC)
		assert.NotEmpty(t, matching(system, "scan/plain"))
		assert.NotEmpty(t, matching(system, "scan/mvcc"))
		for _, part := range []string{"__sys:lock/", "__sys:lease-owner/", "__seq:"} {
			assert.Empty(t, matching(system, part), "%s is not in the system store", part)
		}

		// A second handle meets the same lock, and the holder releases it.
		again, err := f.Lock(homeTenant, "")
		require.NoError(t, err)
		_, err = again.TryLock(ctx, "job", "worker-2", time.Minute, false)
		var conflict *lock.LockHeldError
		require.ErrorAs(t, err, &conflict)
		listed, err := again.List(ctx, "")
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, "job", listed[0].Key)
		_, err = again.Extend(ctx, "job", held.FencingToken)
		require.NoError(t, err)
		require.NoError(t, again.Unlock(ctx, "job", held.FencingToken))
		status, err := again.Status(ctx, "job")
		require.NoError(t, err)
		assert.Nil(t, status)
	})
}

// A SQLite file's writer lock stays with its pages: a serialized commit and a
// restore compare the lock's record in the transaction that writes them. Its
// other locks are in the home, and no other key counts as a writer lock.
func TestHomeLocks_SQLiteWriterStaysWithItsPages(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		f.CommitAndRestoreSQLite(t, homeTenant)
		assert.Empty(t, matching(f.homeKeys(t), "__sys:lock/sqlite/"))

		locks, err := f.Lock(homeTenant, "")
		require.NoError(t, err)
		for _, key := range []string{"sqlite/a/b/writer", "sqlite//writer", "sqlite/writer"} {
			_, err := locks.Lock(ctx, key, "worker-1", time.Minute, false)
			require.NoError(t, err)
			assert.NotEmpty(t, matching(f.homeKeys(t), "__sys:lock/"+key), "%s is in the home", key)
		}
	})
}

// The home and the shared store number their leases separately, so a lock's
// lease and one the lease service granted can have one ID in their stores. The
// caller sees two IDs, and each reaches its own lease.
func TestHomeLocks_LeaseIDApartFromPublicLeases(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		leases, err := f.Lease(homeTenant, "")
		require.NoError(t, err)
		public, err := leases.Grant(ctx, 60)
		require.NoError(t, err)
		locks, err := f.Lock(homeTenant, "")
		require.NoError(t, err)
		held, err := locks.Lock(ctx, "job", "worker-1", time.Minute, true)
		require.NoError(t, err)
		inHome := f.homeLeases(t)
		require.Len(t, inHome, 1)
		require.Equal(t, public.ID, inHome[0].ID, "the two stores granted one ID")
		require.NotEqual(t, public.ID, held.LeaseID)

		// Every answer about the lock names the same lease.
		for name, call := range map[string]func() (*lock.Lock, error){
			"TryLock": func() (*lock.Lock, error) { return locks.TryLock(ctx, "job", "worker-1", time.Minute, true) },
			"Extend":  func() (*lock.Lock, error) { return locks.Extend(ctx, "job", held.FencingToken) },
			"Status":  func() (*lock.Lock, error) { return locks.Status(ctx, "job") },
		} {
			got, err := call()
			require.NoError(t, err, name)
			assert.Equal(t, held.LeaseID, got.LeaseID, name)
		}
		listed, err := locks.List(ctx, "")
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, held.LeaseID, listed[0].LeaseID)

		all, err := leases.Leases(ctx)
		require.NoError(t, err)
		var ids []int64
		for _, l := range all {
			ids = append(ids, l.ID)
		}
		assert.ElementsMatch(t, []int64{public.ID, held.LeaseID}, ids)
		for _, id := range ids {
			got, err := leases.TimeToLive(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, id, got.ID)
			got, err = leases.KeepAlive(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, id, got.ID)
		}

		// A key is attached to the public lease alone: the lock's is not in the
		// store that holds the key.
		var missing *service.LeaseNotFoundError
		mvcc, err := f.MVCC(homeTenant, "")
		require.NoError(t, err)
		_, err = mvcc.PutWithLease(ctx, "row", nil, held.LeaseID)
		require.ErrorAs(t, err, &missing)
		_, err = mvcc.PutWithLease(ctx, "row", nil, public.ID)
		require.NoError(t, err)

		require.NoError(t, leases.Revoke(ctx, public.ID))
		status, err := locks.Status(ctx, "job")
		require.NoError(t, err)
		require.NotNil(t, status, "revoking the public lease leaves the lock held")
		require.NoError(t, leases.Revoke(ctx, held.LeaseID))
		status, err = locks.Status(ctx, "job")
		require.NoError(t, err)
		assert.Nil(t, status, "revoking the lock's lease releases it")
		_, err = leases.TimeToLive(ctx, held.LeaseID)
		require.ErrorAs(t, err, &missing)
		assert.Equal(t, held.LeaseID, missing.LeaseID)
	})
}

// While the home cannot be reached, a list of leases is refused rather than
// answered without the locks' leases, and the public ones keep working.
func TestHomeLeases_HomeRefused(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		leases, err := f.Lease(homeTenant, "")
		require.NoError(t, err)
		public, err := leases.Grant(ctx, 60)
		require.NoError(t, err)
		want := f.RefuseHome(homeTenant)
		_, err = leases.Leases(ctx)
		require.ErrorIs(t, err, want)
		_, err = leases.TimeToLive(ctx, public.ID)
		require.NoError(t, err)
		require.NoError(t, leases.Revoke(ctx, public.ID))
	})
}

// A lock waiter gives a standalone home back between rounds, so it outlives
// one round and still takes the lock when the holder releases it.
func TestHomeLocks_WaiterOutlivesOneRound(t *testing.T) {
	f := newStandaloneHomeScope(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	locks, err := f.Lock(homeTenant, "")
	require.NoError(t, err)
	held, err := locks.Lock(ctx, "job", "worker-1", time.Minute, false)
	require.NoError(t, err)

	type result struct {
		held *lock.Lock
		err  error
	}
	done := make(chan result, 1)
	go func() {
		l, err := locks.Lock(ctx, "job", "worker-2", time.Minute, false)
		done <- result{l, err}
	}()
	select {
	case r := <-done:
		t.Fatalf("the waiter returned while the lock was held: %+v", r)
	case <-time.After(1500 * time.Millisecond):
	}
	require.NoError(t, locks.Unlock(ctx, "job", held.FencingToken))
	got := <-done
	require.NoError(t, got.err)
	assert.Equal(t, "worker-2", got.held.HolderID)

	// A waiter whose own context ends returns that context's error.
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	_, err = locks.Lock(short, "job", "worker-3", time.Minute, false)
	require.Error(t, err)
}

// DROP DATABASE deletes a database's locks and named sequences from the home,
// and a handle of the dropped incarnation writes nothing there afterwards.
func TestHomeLocksAndSequences_DroppedWithDatabase(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		locks, seqs := f.Incarnation(t, homeTenant, "orders", "inc-1")
		_, err := locks.Lock(ctx, "job", "worker-1", time.Minute, false)
		require.NoError(t, err, "a database with no marker in the home yet gets one")
		_, _, err = seqs.Allocate(ctx, "orders", service.UserSequenceName("invoice"), 1)
		require.NoError(t, err)
		kept, _ := f.Incarnation(t, homeTenant, "other", "inc-9")
		_, err = kept.Lock(ctx, "kept", "worker-1", time.Minute, false)
		require.NoError(t, err)

		// The database's marker in the shared store, as its create wrote it.
		require.NoError(t, f.system.KV.Put(ctx, service.DropFenceKey(homeTenant, "orders"), []byte("inc-1")))
		reclaim := f.Reclaimer(f.system)
		require.NoError(t, reclaim.FenceDatabaseKeyspace(ctx, homeTenant, "orders", "inc-1", "claim-1"))

		var dropping *database.DroppingError
		_, err = locks.TryLock(ctx, "late", "worker-1", time.Minute, false)
		require.ErrorAs(t, err, &dropping)

		require.NoError(t, reclaim.ReclaimDatabaseKeyspace(ctx, homeTenant, "orders", "inc-1", "claim-1"))
		_, _, err = seqs.Allocate(ctx, "orders", service.UserSequenceName("invoice"), 1)
		require.ErrorAs(t, err, &dropping)

		home := f.homeKeys(t)
		assert.Empty(t, matching(home, homeTenant+"/orders/__sys:lock/"))
		assert.Empty(t, matching(home, homeTenant+"/orders/__seq:"))
		assert.NotEmpty(t, matching(home, "__sys:lock/kept"), "another database's lock stays")
		assert.Empty(t, matching(home, "__sys:lease-owner/"+homeTenant+"/orders/"))
		assert.NotEmpty(t, matching(home, "__sys:lease-owner/"+homeTenant+"/other/"))
		left := f.homeLeases(t)
		require.Len(t, left, 1, "only the other database's lease is alive")
		assert.True(t, slices.ContainsFunc(left[0].Keys, func(k []byte) bool {
			return strings.HasSuffix(string(k), "__sys:lock/kept")
		}), "the lease left is the other database's")
	})
}

// A drop whose home cleanup fails after the database's rows were deleted stays
// a drop: the database is never opened again, and a retry finishes it. A home
// that does not resolve fails the drop before the first delete, and the
// database is open again with its rows.
func TestDropDatabase_HomeFailure(t *testing.T) {
	failed := errors.New("home unreachable")
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := tenant.WithTenantID(context.Background(), homeTenant)
		var fault server.HomeFault
		mgr := databasetest.NewManager(nil, t.TempDir())
		mgr.SetKeyspaceReclaimer(f.FaultyHomeReclaimer(f.system, &fault))
		db, err := mgr.Create(database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory, TenantID: homeTenant})
		require.NoError(t, err)
		row := homeTenant + "/orders/row"
		require.NoError(t, f.system.KV.Put(ctx, row, []byte("v")))
		locks, seqs := f.Incarnation(t, homeTenant, "orders", db.Incarnation())
		_, err = locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
		require.NoError(t, err)
		_, _, err = seqs.Allocate(ctx, "orders", service.UserSequenceName("invoice"), 1)
		require.NoError(t, err)

		fault.LocksInHome = failed
		var reclaimErr *database.KeyspaceReclaimError
		err = mgr.DropForTenant(ctx, "orders")
		require.ErrorIs(t, err, failed)
		require.ErrorAs(t, err, &reclaimErr)
		assert.True(t, reclaimErr.RolledBack)
		assert.False(t, db.Dropping())
		got, err := f.system.KV.Get(ctx, row)
		require.NoError(t, err, "nothing was deleted")
		assert.Equal(t, "v", string(got))
		_, err = locks.TryLock(ctx, "next", "worker-1", time.Minute, false)
		require.NoError(t, err, "the database serves again")

		// A retry that fails, at the same step or a later one, rolls nothing
		// back either.
		for _, fault = range []server.HomeFault{{Revoke: failed}, {Delete: failed}, {Delete: failed}} {
			err = mgr.DropForTenant(ctx, "orders")
			require.ErrorIs(t, err, failed)
			var started *database.ReclaimStartedError
			require.ErrorAs(t, err, &started)
			require.ErrorAs(t, err, &reclaimErr)
			assert.False(t, reclaimErr.RolledBack)
			assert.True(t, db.Dropping(), "a database whose rows are gone is not opened again")
			var absent *service.KeyNotFoundError
			_, err = f.system.KV.Get(ctx, row)
			require.ErrorAs(t, err, &absent)
			var dropping *database.DroppingError
			_, err = locks.TryLock(ctx, "late", "worker-1", time.Minute, false)
			require.ErrorAs(t, err, &dropping)
		}

		fault = server.HomeFault{}
		require.NoError(t, mgr.DropForTenant(ctx, "orders"))
		assert.Empty(t, matching(f.homeKeys(t), homeTenant+"/orders/__sys:lock/"))
		assert.Empty(t, matching(f.homeKeys(t), homeTenant+"/orders/__seq:"))
		assert.Empty(t, f.homeLeases(t))
		var gone *database.NotFoundError
		_, err = mgr.GetForTenant(ctx, "orders")
		require.ErrorAs(t, err, &gone)
	})
}

// The drop revokes lock leases under its own fence: once the name is created
// again, the old drop revokes none of the successor's.
func TestRevokeHomeLeases_RefusedOnceSuperseded(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		locks, _ := f.Incarnation(t, homeTenant, "orders", "inc-2")
		_, err := locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
		require.NoError(t, err)

		var dropping *database.DroppingError
		require.ErrorAs(t, f.RevokeLeases(t, homeTenant, "orders", "inc-1"), &dropping)
		assert.Len(t, f.homeLeases(t), 1)
		require.NoError(t, f.RevokeLeases(t, homeTenant, "orders", "inc-2"))
		assert.Empty(t, f.homeLeases(t))

		want := f.RefuseHome(homeTenant)
		if f.standalone {
			require.ErrorIs(t, f.RevokeLeases(t, homeTenant, "orders", "inc-2"), want)
		}
	})
}

// A replica that joins the home group late has an empty store until its first
// snapshot. It answers nothing: no lock reads as free, no sequence starts
// again, no tenant is taken for empty, and no drop is fenced there.
func TestHomeScope_JoiningReplicaIsRefused(t *testing.T) {
	barriers, _ := server.NewHomeScopeBarriers(t, homeTenant)
	system, _ := newSystemServices(t, barriers)
	h := server.NewHomeScope(system, barriers, nil, server.NewHomeScopeJoiningRaft(t, barriers, homeTenant))
	ctx := context.Background()
	locks, err := h.Lock(homeTenant, "")
	require.NoError(t, err)
	seqs, err := h.Sequence(homeTenant, "")
	require.NoError(t, err)
	leases, err := h.Lease(homeTenant, "")
	require.NoError(t, err)
	for name, call := range map[string]func() error{
		"TryLock": func() error { _, err := locks.TryLock(ctx, "job", "worker-1", time.Minute, false); return err },
		"Lock":    func() error { _, err := locks.Lock(ctx, "job", "worker-1", time.Minute, false); return err },
		"Status":  func() error { _, err := locks.Status(ctx, "job"); return err },
		"List":    func() error { _, err := locks.List(ctx, ""); return err },
		"Leases":  func() error { _, err := leases.Leases(ctx); return err },
		"Allocate": func() error {
			_, _, err := seqs.Allocate(ctx, "shop", service.UserSequenceName("invoice"), 1)
			return err
		},
		"Peek":    func() error { _, err := seqs.Peek(ctx, "shop", service.UserSequenceName("invoice")); return err },
		"HasData": func() error { _, err := h.HasData(ctx, homeTenant); return err },
		"fence":   func() error { _, _, err := h.ReclaimStore(ctx, homeTenant, "orders"); return err },
		"revoke":  func() error { return h.RevokeLeases(t, homeTenant, "orders", "inc-1") },
	} {
		err := call()
		var unavailable *tenant.TenantHomeUnavailableError
		assert.ErrorAs(t, err, &unavailable, name)
		assert.ErrorIs(t, err, server.ErrHomeJoining, name)
	}
	assert.Empty(t, matching(storeKeys(t, system.KV, system.MVCC), "__sys:lock/"))
}

// Two first writes of one database are both refused for the marker the home
// does not hold yet, and one of them writes it. The other runs again too: it
// is admitted by its own incarnation's marker, and still refused by the
// marker of a drop or of a successor.
func TestHomeScope_FirstWriteLosesMarkerRace(t *testing.T) {
	failed := errors.New("marker not written")
	for _, tc := range []struct {
		name string
		race server.MarkerRace
		live bool
	}{
		{name: "same incarnation", race: server.MarkerRace{Won: "inc-1"}, live: true},
		{name: "tombstone", race: server.MarkerRace{Won: "\x00dropped"}},
		{name: "successor", race: server.MarkerRace{Won: "inc-2"}},
		{name: "marker write fails", race: server.MarkerRace{Err: failed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
				ctx := context.Background()
				locks, _ := f.IncarnationInRace(t, homeTenant, "orders", "inc-1", tc.race)
				_, lockErr := locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
				_, seqs := f.IncarnationInRace(t, homeTenant, "invoices", "inc-1", tc.race)
				_, _, seqErr := seqs.Allocate(ctx, "invoices", service.UserSequenceName("invoice"), 1)
				for _, err := range []error{lockErr, seqErr} {
					if tc.live {
						require.NoError(t, err)
						continue
					}
					var dropping *database.DroppingError
					require.ErrorAs(t, err, &dropping)
					if tc.race.Err != nil {
						require.ErrorIs(t, err, failed)
					}
				}
			})
		})
	}
}

// Concurrent first writes of one live database all succeed.
func TestHomeScope_ConcurrentFirstWrites(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		locks, _ := f.Incarnation(t, homeTenant, "orders", "inc-1")
		const writers = 8
		errs := make(chan error, writers)
		for i := range writers {
			go func() {
				_, err := locks.TryLock(context.Background(), "job-"+strconv.Itoa(i), "worker-1", time.Minute, false)
				errs <- err
			}()
		}
		for range writers {
			assert.NoError(t, <-errs)
		}
	})
}

// A tenant whose only content is a named sequence in its home is not empty, so
// its isolation type cannot change and strand the counter.
func TestHomeDataProbe_SeesNamedSequence(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		has, err := f.HasData(ctx, homeTenant)
		require.NoError(t, err)
		assert.False(t, has, "an empty tenant")

		seqs, err := f.Sequence(homeTenant, "")
		require.NoError(t, err)
		_, _, err = seqs.Allocate(ctx, "shop", service.UserSequenceName("invoice"), 1)
		require.NoError(t, err)
		has, err = f.HasData(ctx, homeTenant)
		require.NoError(t, err)
		assert.True(t, has, "the sequence counts as data")
	})
}

// A sealed tenant's locks are refused, never served from the shared store.
func TestHomeLocks_SealedHomeIsRefused(t *testing.T) {
	f := newStandaloneHomeScope(t)
	ctx := context.Background()
	locks, err := f.Lock(homeTenant, "")
	require.NoError(t, err)
	tb, err := f.barriers.GetTenant(homeTenant)
	require.NoError(t, err)
	require.NoError(t, tb.Barrier().Seal())

	_, err = locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
	require.Error(t, err)
	assert.Empty(t, matching(storeKeys(t, f.system.KV, f.system.MVCC), "__sys:lock/"))
}

// The named-sequence calls answer from the home and the calls for a counter a
// table owns answer from the store holding the table, with one contract.
func TestHomeSequences_NamedAndTableOwned(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		seqs, err := f.Sequence(homeTenant, "")
		require.NoError(t, err)
		requireState := func(name string, value, epoch uint64) {
			t.Helper()
			got, err := seqs.Peek(ctx, "shop", name)
			require.NoError(t, err)
			assert.Equal(t, value, got, "%s: value", name)
			got, err = seqs.Epoch(ctx, "shop", name)
			require.NoError(t, err)
			assert.Equal(t, epoch, got, "%s: epoch", name)
		}
		for _, tc := range []struct {
			name, key string
			inHome    bool
		}{
			{service.UserSequenceName("invoice"), "__usq:invoice", true},
			{"__autoinc:orders", "__autoinc:orders", false},
		} {
			requireState(tc.name, 0, 0)
			require.NoError(t, seqs.Advance(ctx, "shop", tc.name, 10))
			requireState(tc.name, 10, 0)
			require.NoError(t, seqs.Advance(ctx, "shop", tc.name, 3), "advancing to a passed value changes nothing")
			first, epoch, err := seqs.Allocate(ctx, "shop", tc.name, 2)
			require.NoError(t, err)
			assert.Equal(t, uint64(11), first)
			assert.Zero(t, epoch)

			home := matching(f.homeKeys(t), tc.key)
			system := matching(storeKeys(t, f.system.KV, f.system.MVCC), tc.key)
			assert.Equal(t, tc.inHome, len(home) > 0, "%s in the home: %v", tc.name, home)
			assert.Equal(t, !tc.inHome, len(system) > 0, "%s in the system store: %v", tc.name, system)

			require.NoError(t, seqs.Reset(ctx, "shop", tc.name))
			requireState(tc.name, 0, 1)
			require.NoError(t, seqs.Delete(ctx, "shop", tc.name))
			requireState(tc.name, 0, 0)
			require.NoError(t, seqs.Delete(ctx, "shop", tc.name), "deleting an absent sequence succeeds")
		}
	})
}

// Extend, Status and List answer from the home: a stale token is refused, an
// absent lock has no status, and a prefix selects.
func TestHomeLocks_ExtendStatusList(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		locks, err := f.Lock(homeTenant, "")
		require.NoError(t, err)
		held, err := locks.TryLock(ctx, "jobs/a", "worker-1", time.Minute, false)
		require.NoError(t, err)
		_, err = locks.TryLock(ctx, "other/b", "worker-2", time.Minute, false)
		require.NoError(t, err)

		status, err := locks.Status(ctx, "jobs/a")
		require.NoError(t, err)
		require.NotNil(t, status)
		assert.Equal(t, "worker-1", status.HolderID)
		assert.Equal(t, held.FencingToken, status.FencingToken)

		listed, err := locks.List(ctx, "jobs/")
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, "jobs/a", listed[0].Key)

		extended, err := locks.Extend(ctx, "jobs/a", held.FencingToken)
		require.NoError(t, err)
		assert.Equal(t, held.FencingToken, extended.FencingToken)
		var notHolder *lock.NotLockHolderError
		_, err = locks.Extend(ctx, "jobs/a", held.FencingToken+1000)
		require.ErrorAs(t, err, &notHolder)
		require.ErrorAs(t, locks.Unlock(ctx, "jobs/a", held.FencingToken+1000), &notHolder)
		var absent *lock.LockNotFoundError
		_, err = locks.Extend(ctx, "absent", 1)
		require.ErrorAs(t, err, &absent)
	})
}

// A home that cannot be opened refuses every call with the open's error, and
// nothing is served from, or written to, the shared store instead.
func TestHomeScope_UnavailableHomeRefusesEveryCall(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		want := f.RefuseHome(homeTenant)
		locks, err := f.Lock(homeTenant, "")
		require.NoError(t, err)
		seqs, err := f.Sequence(homeTenant, "")
		require.NoError(t, err)
		name := service.UserSequenceName("invoice")
		for call, run := range map[string]func() error{
			"Lock":     func() error { _, err := locks.Lock(ctx, "job", "w", time.Minute, false); return err },
			"TryLock":  func() error { _, err := locks.TryLock(ctx, "job", "w", time.Minute, false); return err },
			"Unlock":   func() error { return locks.Unlock(ctx, "job", 1) },
			"Extend":   func() error { _, err := locks.Extend(ctx, "job", 1); return err },
			"Status":   func() error { _, err := locks.Status(ctx, "job"); return err },
			"List":     func() error { _, err := locks.List(ctx, ""); return err },
			"Allocate": func() error { _, _, err := seqs.Allocate(ctx, "shop", name, 1); return err },
			"Peek":     func() error { _, err := seqs.Peek(ctx, "shop", name); return err },
			"Epoch":    func() error { _, err := seqs.Epoch(ctx, "shop", name); return err },
			"Advance":  func() error { return seqs.Advance(ctx, "shop", name, 5) },
			"Reset":    func() error { return seqs.Reset(ctx, "shop", name) },
			"Delete":   func() error { return seqs.Delete(ctx, "shop", name) },
			"HasData":  func() error { _, err := f.HasData(ctx, homeTenant); return err },
			"Fence": func() error {
				return f.Reclaimer(f.system).FenceDatabaseKeyspace(ctx, homeTenant, "orders", "inc-1", "claim-1")
			},
		} {
			require.ErrorIs(t, run(), want, call)
		}
		system := storeKeys(t, f.system.KV, f.system.MVCC)
		assert.Empty(t, matching(system, "__sys:lock/"))
		assert.Empty(t, matching(system, "__seq:"))
	})
}

// The store DROP DATABASE reclaims through is the tenant's home, and each of
// its verbs keeps the store's own contract there.
func TestHomeReclaimStore_ServesTheHome(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		kv, ok, err := f.ReclaimStore(ctx, homeTenant, "orders")
		require.NoError(t, err)
		require.True(t, ok)
		key := homeTenant + "/orders/marker"

		var absent *service.KeyNotFoundError
		_, err = kv.Get(ctx, key)
		require.ErrorAs(t, err, &absent)
		for _, step := range []struct {
			verb string
			run  func() (bool, error)
			done bool
			want string
		}{
			{"create", func() (bool, error) { return kv.PutIfAbsent(ctx, key, []byte("a")) }, true, "a"},
			{"create over a value", func() (bool, error) { return kv.PutIfAbsent(ctx, key, []byte("b")) }, false, "a"},
			{"swap from another value", func() (bool, error) { return kv.CompareAndSwap(ctx, key, []byte("x"), []byte("b")) }, false, "a"},
			{"swap", func() (bool, error) { return kv.CompareAndSwap(ctx, key, []byte("a"), []byte("b")) }, true, "b"},
			{"delete another value", func() (bool, error) { return kv.CompareAndDelete(ctx, key, []byte("a")) }, false, "b"},
		} {
			done, err := step.run()
			require.NoError(t, err, step.verb)
			assert.Equal(t, step.done, done, step.verb)
			got, err := kv.Get(ctx, key)
			require.NoError(t, err, step.verb)
			assert.Equal(t, step.want, string(got), step.verb)
		}
		assert.NotEmpty(t, matching(f.homeKeys(t), key), "the key is in the home")
		assert.Empty(t, matching(storeKeys(t, f.system.KV, f.system.MVCC), key))

		done, err := kv.CompareAndDelete(ctx, key, []byte("b"))
		require.NoError(t, err)
		assert.True(t, done)
		require.NoError(t, kv.Put(ctx, key, []byte("c")))
		keys, err := kv.ListAll(ctx, homeTenant+"/orders/")
		require.NoError(t, err)
		assert.Equal(t, []string{key}, keys)
		require.NoError(t, kv.Delete(ctx, key))
		keys, err = kv.ListAll(ctx, homeTenant+"/orders/")
		require.NoError(t, err)
		assert.Empty(t, keys)
	})
}

// A standalone home that stops being available refuses every verb of a
// reclaim store resolved while it was.
func TestHomeReclaimStore_UnavailableHome(t *testing.T) {
	f := newStandaloneHomeScope(t)
	ctx := context.Background()
	kv, ok, err := f.ReclaimStore(ctx, homeTenant, "orders")
	require.NoError(t, err)
	require.True(t, ok)
	want := f.RefuseHome(homeTenant)
	for verb, run := range map[string]func() error{
		"ListAll":          func() error { _, err := kv.ListAll(ctx, ""); return err },
		"Delete":           func() error { return kv.Delete(ctx, "k") },
		"Put":              func() error { return kv.Put(ctx, "k", nil) },
		"Get":              func() error { _, err := kv.Get(ctx, "k"); return err },
		"PutIfAbsent":      func() error { _, err := kv.PutIfAbsent(ctx, "k", nil); return err },
		"CompareAndSwap":   func() error { _, err := kv.CompareAndSwap(ctx, "k", nil, nil); return err },
		"CompareAndDelete": func() error { _, err := kv.CompareAndDelete(ctx, "k", nil); return err },
	} {
		require.ErrorIs(t, run(), want, verb)
	}
}

// A lock in the home counts as the tenant's data.
func TestHomeDataProbe_SeesLock(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		locks, _ := f.Incarnation(t, homeTenant, "orders", "inc-1")
		_, err := locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
		require.NoError(t, err)
		has, err := f.HasData(ctx, homeTenant)
		require.NoError(t, err)
		assert.True(t, has)
	})
}

// A tenant whose home group was never placed holds nothing in one: the probe
// answers from its data, DROP DATABASE has no home to fence, and a lock call is
// refused rather than served from the shared store. A tenant that does not
// exist is an error, not a tenant with no data.
func TestHomeScope_NoHomeGroupPlaced(t *testing.T) {
	ctx := context.Background()
	barriers, root := server.NewHomeScopeBarriers(t, homeTenant)
	system, _ := newSystemServices(t, barriers)
	scope := server.NewHomeScope(system, barriers, nil, server.NewHomeScopeRaft(t, barriers, "other", root))

	has, err := scope.HasData(ctx, homeTenant)
	require.NoError(t, err)
	assert.False(t, has)
	_, ok, err := scope.ReclaimStore(ctx, homeTenant, "orders")
	require.NoError(t, err)
	assert.False(t, ok)
	locks, err := scope.Lock(homeTenant, "")
	require.NoError(t, err)
	_, err = locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
	require.ErrorIs(t, err, server.ErrRaftDatabaseUnknown)
	assert.Empty(t, matching(storeKeys(t, system.KV, system.MVCC), "__sys:lock/"))

	var absent *service.TenantNotFoundError
	_, err = scope.HasData(ctx, "unregistered")
	require.ErrorAs(t, err, &absent)
}

// A handle of an earlier incarnation never replaces the marker of the live
// one, so its writes stay refused.
func TestHomeLocks_StaleIncarnationIsRefused(t *testing.T) {
	eachHomeScope(t, func(t *testing.T, f *homeScopeFixture) {
		ctx := context.Background()
		live, _ := f.Incarnation(t, homeTenant, "orders", "inc-2")
		_, err := live.TryLock(ctx, "job", "worker-1", time.Minute, false)
		require.NoError(t, err)

		stale, _ := f.Incarnation(t, homeTenant, "orders", "inc-1")
		var dropping *database.DroppingError
		_, err = stale.TryLock(ctx, "late", "worker-2", time.Minute, false)
		require.ErrorAs(t, err, &dropping)
		assert.Empty(t, matching(f.homeKeys(t), "__sys:lock/late"))
		_, err = live.TryLock(ctx, "next", "worker-1", time.Minute, false)
		require.NoError(t, err, "the live incarnation still writes")
	})
}

// A node without tenant isolation attaches its homes to a holder that has no
// host registry: a barrier tenant's locks are in the home, and DROP DATABASE
// finds them there.
func TestHomeScope_HomesOfHolderWithoutRegistry(t *testing.T) {
	ctx := context.Background()
	barriers, _ := server.NewHomeScopeBarriers(t, homeTenant)
	system, node := newSystemServices(t, barriers)
	holder := &server.TenantHostRegistryHolder{}
	require.True(t, lifecycle.AttachLocalTenantHomes(node, barriers, holder))
	scope := server.NewHomeScopeOfHolder(system, barriers, holder)

	locks, err := scope.Lock(homeTenant, "")
	require.NoError(t, err)
	_, err = locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
	require.NoError(t, err)
	assert.Empty(t, matching(storeKeys(t, system.KV, system.MVCC), "__sys:lock/"))
	home, ok, err := scope.ReclaimStore(ctx, homeTenant, "orders")
	require.NoError(t, err)
	require.True(t, ok)
	keys, err := home.ListAll(ctx, "")
	require.NoError(t, err)
	assert.NotEmpty(t, matching(keys, "__sys:lock/job"))
}

// A node with no home stores refuses a barrier tenant's locks and sequences,
// whether it has no host registry or one no homes attached to, and writes none
// of them to the shared store. The isolation change is refused too: the probe
// cannot tell what the home holds.
func TestHomeScope_NodeWithoutHomes(t *testing.T) {
	barriers, _ := server.NewHomeScopeBarriers(t, homeTenant)
	for name, hosts := range map[string]*server.TenantHostRegistry{
		"no registry": nil,
		"no homes":    server.NewHomeScopeHosts(barriers),
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			system, _ := newSystemServices(t, barriers)
			scope := server.NewHomeScope(system, barriers, hosts, nil)
			locks, err := scope.Lock(homeTenant, "")
			require.NoError(t, err)
			var unavailable *tenant.TenantHomeUnavailableError
			_, err = locks.TryLock(ctx, "job", "worker-1", time.Minute, false)
			require.ErrorAs(t, err, &unavailable)
			require.ErrorIs(t, err, tenant.ErrTenantHomeNotAttached)
			seqs, err := scope.Sequence(homeTenant, "")
			require.NoError(t, err)
			_, _, err = seqs.Allocate(ctx, "shop", service.UserSequenceName("invoice"), 1)
			require.ErrorAs(t, err, &unavailable)
			_, err = scope.HasData(ctx, homeTenant)
			require.ErrorAs(t, err, &unavailable)
			keys := storeKeys(t, system.KV, system.MVCC)
			assert.Empty(t, matching(keys, "__sys:lock/job"))
			assert.Empty(t, matching(keys, "__usq:invoice"))
			_, ok, err := scope.ReclaimStore(ctx, homeTenant, "orders")
			require.NoError(t, err)
			assert.False(t, ok, "there is no home to reclaim from")
		})
	}
}
