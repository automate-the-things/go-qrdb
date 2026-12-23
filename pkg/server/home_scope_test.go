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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/homeservices"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

const homeTenant = "acme"

// homeScopeFixture is a node serving homeTenant, a barrier tenant.
type homeScopeFixture struct {
	*server.HomeScope
	system   *server.DatabaseServices
	barriers *seal.BarrierRegistry
	// homeKeys lists every key of the tenant's home.
	homeKeys func(t *testing.T) []string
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
		HomeScope: server.NewHomeScope(system, barriers, hosts, nil),
		system:    system,
		barriers:  barriers,
		homeKeys: func(t *testing.T) []string {
			svcs, release, err := holder.opener.OpenHomeServices(context.Background(), homeTenant)
			require.NoError(t, err)
			defer release()
			return storeKeys(t, svcs.KV, svcs.MVCC)
		},
	}
}

// capturingGate keeps the opener the lifecycle hands the host registry, so
// the test can read the home itself.
type capturingGate struct {
	*server.TenantHostRegistry
	opener homeservices.Opener
}

func (g *capturingGate) SetLocalHomeHolder(h server.LocalHomeHolder) {
	g.opener, _ = h.(homeservices.Opener)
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
