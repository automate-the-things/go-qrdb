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

package database_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

var errNodeStopped = errors.New("the node stopped")

// claimedDropEnv is what the nodes of a cluster share: the catalog's store,
// and the store the databases have their data in, which is either a
// replicated group or a local engine.
type claimedDropEnv struct {
	catalog kvstore.AtomicKVStore
	group   *claimedDropGroup
	local   *database.StandaloneBackend
	kv      service.KVServicer // the data store, as no node writes to it
}

// replicatedClaimedDropEnv keeps the data in a group, which has leases.
func replicatedClaimedDropEnv() *claimedDropEnv {
	group := &claimedDropGroup{machine: statemachine.NewKVStateMachine(statemachine.NewHighPerfBackend(nil))}
	return &claimedDropEnv{catalog: kvstoretest.NewGuardedMemoryStore(), group: group, kv: service.NewKVService(group, 1)}
}

// localClaimedDropEnv keeps the data in a local engine, which has none.
func localClaimedDropEnv() *claimedDropEnv {
	local := database.NewStandaloneBackend(memory.NewStorage())
	return &claimedDropEnv{catalog: kvstoretest.NewGuardedMemoryStore(), local: local, kv: service.NewBackendKVService(local)}
}

// eachClaimedDropEnv runs test over a replicated and over a local data store.
func eachClaimedDropEnv(t *testing.T, test func(t *testing.T, open func() *claimedDropEnv)) {
	t.Helper()
	t.Run("Replicated", func(t *testing.T) { test(t, replicatedClaimedDropEnv) })
	t.Run("Local", func(t *testing.T) { test(t, localClaimedDropEnv) })
}

// claimedDropNode is one node of the cluster. Each write it makes to the
// catalog or to the data store is counted and announced to before.
type claimedDropNode struct {
	*database.Manager
	reclaimer *pausedReclaimer
	before    func(write int) error // nil lets every write through; an error stops it
	writes    int
	unguarded bool // the catalog's store reports no guarded batch
}

// pausedReclaimer runs reclaimed when a database's keyspace is gone and the
// drop has yet to act on its own node.
type pausedReclaimer struct {
	*service.KeyspaceReclaimService
	reclaimed func()
}

func (r *pausedReclaimer) ReclaimDatabaseKeyspace(ctx context.Context, tenantID, name, incarnation, claim string) error {
	err := r.KeyspaceReclaimService.ReclaimDatabaseKeyspace(ctx, tenantID, name, incarnation, claim)
	if err == nil && r.reclaimed != nil {
		r.reclaimed()
	}
	return err
}

// node adds a node to the cluster, with a data directory of its own.
func (e *claimedDropEnv) node(t *testing.T) *claimedDropNode {
	t.Helper()
	n := &claimedDropNode{}
	var kv service.ReclaimKV
	if e.group != nil {
		replicated, ok := service.NewKVService(&claimedDropHost{claimedDropGroup: e.group, node: n}, 1).(*service.KVService)
		require.True(t, ok)
		kv = replicated
	} else {
		kv = service.NewBackendKVService(&claimedDropBackend{StandaloneBackend: e.local, node: n})
	}
	n.reclaimer = &pausedReclaimer{KeyspaceReclaimService: service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: kv})}
	n.Manager = e.manager(t, &claimedDropCatalog{AtomicKVStore: e.catalog, node: n}, database.WithKeyspaceReclaimer(n.reclaimer))
	return n
}

func (e *claimedDropEnv) manager(t *testing.T, catalog kvstore.AtomicKVStore, opts ...database.ManagerOption) *database.Manager {
	t.Helper()
	cat, err := database.NewKVCatalog(catalog, nil)
	require.NoError(t, err)
	m := database.NewManager(slog.New(slog.DiscardHandler), t.TempDir(), opts...)
	m.SetCatalog(cat)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func (n *claimedDropNode) step() error {
	n.writes++
	if n.before == nil {
		return nil
	}
	return n.before(n.writes)
}

func (n *claimedDropNode) create(t *testing.T, tenantID, name string, backend database.BackendType) *database.Database {
	t.Helper()
	db, err := n.CreateForTenant(tenant.WithTenantID(t.Context(), tenantID),
		database.DatabaseConfig{Name: name, Backend: backend})
	require.NoError(t, err)
	require.NotEmpty(t, db.Incarnation())
	return db
}

// drop drops incarnation of acme's orders under claim.
func (n *claimedDropNode) drop(t *testing.T, incarnation, claim string) error {
	t.Helper()
	return n.DropClaimed(t.Context(), "acme", "orders", incarnation, claim)
}

// takeOver takes the drop of acme's orders over under claim and stops at the
// first write after the fence, before anything is removed.
func (n *claimedDropNode) takeOver(t *testing.T, e *claimedDropEnv, incarnation, claim string) {
	t.Helper()
	fenced := func() bool {
		marker, err := e.kv.Get(t.Context(), service.DropFenceKey("acme", "orders"))
		return err == nil && string(marker) == "\x00dropped"+claim
	}
	n.before = func(int) error {
		if fenced() {
			return errNodeStopped
		}
		return nil
	}
	require.ErrorIs(t, n.drop(t, incarnation, claim), errNodeStopped)
	n.before = nil
	require.True(t, fenced(), "the fence was not taken over")
}

// record returns the catalog record of acme's orders.
func (e *claimedDropEnv) record(t *testing.T) (database.DatabaseMeta, error) {
	t.Helper()
	cat, err := database.NewKVCatalog(e.catalog, nil)
	require.NoError(t, err)
	return cat.Get(t.Context(), "acme", "orders")
}

func (e *claimedDropEnv) requireNoRecord(t *testing.T) {
	t.Helper()
	_, err := e.record(t)
	var gone *database.NotFoundError
	require.ErrorAs(t, err, &gone)
}

// fill stores two keys in a database, and in a group two leases as well.
func (e *claimedDropEnv) fill(t *testing.T, tenantID, name string) {
	t.Helper()
	ns := tenant.ComposeNamespace(tenantID, name)
	for _, key := range []string{"a", "b"} {
		require.NoError(t, e.kv.Put(t.Context(), ns+key, []byte(tenantID+name+key)))
	}
	if e.group == nil {
		return
	}
	kv := service.NewMVCCKVService(e.group, 1, service.WithoutRevisionHistory())
	for range 2 {
		l, err := service.NewLeaseService(e.group, 1).Grant(t.Context(), 600)
		require.NoError(t, err)
		id := strconv.FormatInt(l.ID, 10)
		for _, key := range []string{service.InternalKeyPrefixSystem + "lease-owner/" + ns + id, ns + "leased" + id} {
			_, err := kv.PutWithLease(t.Context(), key, []byte("v"), l.ID)
			require.NoError(t, err)
		}
	}
}

// snapshot returns every key of the catalog's store and of the data store,
// and every lease.
func (e *claimedDropEnv) snapshot(t *testing.T) map[string]string {
	t.Helper()
	all := map[string]string{}
	keys, err := e.kv.ListAll(t.Context(), "")
	require.NoError(t, err)
	for _, key := range keys {
		value, err := e.kv.Get(t.Context(), key)
		require.NoError(t, err)
		all["data: "+key] = string(value)
	}
	require.NoError(t, e.catalog.Scan(t.Context(), "", func(key string, value []byte) error {
		all["catalog: "+key] = string(value)
		return nil
	}))
	for _, id := range e.leases(t) {
		all["lease: "+strconv.FormatInt(id, 10)] = ""
	}
	return all
}

func (e *claimedDropEnv) leases(t *testing.T) []int64 {
	t.Helper()
	if e.group == nil {
		return nil
	}
	leases, err := service.NewLeaseService(e.group, 1).Leases(t.Context())
	require.NoError(t, err)
	var ids []int64
	for _, l := range leases {
		ids = append(ids, l.ID)
	}
	return ids
}

// withNeighbours creates the databases next to acme's orders, and returns
// what the stores hold then.
func (e *claimedDropEnv) withNeighbours(t *testing.T, n *claimedDropNode) map[string]string {
	t.Helper()
	for _, neighbour := range [][2]string{{"acme", "orders2"}, {"globex", "orders"}} {
		n.create(t, neighbour[0], neighbour[1], database.BackendMemory)
		e.fill(t, neighbour[0], neighbour[1])
	}
	return e.snapshot(t)
}

// requireDropped requires that acme's orders is gone with its data and its
// leases, that only its fence and the counters the catalog keeps of every
// name it ever held are left, and that neighbours is untouched.
func (e *claimedDropEnv) requireDropped(t *testing.T, neighbours map[string]string, claim string) {
	t.Helper()
	e.requireNoRecord(t)
	left := e.snapshot(t)
	fence := "data: " + service.DropFenceKey("acme", "orders")
	require.Equal(t, "\x00dropped"+claim, left[fence])
	delete(left, fence)
	for _, counter := range []string{"__sys:dbgeneration/", "__sys:dbrevision/"} {
		key := "catalog: " + counter + "acme/orders"
		require.Contains(t, left, key)
		delete(left, key)
	}
	require.Equal(t, neighbours, left)
}

// claimedDropGroup is a replicated group: a real state machine that applies
// each proposal as its next entry.
type claimedDropGroup struct {
	service.Host
	unenforced bool // the group does not run the guarded-writes feature

	mu      sync.Mutex
	index   uint64
	machine *statemachine.KVStateMachine
}

func (g *claimedDropGroup) FeatureEnabled(uint64, feature.Feature) bool { return !g.unenforced }

func (g *claimedDropGroup) SyncPropose(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.index++
	results := make([]sm.Result, 1)
	err := g.machine.Update([]sm.Entry{{Index: g.index, Cmd: cmd}}, results)
	return results[0], err
}

func (g *claimedDropGroup) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return g.SyncPropose(ctx, shardID, cmd)
}

func (g *claimedDropGroup) SyncRead(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
	return g.machine.Lookup(query)
}

// claimedDropHost is the group as one node proposes to it.
type claimedDropHost struct {
	*claimedDropGroup
	node *claimedDropNode
}

func (h *claimedDropHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	if err := h.node.step(); err != nil {
		return sm.Result{}, err
	}
	return h.claimedDropGroup.SyncPropose(ctx, shardID, cmd)
}

func (h *claimedDropHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return h.SyncPropose(ctx, shardID, cmd)
}

// claimedDropCatalog is the catalog's store as one node writes to it.
type claimedDropCatalog struct {
	kvstore.AtomicKVStore
	node *claimedDropNode
}

func (c *claimedDropCatalog) HasGuardedBatch() bool {
	return !c.node.unguarded && kvstore.HasGuardedBatch(c.AtomicKVStore)
}

func (c *claimedDropCatalog) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := c.node.step(); err != nil {
		return false, err
	}
	return c.AtomicKVStore.PutIfAbsent(ctx, key, value)
}

func (c *claimedDropCatalog) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := c.node.step(); err != nil {
		return false, err
	}
	return c.AtomicKVStore.CompareAndSwap(ctx, key, expected, next)
}

func (c *claimedDropCatalog) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := c.node.step(); err != nil {
		return false, err
	}
	return c.AtomicKVStore.CompareAndDelete(ctx, key, expected)
}

func (c *claimedDropCatalog) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return c.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (c *claimedDropCatalog) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := c.node.step(); err != nil {
		return false, err
	}
	batch, ok := c.AtomicKVStore.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		return false, errors.ErrUnsupported
	}
	return batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

// Put and Delete carry no compare: neither a create nor a drop of a database
// writes to the catalog through them.
func (c *claimedDropCatalog) Put(context.Context, string, []byte) error { return errors.ErrUnsupported }

func (c *claimedDropCatalog) Delete(context.Context, string) error { return errors.ErrUnsupported }

// claimedDropBackend is the local engine as one node writes to it. It refuses
// the writes that carry no compare.
type claimedDropBackend struct {
	*database.StandaloneBackend
	node *claimedDropNode
}

func (b *claimedDropBackend) Put(context.Context, []byte, []byte) error { return errors.ErrUnsupported }

func (b *claimedDropBackend) Delete(context.Context, []byte) error { return errors.ErrUnsupported }

func (b *claimedDropBackend) DeleteRange(context.Context, []byte, []byte) error {
	return errors.ErrUnsupported
}

func (b *claimedDropBackend) Batch(context.Context, []database.BatchOp) error {
	return errors.ErrUnsupported
}

func (b *claimedDropBackend) PutIfAbsent(ctx context.Context, key, value []byte) (bool, error) {
	if err := b.node.step(); err != nil {
		return false, err
	}
	return b.StandaloneBackend.PutIfAbsent(ctx, key, value)
}

func (b *claimedDropBackend) CompareAndSwap(ctx context.Context, key, expected, next []byte) (bool, error) {
	if err := b.node.step(); err != nil {
		return false, err
	}
	return b.StandaloneBackend.CompareAndSwap(ctx, key, expected, next)
}

func (b *claimedDropBackend) CompareAndDelete(ctx context.Context, key, expected []byte) (bool, error) {
	if err := b.node.step(); err != nil {
		return false, err
	}
	return b.StandaloneBackend.CompareAndDelete(ctx, key, expected)
}

func (b *claimedDropBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := b.node.step(); err != nil {
		return false, err
	}
	return b.StandaloneBackend.PutAllIfAllUnchanged(ctx, guards, writes)
}

// The claim is replaced between two steps of a drop, before each write in
// turn. Every later step is refused, and what the database still has stays
// readable for the drop that took over, which finishes.
func TestManagerDropClaimed_SupersededClaimRefusedAtEveryStep(t *testing.T) {
	eachClaimedDropEnv(t, func(t *testing.T, open func() *claimedDropEnv) {
		for write := 1; ; write++ {
			e := open()
			first, second := e.node(t), e.node(t)
			neighbours := e.withNeighbours(t, first)
			incarnation := first.create(t, "acme", "orders", database.BackendMemory).Incarnation()
			e.fill(t, "acme", "orders")

			var left map[string]string
			first.writes = 0
			first.before = func(w int) error {
				if w == write {
					second.takeOver(t, e, incarnation, "claim-2")
					left = e.snapshot(t)
				}
				return nil
			}
			err := first.drop(t, incarnation, "claim-1")
			if left == nil {
				require.NoError(t, err)
				e.requireDropped(t, neighbours, "claim-1")
				require.Greater(t, write, 4, "the drop has a claim, a fence, a removal of data and one of its record")
				return
			}
			var superseded *database.DropSupersededError
			require.ErrorAs(t, err, &superseded, "write %d", write)
			require.Equal(t, left, e.snapshot(t), "the superseded drop wrote after write %d", write)
			meta, err := e.record(t)
			require.NoError(t, err)
			require.Equal(t, incarnation, meta.Incarnation)
			require.True(t, meta.Dropping)
			require.Equal(t, "claim-2", meta.DropClaim)

			require.NoError(t, second.drop(t, incarnation, "claim-2"))
			e.requireDropped(t, neighbours, "claim-2")
		}
	})
}

func TestManagerDropClaimed_OtherIncarnationOfTheNameIsNotFound(t *testing.T) {
	eachClaimedDropEnv(t, func(t *testing.T, open func() *claimedDropEnv) {
		e := open()
		n := e.node(t)
		old := n.create(t, "acme", "orders", database.BackendMemory).Incarnation()
		require.NoError(t, n.drop(t, old, "claim-1"))
		live := n.create(t, "acme", "orders", database.BackendMemory)
		e.fill(t, "acme", "orders")
		foreign := n.create(t, "globex", "orders", database.BackendMemory).Incarnation()
		e.fill(t, "globex", "orders")
		before := e.snapshot(t)

		for name, target := range map[string][3]string{
			"the incarnation dropped before":        {"acme", "orders", old},
			"no incarnation":                        {"acme", "orders", ""},
			"the incarnation another tenant has":    {"acme", "orders", foreign},
			"a name that holds nothing":             {"acme", "stock", live.Incarnation()},
			"a tenant that has no such incarnation": {"globex", "orders", live.Incarnation()},
		} {
			t.Run(name, func(t *testing.T) {
				for _, node := range []*claimedDropNode{n, e.node(t)} {
					err := node.DropClaimed(t.Context(), target[0], target[1], target[2], "claim-2")
					var notFound *database.NotFoundError
					require.ErrorAs(t, err, &notFound)
					assert.Equal(t, before, e.snapshot(t))
				}
			})
		}
		assert.False(t, live.Dropping())
		assert.Equal(t, database.StatusOpen, live.Status())
	})
}

// A node dies before each write of a drop in turn. The next drop finishes
// what it left, under the same claim or a later one.
func TestManagerDropClaimed_TakesOverADropLeftByADeadClaim(t *testing.T) {
	eachClaimedDropEnv(t, func(t *testing.T, open func() *claimedDropEnv) {
		for _, claim := range []string{"claim-1", "claim-2"} {
			for write := 1; ; write++ {
				e := open()
				dead, next := e.node(t), e.node(t)
				neighbours := e.withNeighbours(t, dead)
				incarnation := dead.create(t, "acme", "orders", database.BackendMemory).Incarnation()
				e.fill(t, "acme", "orders")

				dead.writes = 0
				dead.before = func(w int) error {
					if w >= write {
						return errNodeStopped
					}
					return nil
				}
				err := dead.drop(t, incarnation, "claim-1")
				if dead.writes < write {
					require.NoError(t, err)
					break
				}
				require.ErrorIs(t, err, errNodeStopped, "write %d", write)

				require.NoError(t, next.drop(t, incarnation, claim), "write %d", write)
				e.requireDropped(t, neighbours, claim)
				require.NotEqual(t, incarnation, next.create(t, "acme", "orders", database.BackendMemory).Incarnation())
			}
		}
	})
}

// What a drop removes on its own node it removes by name. A drop that was
// replaced before it gets there leaves the directory of the name alone, which
// by then can be the one of the database created again.
func TestManagerDropClaimed_LateStoreRemovalAfterRecreateIsRefused(t *testing.T) {
	// Each case is what happens between the removal of the shared data and
	// the removal on the node. It returns the incarnation the name has then.
	cases := map[string]func(t *testing.T, e *claimedDropEnv, late, second *claimedDropNode, incarnation string) string{
		"only the claim was replaced": func(t *testing.T, e *claimedDropEnv, _, second *claimedDropNode, incarnation string) string {
			second.takeOver(t, e, incarnation, "claim-2")
			return incarnation
		},
		"created again on another node": func(t *testing.T, _ *claimedDropEnv, _, second *claimedDropNode, incarnation string) string {
			require.NoError(t, second.drop(t, incarnation, "claim-2"))
			return second.create(t, "acme", "orders", database.BackendFile).Incarnation()
		},
		"created again and opened on this node": func(t *testing.T, _ *claimedDropEnv, late, second *claimedDropNode, incarnation string) string {
			require.NoError(t, second.drop(t, incarnation, "claim-2"))
			created := second.create(t, "acme", "orders", database.BackendFile).Incarnation()
			require.NoError(t, late.FollowCatalogRecord(t.Context(), "acme", "orders"))
			return created
		},
	}
	eachClaimedDropEnv(t, func(t *testing.T, open func() *claimedDropEnv) {
		for name, meanwhile := range cases {
			t.Run(name, func(t *testing.T) {
				e := open()
				late, second := e.node(t), e.node(t)
				db := late.create(t, "acme", "orders", database.BackendFile)
				e.fill(t, "acme", "orders")
				dir := db.DataDir()
				require.DirExists(t, dir)

				var current string
				var left map[string]string
				kept := filepath.Join(filepath.Dir(dir), "kept")
				late.reclaimer.reclaimed = func() {
					current = meanwhile(t, e, late, second, db.Incarnation())
					require.NoError(t, os.WriteFile(kept, []byte("kept"), 0o600))
					left = e.snapshot(t)
				}
				err := late.drop(t, db.Incarnation(), "claim-1")
				var superseded *database.DropSupersededError
				require.ErrorAs(t, err, &superseded)

				assert.DirExists(t, dir)
				assert.FileExists(t, kept, "the late drop removed the directory of the name")
				assert.Equal(t, left, e.snapshot(t))
				meta, err := e.record(t)
				require.NoError(t, err)
				assert.Equal(t, current, meta.Incarnation)
				if open, ok := late.Local("orders", "acme"); ok && open.Incarnation() != db.Incarnation() {
					assert.Equal(t, database.StatusOpen, open.Status(), "the late drop closed the database created again")
					require.NoError(t, open.Backend().Put(t.Context(), []byte("k"), []byte("v")))
				}
			})
		}
	})
}

// A drop whose compare would not be part of the write is refused before its
// first write.
func TestManagerDropClaimed_RefusedWithoutGuardedBatch(t *testing.T) {
	requireRefused := func(t *testing.T, e *claimedDropEnv, m *database.Manager, writes *int, created func()) {
		t.Helper()
		db, err := m.CreateForTenant(tenant.WithTenantID(t.Context(), "acme"),
			database.DatabaseConfig{Name: "orders", Backend: database.BackendMemory})
		require.NoError(t, err)
		created()
		e.fill(t, "acme", "orders")
		before := e.snapshot(t)
		*writes = 0

		var refused *tenant.ProvisionFenceUnavailableError
		err = m.DropClaimed(t.Context(), "acme", "orders", db.Incarnation(), "claim-1")
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, "acme", refused.TenantID)
		assert.Zero(t, *writes)
		assert.Equal(t, before, e.snapshot(t))
		assert.False(t, db.Dropping())
		assert.Equal(t, database.StatusOpen, db.Status())
		got, err := m.GetForTenant(tenant.WithTenantID(t.Context(), "acme"), "orders")
		require.NoError(t, err)
		assert.Same(t, db, got)
	}

	eachClaimedDropEnv(t, func(t *testing.T, open func() *claimedDropEnv) {
		t.Run("the catalog's store", func(t *testing.T) {
			e := open()
			n := e.node(t)
			// No create is possible in a store without a guarded batch, so
			// the store loses it once the database is there.
			requireRefused(t, e, n.Manager, &n.writes, func() { n.unguarded = true })
		})
		t.Run("the data store", func(t *testing.T) {
			e := open()
			if e.group != nil {
				e.group.unenforced = true
			} else {
				engine, err := file.New(t.TempDir())
				require.NoError(t, err)
				t.Cleanup(func() { _ = engine.Close() })
				e.local = database.NewStandaloneBackend(engine)
				e.kv = service.NewBackendKVService(e.local)
			}
			n := e.node(t)
			requireRefused(t, e, n.Manager, &n.writes, func() {})
		})
		t.Run("no reclaimer", func(t *testing.T) {
			e := open()
			n := &claimedDropNode{}
			requireRefused(t, e, e.manager(t, &claimedDropCatalog{AtomicKVStore: e.catalog, node: n}), &n.writes, func() {})
		})
	})
}
