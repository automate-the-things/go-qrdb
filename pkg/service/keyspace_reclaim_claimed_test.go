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

package service

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

var errDropStopped = errors.New("the node stopped")

// dropEnv is what the nodes of a cluster share: the catalog's store, and the
// store the databases have their data in, which is either a replicated group
// or a local engine.
type dropEnv struct {
	catalog *kvstoretest.GuardedMemoryStore
	host    *lateApplyHost
	local   *database.StandaloneBackend
	kv      KVServicer // the data store; its writes are never held
}

// replicatedDropEnv keeps the data in a group that has leases.
func replicatedDropEnv() *dropEnv {
	host := newLateApplyHost(groupMachines()["KVStateMachine"]())
	return &dropEnv{catalog: kvstoretest.NewGuardedMemoryStore(), host: host, kv: NewKVService(host, 1)}
}

// localDropEnv keeps the data in a local engine.
func localDropEnv() *dropEnv {
	local := database.NewStandaloneBackend(memory.NewStorage())
	return &dropEnv{catalog: kvstoretest.NewGuardedMemoryStore(), local: local, kv: NewBackendKVService(local)}
}

func dropEnvs() map[string]func() *dropEnv {
	return map[string]func() *dropEnv{"Replicated": replicatedDropEnv, "Local": localDropEnv}
}

// unclosedStore is a memory store, which has nothing to close.
type unclosedStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (unclosedStore) Close() error { return nil }

// dropNode is one node of the cluster. Each write it makes to the catalog or
// to a data store is counted, is announced to before, and can be held.
type dropNode struct {
	*database.Manager
	reclaimer *KeyspaceReclaimService

	before func(write int) error // nil lets every write through; an error stops it
	writes int
	held   bool

	hosts  []*lateApplyHost
	stores []*kvstoretest.LateStore
}

// node adds a node to the cluster, with a data directory of its own.
func (e *dropEnv) node(t *testing.T) *dropNode {
	t.Helper()
	n := &dropNode{}
	var kv ReclaimKV
	if e.host != nil {
		kv = n.group(t, e.host)
	} else {
		kv = NewBackendKVService(&steppedBackend{
			StandaloneBackend: e.local,
			writes:            n.store(kvstoretest.NewLateStore(database.NewBackendStorageAdapter(e.local))),
		})
	}
	catalog := n.store(kvstoretest.NewLateStore(unclosedStore{e.catalog}))
	catalog.AtomicKVStore = e.catalog
	cat, err := database.NewKVCatalog(catalog, nil)
	require.NoError(t, err)
	n.reclaimer = NewKeyspaceReclaimService(ReclaimTarget{KV: kv})
	n.Manager = database.NewManager(slog.New(slog.DiscardHandler), t.TempDir(), database.WithKeyspaceReclaimer(n.reclaimer))
	n.SetCatalog(cat)
	t.Cleanup(func() { _ = n.Close() })
	return n
}

// group returns host's group as the node writes to it.
func (n *dropNode) group(t *testing.T, host *lateApplyHost) *KVService {
	t.Helper()
	n.hosts = append(n.hosts, host)
	kv, ok := NewKVService(&steppedHost{lateApplyHost: host, node: n}, 1).(*KVService)
	require.True(t, ok)
	return kv
}

// store returns the store behind late as the node writes to it.
func (n *dropNode) store(late *kvstoretest.LateStore) *steppedStore {
	n.stores = append(n.stores, late)
	return &steppedStore{late: late, node: n}
}

func (n *dropNode) step() error {
	n.writes++
	if n.before == nil {
		return nil
	}
	return n.before(n.writes)
}

// hold makes the node's writes late from now on, the one announced included.
func (n *dropNode) hold() {
	n.held = true
	for _, s := range n.stores {
		s.Hold()
	}
}

// release delivers the node's late writes.
func (n *dropNode) release(t *testing.T) {
	t.Helper()
	n.held = false
	for _, h := range n.hosts {
		h.release(t)
	}
	for _, s := range n.stores {
		for _, outcome := range s.Release() {
			require.NoError(t, outcome.Err)
		}
	}
}

// dropLate runs a claimed drop of acme's orders whose write number write is
// late: the drop's caller gives up while it is on its way. It reports whether
// the drop has that many writes.
func (n *dropNode) dropLate(t *testing.T, incarnation, claim string, write int) bool {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	late := false
	n.before = func(w int) error {
		if w == write {
			late = true
			n.hold()
			cancel()
		}
		return nil
	}
	err := n.DropClaimed(ctx, "acme", "orders", incarnation, claim)
	if !late {
		require.NoError(t, err)
		return false
	}
	require.Error(t, err, "the drop reported success for a write that is still on its way")
	return true
}

// dropUntilFenced takes the drop of acme's orders over under claim, and stops
// at the first write after its fence.
func (n *dropNode) dropUntilFenced(t *testing.T, e *dropEnv, incarnation, claim string) {
	t.Helper()
	fence := string(dropFenceTombstoneFor(claim))
	n.before = func(int) error {
		marker, err := e.kv.Get(t.Context(), DropFenceKey("acme", "orders"))
		if err == nil && string(marker) == fence {
			return errDropStopped
		}
		return nil
	}
	require.Error(t, n.DropClaimed(t.Context(), "acme", "orders", incarnation, claim))
	n.before = nil
	meta, err := e.record(t)
	require.NoError(t, err)
	require.True(t, meta.Dropping)
	require.Equal(t, claim, meta.DropClaim, "the drop was not taken over")
	marker, err := e.kv.Get(t.Context(), DropFenceKey("acme", "orders"))
	require.NoError(t, err)
	require.Equal(t, fence, string(marker), "the fence was not taken over")
}

// record returns the catalog record of acme's orders.
func (e *dropEnv) record(t *testing.T) (database.DatabaseMeta, error) {
	t.Helper()
	cat, err := database.NewKVCatalog(e.catalog, nil)
	require.NoError(t, err)
	return cat.Get(t.Context(), "acme", "orders")
}

// put writes the pairs to the data store.
func (e *dropEnv) put(t *testing.T, pairs ...string) {
	t.Helper()
	for i := 0; i < len(pairs); i += 2 {
		require.NoError(t, e.kv.Put(t.Context(), pairs[i], []byte(pairs[i+1])))
	}
}

// snapshot returns everything in the catalog's store and in the data store.
func (e *dropEnv) snapshot(t *testing.T) map[string]string {
	t.Helper()
	all := map[string]string{}
	for key, value := range groupSnapshot(t, e.kv) {
		all["data: "+key] = value
	}
	require.NoError(t, e.catalog.Scan(t.Context(), "", func(key string, value []byte) error {
		all["catalog: "+key] = string(value)
		return nil
	}))
	return all
}

// leaseTo grants a lease to a database in the group behind host, as its lease
// view does, attaches one of the database's keys to it and returns its id.
func leaseTo(t *testing.T, host *lateApplyHost, tenantID, db string) int64 {
	t.Helper()
	l, err := NewLeaseService(host, 1).Grant(t.Context(), 600)
	require.NoError(t, err)
	ns := tenant.ComposeNamespace(tenantID, db)
	kv := NewMVCCKVService(host, 1, WithoutRevisionHistory())
	for _, key := range []string{leaseOwnerPrefix + ns + strconv.FormatInt(l.ID, 10), ns + "leased"} {
		_, err := kv.PutWithLease(t.Context(), key, []byte("v"), l.ID)
		require.NoError(t, err)
	}
	return l.ID
}

func leaseIDs(t *testing.T, host *lateApplyHost) []int64 {
	t.Helper()
	leases, err := NewLeaseService(host, 1).Leases(t.Context())
	require.NoError(t, err)
	ids := []int64{}
	for _, l := range leases {
		ids = append(ids, l.ID)
	}
	return ids
}

// steppedHost is a group as one node proposes to it.
type steppedHost struct {
	*lateApplyHost
	node *dropNode
}

func (h *steppedHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	if err := h.node.step(); err != nil {
		return sm.Result{}, err
	}
	if h.node.held {
		h.setHeld(true)
		defer h.setHeld(false)
	}
	return h.lateApplyHost.SyncPropose(ctx, shardID, cmd)
}

func (h *steppedHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return h.SyncPropose(ctx, shardID, cmd)
}

// steppedStore is a store as one node writes to it. Its reads are those of
// the embedded store.
type steppedStore struct {
	kvstore.AtomicKVStore
	late *kvstoretest.LateStore
	node *dropNode
}

func (s *steppedStore) HasGuardedBatch() bool { return s.late.HasGuardedBatch() }

func (s *steppedStore) Put(ctx context.Context, key string, value []byte) error {
	if err := s.node.step(); err != nil {
		return err
	}
	return s.late.Put(ctx, key, value)
}

func (s *steppedStore) Delete(ctx context.Context, key string) error {
	if err := s.node.step(); err != nil {
		return err
	}
	return s.late.Delete(ctx, key)
}

func (s *steppedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if err := s.node.step(); err != nil {
		return false, err
	}
	return s.late.PutIfAbsent(ctx, key, value)
}

func (s *steppedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := s.node.step(); err != nil {
		return false, err
	}
	return s.late.CompareAndSwap(ctx, key, expected, next)
}

func (s *steppedStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if err := s.node.step(); err != nil {
		return false, err
	}
	return s.late.CompareAndDelete(ctx, key, expected)
}

func (s *steppedStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return s.PutAllIfAllUnchanged(ctx, []kvstore.Guard{{Key: guardKey, Value: guardValue}}, writes)
}

func (s *steppedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := s.node.step(); err != nil {
		return false, err
	}
	return s.late.PutAllIfAllUnchanged(ctx, guards, writes)
}

// steppedBackend is a local engine as one node writes to it. It refuses the
// writes that carry no compare and that a claimed drop must not make.
type steppedBackend struct {
	*database.StandaloneBackend
	writes *steppedStore
}

func (b *steppedBackend) Put(ctx context.Context, key, value []byte) error {
	return b.writes.Put(ctx, string(key), value)
}

func (b *steppedBackend) Delete(ctx context.Context, key []byte) error {
	return b.writes.Delete(ctx, string(key))
}

func (b *steppedBackend) DeleteRange(context.Context, []byte, []byte) error {
	return errors.ErrUnsupported
}

func (b *steppedBackend) Batch(context.Context, []database.BatchOp) error {
	return errors.ErrUnsupported
}

func (b *steppedBackend) PutIfAbsent(ctx context.Context, key, value []byte) (bool, error) {
	return b.writes.PutIfAbsent(ctx, string(key), value)
}

func (b *steppedBackend) CompareAndSwap(ctx context.Context, key, expected, next []byte) (bool, error) {
	return b.writes.CompareAndSwap(ctx, string(key), expected, next)
}

func (b *steppedBackend) CompareAndDelete(ctx context.Context, key, expected []byte) (bool, error) {
	return b.writes.CompareAndDelete(ctx, string(key), expected)
}

func (b *steppedBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return b.writes.PutAllIfAllUnchanged(ctx, guards, writes)
}

// createDatabase creates a database that keeps nothing outside the shared
// store, and returns its incarnation.
func (n *dropNode) createDatabase(t *testing.T, tenantID, name string) string {
	t.Helper()
	db, err := n.CreateForTenant(tenant.WithTenantID(t.Context(), tenantID),
		database.DatabaseConfig{Name: name, Backend: database.BackendMemory, Replicas: 3})
	require.NoError(t, err)
	require.NotEmpty(t, db.Incarnation())
	return db.Incarnation()
}

// The catalog record of a database is what a later drop finds it by, so it
// goes only when no lease of the database is left: a lease without a record
// would delete, when it expires, the keys of a database created again. A
// local engine has no leases.
func TestReclaimDatabaseKeyspace_CatalogRecordOutlivesItsLeases(t *testing.T) {
	drops := map[string]func(ctx context.Context, n *dropNode, incarnation string) error{
		"DropClaimed": func(ctx context.Context, n *dropNode, incarnation string) error {
			return n.DropClaimed(ctx, "acme", "orders", incarnation, "claim-1")
		},
		"DropForTenant": func(ctx context.Context, n *dropNode, _ string) error {
			return n.DropForTenant(tenant.WithTenantID(ctx, "acme"), "orders")
		},
	}
	// Each shape returns the group that holds the leases, and which of them
	// are the database's.
	shapes := map[string]func(t *testing.T, e *dropEnv, n *dropNode) (*lateApplyHost, []int64){
		"in a shared store": func(t *testing.T, e *dropEnv, _ *dropNode) (*lateApplyHost, []int64) {
			leaseTo(t, e.host, "acme", "stock")
			leaseTo(t, e.host, "globex", "orders")
			return e.host, []int64{leaseTo(t, e.host, "acme", "orders"), leaseTo(t, e.host, "acme", "orders")}
		},
		"in a store of its own": func(t *testing.T, _ *dropEnv, n *dropNode) (*lateApplyHost, []int64) {
			shard := newTransferGroup()
			n.reclaimer.SetStoreResolver(&dedicatedRaftResolver{shard: n.group(t, shard)})
			var ids []int64
			for range 2 {
				l, err := NewLeaseService(shard, 1).Grant(t.Context(), 600)
				require.NoError(t, err)
				ids = append(ids, l.ID)
			}
			return shard, ids
		},
	}
	for shape, open := range shapes {
		for name, drop := range drops {
			t.Run(shape+"/"+name, func(t *testing.T) {
				e := replicatedDropEnv()
				n := e.node(t)
				group, owned := open(t, e, n)
				incarnation := n.createDatabase(t, "acme", "orders")
				all := leaseIDs(t, group)
				var others []int64
				for _, id := range all {
					if !slices.Contains(owned, id) {
						others = append(others, id)
					}
				}
				requireOutlived := func() {
					var gone *database.NotFoundError
					if _, err := e.record(t); err != nil {
						require.ErrorAs(t, err, &gone)
						require.ElementsMatch(t, others, leaseIDs(t, group), "the record went before the leases")
					}
				}

				// The second lease cannot be revoked: the record stays.
				failed := false
				n.before = func(int) error {
					requireOutlived()
					if !failed && len(leaseIDs(t, group)) == len(all)-1 {
						failed = true
						return errDropStopped
					}
					return nil
				}
				require.Error(t, drop(t.Context(), n, incarnation))
				require.True(t, failed, "no lease was revoked on its own")
				meta, err := e.record(t)
				require.NoError(t, err, "the record went with a lease left")
				// Only DropForTenant puts the database back.
				assert.Equal(t, name == "DropClaimed", meta.Dropping)
				assert.Len(t, leaseIDs(t, group), len(all)-1)

				// The next drop finishes, and takes the database's leases only.
				require.NoError(t, drop(t.Context(), n, incarnation))
				var gone *database.NotFoundError
				_, err = e.record(t)
				require.ErrorAs(t, err, &gone)
				assert.ElementsMatch(t, others, leaseIDs(t, group))
			})
		}
	}
}

// homeStores routes acme's collections and its log marker to a home of its
// own. The marker is handed out as a store that only forwards to the home.
type homeStores struct {
	home ReclaimKV
	open int
}

func (r *homeStores) ReclaimTarget(context.Context, string) (ReclaimTarget, bool, error) {
	return ReclaimTarget{}, false, nil
}

func (r *homeStores) FenceTarget(context.Context, string, string, string) (FenceStore, bool, error) {
	return FenceStore{}, false, nil
}

func (r *homeStores) LogFenceTarget(context.Context, string, string, string) (FenceStore, bool, error) {
	return FenceStore{KV: struct{ ReclaimKV }{r.home}}, true, nil
}

func (r *homeStores) HomeReclaimTarget(context.Context, string) (ReclaimTarget, func(), bool, error) {
	r.open++
	return ReclaimTarget{KV: r.home}, func() { r.open-- }, true, nil
}

// A claimed drop deletes the database's collections from the tenant's home
// under the marker of the home: whichever of its writes is late, none takes
// effect on the database created again under the name.
func TestReclaimDatabaseKeyspace_ClaimedDropReclaimsTheHome(t *testing.T) {
	document := tenant.ComposeNamespace("acme", "orders") + collectionDataPrefix + "invoices/1"
	for write := 1; ; write++ {
		e := replicatedDropEnv()
		host := newLateApplyHost(groupMachines()["KVStateMachine"]())
		home := NewKVService(host, 1)
		var stores []*homeStores
		node := func() *dropNode {
			n := e.node(t)
			r := &homeStores{home: n.group(t, host)}
			n.reclaimer.SetStoreResolver(r)
			stores = append(stores, r)
			return n
		}
		first, second := node(), node()
		incarnation := second.createDatabase(t, "acme", "orders")
		require.NoError(t, home.Put(t.Context(), document, []byte("old")))

		late := first.dropLate(t, incarnation, "claim-1", write)
		if late {
			if _, err := e.record(t); err == nil {
				require.NoError(t, second.DropClaimed(t.Context(), "acme", "orders", incarnation, "claim-2"))
			}
		}
		_, err := home.Get(t.Context(), document)
		var gone *KeyNotFoundError
		require.ErrorAs(t, err, &gone, "write %d: the home keeps the dropped database's document", write)
		for _, r := range stores {
			require.Zero(t, r.open, "a home was left open")
		}
		if !late {
			require.Greater(t, write, 1)
			return
		}

		node().createDatabase(t, "acme", "orders")
		require.NoError(t, home.Put(t.Context(), document, []byte("new")))
		before, homeBefore := e.snapshot(t), groupSnapshot(t, home)
		first.release(t)
		require.Equal(t, before, e.snapshot(t), "late write %d", write)
		require.Equal(t, homeBefore, groupSnapshot(t, home), "late write %d", write)
	}
}

// A home whose engine compares nothing inside a write refuses the claimed
// drop before anything is written.
func TestReclaimDatabaseKeyspace_ClaimedDropRefusedWithoutAComparingHome(t *testing.T) {
	e := replicatedDropEnv()
	n := e.node(t)
	home := NewKVService(newLateApplyHost(groupMachines()["KVStateMachine"]()), 1)
	n.reclaimer.SetStoreResolver(&homeStores{home: struct{ ReclaimKV }{home}})
	incarnation := n.createDatabase(t, "acme", "orders")
	before, homeBefore := e.snapshot(t), groupSnapshot(t, home)

	err := n.DropClaimed(t.Context(), "acme", "orders", incarnation, "claim-1")
	var unavailable *tenant.ProvisionFenceUnavailableError
	require.ErrorAs(t, err, &unavailable)
	require.Equal(t, before, e.snapshot(t))
	require.Equal(t, homeBefore, groupSnapshot(t, home))
}
