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
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// undoEnvs returns, for each engine, the store that holds the tenant's keys
// of node n. It is a store the cleanup stamps: the system group, or a local
// engine that also has the catalog.
func undoEnvs() map[string]func(t *testing.T, n *transferNode) *dropEnv {
	return map[string]func(t *testing.T, n *transferNode) *dropEnv{
		"Replicated": func(t *testing.T, n *transferNode) *dropEnv {
			t.Helper()
			host, ok := n.system.host.(*lateApplyHost)
			require.True(t, ok)
			return &dropEnv{catalog: n.catalog, host: host, kv: n.system}
		},
		"Local": func(t *testing.T, n *transferNode) *dropEnv {
			t.Helper()
			e := localDropEnv()
			n.catalogIn(t, e.local)
			return e
		},
	}
}

// localCatalogStore is a local engine as the catalog's store. The engine has
// no indexes, which the memory store refuses to serve too.
type localCatalogStore struct {
	*database.BackendStorageAdapter
	indexless
}

type indexless struct{ kvstore.KVStore }

// catalogIn moves the node's catalog, which is still empty, to backend.
func (n *transferNode) catalogIn(t *testing.T, backend database.Backend) {
	t.Helper()
	store := localCatalogStore{database.NewBackendStorageAdapter(backend), indexless{n.catalog}}
	cat, err := database.NewKVCatalog(store, nil)
	require.NoError(t, err)
	n.databases.SetCatalog(cat)
	n.store.Catalog, n.store.CatalogStore = cat, store
}

// abandonEmptyImport leaves an import of acme that gave up before it restored
// a database.
func (n *transferNode) abandonEmptyImport(t *testing.T) {
	t.Helper()
	_, err := n.importTenant(t, func(context.Context) error { return errTransferTest })
	require.ErrorIs(t, err, errTransferTest)
	n.requireProvisioning(t)
}

// claimUndo takes acme's fence over for an undo. The context is that of the
// cleanup, which UndoCreateTenant finds its claim in.
func (n *transferNode) claimUndo(t *testing.T) (context.Context, *undoStamper) {
	t.Helper()
	st, err := newUndoStamper(t.Context(), &ProvisionCleanup{Store: n.store}, "acme")
	require.NoError(t, err)
	ctx := context.WithValue(t.Context(), (*tenant.ProvisionStamper)(nil), tenant.ProvisionStamper(st))
	requireCleanupRefused(t, n.tenants.ProvisionCleanupRefused(ctx, "acme"))
	require.True(t, heldByCleanup(st.claim), "stamped %s", st.claim)
	return ctx, st
}

// reclaimWith makes the tenant service reclaim with r.
func (n *transferNode) reclaimWith(t *testing.T, r tenant.KeyspaceReclaimer) {
	t.Helper()
	wiring, ok := n.tenants.TenantServicer.(tenant.TeardownWiring)
	require.True(t, ok)
	wiring.SetDatabaseLister(n.databases)
	wiring.SetKeyspaceReclaimer(r)
}

// tenantKeys returns one key of the tenant in each of its key ranges.
func tenantKeys(tenantID string) []string {
	var keys []string
	for _, prefix := range TenantKeyPrefixes(tenantID) {
		keys = append(keys, prefix+"k")
	}
	return keys
}

// putTenant gives the tenant value in each of its key ranges.
func (e *dropEnv) putTenant(t *testing.T, tenantID, value string) {
	t.Helper()
	for _, key := range tenantKeys(tenantID) {
		e.put(t, key, value)
	}
}

// requireTenant proves that each of the tenant's keys has value, or that none
// is there when value is empty.
func (e *dropEnv) requireTenant(t *testing.T, tenantID, value string) {
	t.Helper()
	all := e.snapshot(t)
	for _, key := range tenantKeys(tenantID) {
		if value == "" {
			require.NotContains(t, all, "data: "+key)
			continue
		}
		require.Equal(t, value, all["data: "+key], "%s", key)
	}
}

// undoLate undoes acme, with write number write of its reclamation late: the
// undo's caller gives up while it is on its way. It reports whether the
// reclamation has that many writes.
func (n *transferNode) undoLate(t *testing.T, late *dropNode, write int) bool {
	t.Helper()
	claimed, _ := n.claimUndo(t)
	ctx, cancel := context.WithCancel(claimed)
	defer cancel()
	held := false
	late.before = func(w int) error {
		if w == write {
			held = true
			late.hold()
			cancel()
		}
		return nil
	}
	n.reclaimWith(t, late.reclaimer)
	err := n.tenants.UndoCreateTenant(ctx, "acme")
	if !held {
		require.NoError(t, err)
		return false
	}
	require.Error(t, err, "the undo reported success for a write that is still on its way")
	return true
}

// A reclamation whose caller gave up can still have a write on its way.
// Whichever write that is, once another cleanup has the tenant it changes
// nothing: not what the other cleanup still has to remove, and not the data of
// a tenant created again under the id.
func TestProvisionCleanup_LateTenantReclaimIsRefused(t *testing.T) {
	for engine, open := range undoEnvs() {
		for _, meanwhile := range []string{"nothing", "taken over", "created again"} {
			t.Run(engine+"/"+meanwhile, func(t *testing.T) {
				write := 1
				for lateReclaim(t, open, meanwhile, write) {
					write++
				}
				assert.GreaterOrEqual(t, write-1, len(TenantKeyPrefixes("acme")), "a key range was not reclaimed by a write of its own")
			})
		}
	}
}

// lateReclaim releases write number write of a reclamation after what
// happened meanwhile. It returns false when the reclamation has fewer writes.
func lateReclaim(t *testing.T, open func(*testing.T, *transferNode) *dropEnv, meanwhile string, write int) bool {
	t.Helper()
	n := newTransferNode(t)
	e := open(t, n)
	n.abandonEmptyImport(t)
	e.putTenant(t, "acme", "old")
	e.putTenant(t, "globex", "other")

	late := e.node(t)
	if !n.undoLate(t, late, write) {
		e.requireTenant(t, "acme", "")
		e.requireTenant(t, "globex", "other")
		return false
	}

	var next context.Context
	switch meanwhile {
	case "nothing":
		// The write is a real one: with no other cleanup it lands.
		before := e.snapshot(t)
		late.release(t)
		require.NotEqual(t, before, e.snapshot(t), "write %d changes nothing", write)
		return true
	case "taken over":
		next, _ = n.claimUndo(t)
	case "created again":
		ctx, _ := n.claimUndo(t)
		n.reclaimWith(t, e.node(t).reclaimer)
		require.NoError(t, n.tenants.UndoCreateTenant(ctx, "acme"))
		n.requireNoTenant(t)
		// The node keeps its users in a store the undo does not reclaim.
		deps := newOnboardingDeps(t)
		deps.Tenants = n.tenants
		n.store.Onboarding = NewTenantOnboardingService(deps)
		_, err := n.importTenant(t, noRestore)
		require.NoError(t, err)
		n.requireActive(t)
		e.putTenant(t, "acme", "new")
	}

	before := e.snapshot(t)
	late.release(t)
	require.Equal(t, before, e.snapshot(t), "write %d landed", write)

	if next == nil {
		e.requireTenant(t, "acme", "new")
	} else {
		n.reclaimWith(t, e.node(t).reclaimer)
		require.NoError(t, n.tenants.UndoCreateTenant(next, "acme"))
		n.requireNoTenant(t)
		e.requireTenant(t, "acme", "")
	}
	e.requireTenant(t, "globex", "other")
	return true
}

// guardedWrites records the writes made after the claim of a cleanup, and
// which of them do not compare acme's stamp with that claim.
type guardedWrites struct {
	mu        sync.Mutex
	claim     []byte // nil before the claim
	seen      map[string]int
	unguarded []string
}

func (g *guardedWrites) claimed(claim []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.claim, g.seen = claim, map[string]int{}
}

// add records a write to store. compares gets the claim.
func (g *guardedWrites) add(store, write string, compares func(claim []byte) bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.claim == nil {
		return
	}
	g.seen[store]++
	if !compares(g.claim) {
		g.unguarded = append(g.unguarded, store+": "+write)
	}
}

// guardedWritesHost forwards to a group and records each proposal.
type guardedWritesHost struct {
	*lateApplyHost
	name   string
	writes *guardedWrites
}

func (h *guardedWritesHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	h.writes.add(h.name, string(cmd), func(claim []byte) bool {
		return cmd[0] == protocol.OpGuarded &&
			bytes.Contains(cmd, []byte(ProvisionStampKey("acme"))) && bytes.Contains(cmd, claim)
	})
	return h.lateApplyHost.SyncPropose(ctx, shardID, cmd)
}

func (h *guardedWritesHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return h.SyncPropose(ctx, shardID, cmd)
}

// guardedWritesBackend forwards to a local engine and records each write.
type guardedWritesBackend struct {
	*database.StandaloneBackend
	writes *guardedWrites
}

func (b *guardedWritesBackend) plain(write string, key []byte) {
	b.writes.add("local", write+" "+string(key), func([]byte) bool { return false })
}

func (b *guardedWritesBackend) Put(ctx context.Context, key, value []byte) error {
	b.plain("Put", key)
	return b.StandaloneBackend.Put(ctx, key, value)
}

func (b *guardedWritesBackend) Delete(ctx context.Context, key []byte) error {
	b.plain("Delete", key)
	return b.StandaloneBackend.Delete(ctx, key)
}

func (b *guardedWritesBackend) DeleteRange(ctx context.Context, start, end []byte) error {
	b.plain("DeleteRange", start)
	return b.StandaloneBackend.DeleteRange(ctx, start, end)
}

func (b *guardedWritesBackend) Batch(ctx context.Context, ops []database.BatchOp) error {
	b.plain("Batch", nil)
	return b.StandaloneBackend.Batch(ctx, ops)
}

func (b *guardedWritesBackend) PutIfAbsent(ctx context.Context, key, value []byte) (bool, error) {
	b.plain("PutIfAbsent", key)
	return b.StandaloneBackend.PutIfAbsent(ctx, key, value)
}

func (b *guardedWritesBackend) CompareAndDelete(ctx context.Context, key, expected []byte) (bool, error) {
	b.plain("CompareAndDelete", key)
	return b.StandaloneBackend.CompareAndDelete(ctx, key, expected)
}

// CompareAndSwap of the stamp itself is the compare every other write
// carries.
func (b *guardedWritesBackend) CompareAndSwap(ctx context.Context, key, expected, next []byte) (bool, error) {
	b.writes.add("local", "CompareAndSwap "+string(key), func(claim []byte) bool {
		return string(key) == ProvisionStampKey("acme") && bytes.Equal(expected, claim)
	})
	return b.StandaloneBackend.CompareAndSwap(ctx, key, expected, next)
}

func (b *guardedWritesBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	b.writes.add("local", "PutAllIfAllUnchanged", func(claim []byte) bool {
		for _, guard := range guards {
			if guard.Key == ProvisionStampKey("acme") && bytes.Equal(guard.Value, claim) {
				return true
			}
		}
		return false
	})
	return b.StandaloneBackend.PutAllIfAllUnchanged(ctx, guards, writes)
}

// recorded returns host's group as a service whose proposals are recorded
// under name.
func (g *guardedWrites) recorded(t *testing.T, name string, host *lateApplyHost) *KVService {
	t.Helper()
	kv, ok := NewKVService(&guardedWritesHost{lateApplyHost: host, name: name, writes: g}, 1).(*KVService)
	require.True(t, ok)
	return kv
}

// group is the machine of a new transfer group that has the indexes x too.
func (x *namedIndexes) group() groupMachine {
	ctx := context.Background()
	m := statemachine.NewFastStateMachine(1, 1, memory.NewStorage(),
		statemachine.WithMVCCStore(&revisionedStore{history: map[string][]*KeyValue{}}),
		statemachine.WithLeaseManager(&grantedLeases{leases: map[int64]int64{}}),
		statemachine.WithIndexManager(x))
	return groupMachine{
		update: func(e []sm.Entry, r []sm.Result) error { return m.Update(ctx, e, r) },
		lookup: func(q interface{}) (interface{}, error) { return m.Lookup(ctx, q) },
	}
}

// namedIndexes keeps the names of the indexes and nothing else of them.
type namedIndexes struct {
	statemachine.IndexManager
	mu    sync.Mutex
	names map[string]bool
}

func (x *namedIndexes) CreateIndex(name, _ string, _ protocol.IndexCreateOptions) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.names[name] = true
	return nil
}

func (x *namedIndexes) DropIndex(name string, _ protocol.IndexDropOptions) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	delete(x.names, name)
	return nil
}

// droppedByProposal drops an index with a proposal to the group, and lists
// the names from the group's own indexes.
type droppedByProposal struct {
	IndexServicer
	names *namedIndexes
}

func (d *droppedByProposal) ListIndexes(context.Context) ([]string, error) {
	d.names.mu.Lock()
	defer d.names.mu.Unlock()
	return slices.Sorted(maps.Keys(d.names.names)), nil
}

// From the claim on, each write of the undo to a store other than the tenant
// records' compares the stamp in the write itself.
func TestProvisionCleanup_EveryProposalIsGuarded(t *testing.T) {
	// Each engine returns where the tenant's keys are, as the undo writes to
	// them, and the stores the undo must have written to.
	engines := map[string]func(t *testing.T, n *transferNode, w *guardedWrites) (*dropEnv, ReclaimTarget, []string){
		"Replicated": func(t *testing.T, n *transferNode, _ *guardedWrites) (*dropEnv, ReclaimTarget, []string) {
			t.Helper()
			system, ok := n.store.System.(*KVService)
			require.True(t, ok)
			host, ok := n.system.host.(*lateApplyHost)
			require.True(t, ok)
			names := &namedIndexes{names: map[string]bool{}}
			host.machine = names.group()
			indexes := &droppedByProposal{IndexServicer: NewIndexService(system.host, 1), names: names}
			require.NoError(t, indexes.CreateIndex(t.Context(), TenantIndexNamePrefixes("acme")[0]+"by_region", "region", IndexConfig{}))
			return &dropEnv{catalog: n.catalog, kv: n.system}, ReclaimTarget{KV: system, Index: indexes}, []string{"system", "home"}
		},
		"Local": func(t *testing.T, n *transferNode, w *guardedWrites) (*dropEnv, ReclaimTarget, []string) {
			t.Helper()
			e := localDropEnv()
			backend := &guardedWritesBackend{StandaloneBackend: e.local, writes: w}
			n.catalogIn(t, backend)
			return e, ReclaimTarget{KV: NewBackendKVService(backend)}, []string{"system", "home", "local"}
		},
	}
	for engine, open := range engines {
		t.Run(engine, func(t *testing.T) {
			n, w := newTransferNode(t), &guardedWrites{}
			host, ok := n.system.host.(*lateApplyHost)
			require.True(t, ok)
			n.store.System = w.recorded(t, "system", host)
			home := w.recorded(t, "home", newTransferGroup())
			n.store.Home = func(context.Context, string) (ReclaimKV, error) { return home, nil }
			e, target, stores := open(t, n, w)
			n.reclaimWith(t, NewKeyspaceReclaimService(target))
			n.abandonEmptyImport(t)
			e.putTenant(t, "acme", "old")
			e.putTenant(t, "globex", "other")

			ctx, st := n.claimUndo(t)
			w.claimed(st.claim)
			require.NoError(t, n.tenants.UndoCreateTenant(ctx, "acme"))

			assert.Empty(t, w.unguarded)
			for _, store := range stores {
				assert.Positive(t, w.seen[store], "the undo wrote nothing to %s", store)
			}
			n.requireNoTenant(t)
			e.requireTenant(t, "acme", "")
			e.requireTenant(t, "globex", "other")
			if target.Index != nil {
				names, err := target.Index.ListIndexes(t.Context())
				require.NoError(t, err)
				assert.Empty(t, names)
			}
			for _, kv := range []ReclaimKV{n.system, home} {
				value, _, err := readMarker(t.Context(), kv, ProvisionStampKey("acme"))
				require.NoError(t, err)
				assert.Contains(t, string(value), "released")
			}
		})
	}
}

func TestUndoStamper_Release(t *testing.T) {
	released := []byte(`{"holder":"released"}`)
	open := func(t *testing.T) (*transferNode, *KVService, *undoStamper) {
		t.Helper()
		n := newTransferNode(t)
		home := n.withHome(t)
		n.abandonEmptyImport(t)
		_, st := n.claimUndo(t)
		n.requireClaimed(t, home)
		return n, home, st
	}

	t.Run("the home's stamps and the lasting ones apart", func(t *testing.T) {
		n, home, st := open(t)
		claim := string(st.claim)
		// Repeated, because the outcome of a swap may be unknown.
		for range 2 {
			require.NoError(t, st.Release(t.Context(), "acme", st.claim, released, true))
			assert.Equal(t, []string{claim, claim, string(released)}, n.stamps(t, home))
		}
		for range 2 {
			require.NoError(t, st.Release(t.Context(), "acme", st.claim, released, false))
			assert.Equal(t, []string{string(released), string(released), string(released)}, n.stamps(t, home))
		}
	})
	t.Run("a successor's stamps stay", func(t *testing.T) {
		n, home, st := open(t)
		n.claimUndo(t)
		successor := n.requireClaimed(t, home)
		require.NotEqual(t, string(st.claim), successor)
		for _, ofHome := range []bool{true, false} {
			requireSuperseded(t, st.Release(t.Context(), "acme", st.claim, released, ofHome))
			assert.Equal(t, successor, n.requireClaimed(t, home))
		}
	})
	t.Run("no claim", func(t *testing.T) {
		n, home, st := open(t)
		before := n.stamps(t, home)
		var guard *WriteGuardError
		require.ErrorAs(t, st.Release(t.Context(), "acme", nil, released, false), &guard)
		assert.Equal(t, before, n.stamps(t, home))
	})
	t.Run("a store that fails", func(t *testing.T) {
		_, _, st := open(t)
		failing := &failingStamp{err: errTransferTest}
		st.groups = []stampRecord{{store: failing, read: failing.read}}
		st.home = nil
		require.ErrorIs(t, st.Release(t.Context(), "acme", st.claim, released, false), errTransferTest)
		failing.swaps = true
		require.ErrorIs(t, st.Release(t.Context(), "acme", st.claim, released, false), errTransferTest)
	})
}

// failingStamp is a store whose swap fails, or, with swaps set, loses and
// cannot be read afterwards.
type failingStamp struct {
	err   error
	swaps bool
}

func (*failingStamp) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, errors.ErrUnsupported
}

func (f *failingStamp) CompareAndSwap(context.Context, string, []byte, []byte) (bool, error) {
	if f.swaps {
		return false, nil
	}
	return false, f.err
}

func (f *failingStamp) read(context.Context) ([]byte, error) { return nil, f.err }

func TestUndoStamper_Guard(t *testing.T) {
	n := newTransferNode(t)
	n.abandonEmptyImport(t)
	unclaimed, err := newUndoStamper(t.Context(), &ProvisionCleanup{Store: n.store}, "acme")
	require.NoError(t, err)
	ctx, guard, err := unclaimed.Guard(t.Context(), "acme")
	require.NoError(t, err)
	assert.Empty(t, guard)
	assert.Nil(t, stampedClaim(ctx, "acme"))

	_, st := n.claimUndo(t)
	ctx, guard, err = st.Guard(t.Context(), "acme")
	require.NoError(t, err)
	assert.Equal(t, kvstore.Guard{Key: ProvisionStampKey("acme"), Value: st.claim}, guard)
	assert.Equal(t, st.claim, stampedClaim(ctx, "acme"))
	assert.Nil(t, stampedClaim(ctx, "globex"))
}

// Without the compare in the write nothing is claimed and nothing is deleted.
func TestProvisionCleanup_UndoNeedsAStoreThatCompares(t *testing.T) {
	unavailable := func(t *testing.T, err error) {
		t.Helper()
		var refused *tenant.ProvisionFenceUnavailableError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, "acme", refused.TenantID)
	}
	t.Run("the claim", func(t *testing.T) {
		n := newTransferNode(t)
		n.abandonEmptyImport(t)
		plainSystem, plainHome := *n.store, *n.store
		plainSystem.System = struct{ ReclaimKV }{n.system}
		plainHome.Home = func(context.Context, string) (ReclaimKV, error) { return struct{ ReclaimKV }{n.system}, nil }
		for _, store := range []*TenantTransferStore{&plainSystem, &plainHome} {
			_, err := newUndoStamper(t.Context(), &ProvisionCleanup{Store: store}, "acme")
			unavailable(t, err)
		}
	})
	t.Run("the reclamation", func(t *testing.T) {
		n := newTransferNode(t)
		n.abandonEmptyImport(t)
		e := &dropEnv{catalog: n.catalog, kv: n.system}
		e.putTenant(t, "acme", "old")
		ctx, _ := n.claimUndo(t)
		n.reclaimWith(t, NewKeyspaceReclaimService(ReclaimTarget{KV: struct{ ReclaimKV }{n.system}}))
		unavailable(t, n.tenants.UndoCreateTenant(ctx, "acme"))
		e.requireTenant(t, "acme", "old")

		// The undo can be finished where the store compares.
		n.reclaimWith(t, NewKeyspaceReclaimService(ReclaimTarget{KV: n.system}))
		require.NoError(t, n.tenants.UndoCreateTenant(ctx, "acme"))
		e.requireTenant(t, "acme", "")
		n.requireNoTenant(t)
	})
}

// A database that remains refuses the undo, and its data and record stay.
func TestProvisionCleanup_UndoRefusesRemainingDatabases(t *testing.T) {
	n := newTransferNode(t)
	n.abandonImport(t)
	ctx, _ := n.claimUndo(t)
	n.reclaimWith(t, NewKeyspaceReclaimService(ReclaimTarget{KV: n.system}))
	err := n.tenants.UndoCreateTenant(ctx, "acme")
	require.Error(t, err)
	require.True(t, strings.Contains(err.Error(), "orders"), "%v", err)
	n.requireImported(t)
}
