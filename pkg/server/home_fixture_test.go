package server

import (
	"context"
	"sort"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// testHomeOptions gives the tenants ids each a real standalone home (its own
// barrier, its own store) and returns the registry options that serve their
// databases and vectors from those homes, plus the homes themselves.
func testHomeOptions(t *testing.T, ids ...string) ([]RESTRegistryOption, *LocalHomeEngines) {
	t.Helper()
	homes, vectors := newTestHomes(t, homeTestRegistry(t, ids...), t.TempDir(), 8)
	return []RESTRegistryOption{withLocalHomeEngines(homes), withTenantVectors(vectors)}, homes
}

// raftTestHomes builds a Raft node's homes for barrier tenants ids: one home
// group per tenant on a single-replica host with a multiplex log DB, and the
// per-tenant vector stores at each tenant's data root.
func raftTestHomes(t *testing.T, ids ...string) (*RaftBackendFactory, *TenantVectors, *seal.BarrierRegistry, map[string]string) {
	t.Helper()
	host, mux := newSharedTestHostAt(t, t.TempDir(), newTestSystemBarrier(t))
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })
	roots := map[string]string{}
	for i, id := range ids {
		root, _ := registerVolumeTenant(t, reg, id)
		src.add(id, database.TenantHomeName, uint64(2600+i), root)
		roots[id] = root
	}
	vectors := NewTenantVectors(TenantVectorsConfig{
		Barriers: reg,
		DataRoot: func(_ context.Context, id string) (string, error) { return roots[id], nil },
		MaxOpen:  8,
		Logger:   volTestLogger(),
	})
	t.Cleanup(func() { _ = vectors.CloseAll() })
	return f, vectors, reg, roots
}

// homeRawKeys lists every raw key of the stores of the homes of ids, opening
// each home first.
func homeRawKeys(t *testing.T, homes *LocalHomeEngines, ids ...string) []string {
	t.Helper()
	var out []string
	for _, id := range ids {
		mustServices(t, homes, id)
		homes.mu.Lock()
		h := homes.homes[id]
		homes.mu.Unlock()
		if h == nil || h.stg == nil {
			t.Fatalf("home of %s is not open", id)
		}
		out = append(out, rawKeysOf(t, h.stg)...)
	}
	sort.Strings(out)
	return out
}

// homeKVKeys lists every key of the KV stores of the homes of ids.
func homeKVKeys(t *testing.T, homes *LocalHomeEngines, ids ...string) []string {
	t.Helper()
	var out []string
	for _, id := range ids {
		out = append(out, listKeys(t, mustServices(t, homes, id).KV)...)
	}
	sort.Strings(out)
	return out
}

// twoTenantHomeCollectionRegistry is a registry whose tenants tenant-a and
// tenant-b keep their "appdb" collections in their own homes; keys lists the
// keys of both homes.
func twoTenantHomeCollectionRegistry(t *testing.T) (keys func(*testing.T) []string, reg *restServiceRegistry) {
	t.Helper()
	opts, homes := testHomeOptions(t, "tenant-a", "tenant-b")
	_, svcs := sharedCollectionStore()
	dbReg := NewDatabaseServiceRegistry("appdb")
	dbReg.Register("appdb", svcs)
	reg = NewRESTServiceRegistry(dbReg, nil, tenantid.System, opts...).(*restServiceRegistry)
	return func(t *testing.T) []string { return homeKVKeys(t, homes, "tenant-a", "tenant-b") }, reg
}
