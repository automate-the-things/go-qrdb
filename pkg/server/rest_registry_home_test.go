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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newHomeGroupRegistry builds a raft-isolated tenant "hg" whose home group and
// one ordinary dedicated-raft database ("orders") both have a placement the
// raft backend factory serves, and returns the public registry over it with
// the factory the tenant's home store reads through.
func newHomeGroupRegistry(t *testing.T) (*restServiceRegistry, *RaftBackendFactory) {
	t.Helper()
	host, mux := newSharedTestHostAt(t, t.TempDir(), newTestSystemBarrier(t))
	reg := newVolumePooledRegistry(t)
	src := newFakeRaftInfoSource()
	f := NewRaftBackendFactory(host, sharedHostReplicaID, sharedHostRaftAddr, reg, src,
		volTestLogger(), WithMultiplexLogDB(mux))
	t.Cleanup(func() { _ = f.CloseAll() })

	root, _ := registerVolumeTenant(t, reg, "hg")
	src.add("hg", database.TenantHomeName, 2410, root)
	src.setDedicated("hg", database.TenantHomeName)
	src.add("hg", "orders", 2411, root)

	r := newRESTRegistry(newFilledRegistry(), reg, "system",
		WithTenantServicer(&isolationTenantServicer{isolation: tenant.IsolationRaft}),
		withRaftBackendFactory(f))
	return r, f
}

// The home group's placement makes its name resolvable, but no public
// resolver selects it: every service a caller can name a database for refuses
// it with the error an unknown database gets, in any letter case.
func TestRESTServiceRegistry_RefusesTenantHome(t *testing.T) {
	r, _ := newHomeGroupRegistry(t)
	resolvers := map[string]func(db string) error{
		"kv":          func(db string) error { _, err := r.KVService("hg", db); return err },
		"mvcc":        func(db string) error { _, err := r.MVCCService("hg", db); return err },
		"watch":       func(db string) error { _, err := r.WatchService("hg", db); return err },
		"lease":       func(db string) error { _, err := r.LeaseService("hg", db); return err },
		"transaction": func(db string) error { _, err := r.TransactionService("hg", db); return err },
		"batch":       func(db string) error { _, err := r.BatchService("hg", db); return err },
		"lock":        func(db string) error { _, err := r.LockService("hg", db); return err },
	}
	for name, resolve := range resolvers {
		for _, db := range []string{database.TenantHomeName, "__HOME", "does-not-exist"} {
			t.Run(name+"/"+db, func(t *testing.T) {
				err := resolve(db)
				var dnf *rest.DatabaseNotFoundError
				if !errors.As(err, &dnf) {
					t.Fatalf("resolve(%q) = %v (%T), want *rest.DatabaseNotFoundError", db, err, err)
				}
				if dnf.TenantID != "hg" || dnf.Database != db {
					t.Fatalf("DatabaseNotFoundError = %+v, want hg/%s", dnf, db)
				}
			})
		}
	}
}

// Refusing the home group leaves an ordinary dedicated-raft database
// resolvable, and the home store's own source still serves the group.
func TestRESTServiceRegistry_TenantHomeRefusalKeepsOtherPaths(t *testing.T) {
	r, f := newHomeGroupRegistry(t)
	ctx := context.Background()

	kv, err := r.KVService("hg", "orders")
	if err != nil {
		t.Fatalf("KVService(orders): %v", err)
	}
	if err := kv.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put(orders): %v", err)
	}
	if got, err := kv.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("Get(orders) = %q, %v; want v", got, err)
	}

	home, err := f.Services(ctx, "hg", database.TenantHomeName)
	if err != nil {
		t.Fatalf("home store source: %v", err)
	}
	if err := home.KV.Put(ctx, "iam/record", []byte("r")); err != nil {
		t.Fatalf("home Put: %v", err)
	}
	if got, err := home.KV.Get(ctx, "iam/record"); err != nil || string(got) != "r" {
		t.Fatalf("home Get = %q, %v; want r", got, err)
	}
}

// registry returns the node's registry, as a transport holds it.
func (n *homeNode) registry() *restServiceRegistry {
	return n.srv.buildServiceRegistry().(*restServiceRegistry)
}

// fillDatabase writes one record of each engine a database is served from:
// a key, a table, a collection and, where time series are compiled in, a
// metric.
func (n *homeNode) fillDatabase(t *testing.T, db string) {
	t.Helper()
	ctx := context.Background()
	reg := n.registry()
	kv, err := reg.KVService(homeTenant, db)
	if err != nil {
		t.Fatalf("KVService(%q): %v", db, err)
	}
	if err := kv.Put(ctx, "appkey", []byte(db)); err != nil {
		t.Fatalf("Put(%q): %v", db, err)
	}
	tables, err := reg.TableService(homeTenant, db)
	if err != nil {
		t.Fatalf("TableService(%q): %v", db, err)
	}
	if _, err := tables.CreateTable(ctx, &service.CreateTableRequest{
		Database: db, Name: "inventory",
		Columns:    []service.ColumnDef{{Name: "id", Type: "BIGINT UNSIGNED"}},
		PrimaryKey: []service.PKColumn{{Name: "id"}},
	}); err != nil {
		t.Fatalf("CreateTable(%q): %v", db, err)
	}
	if timeSeriesCompiled {
		ts, err := reg.TimeSeriesService(homeTenant, db)
		if err != nil {
			t.Fatalf("TimeSeriesService(%q): %v", db, err)
		}
		if err := ts.Write(ctx, "cpuload", 1, time.Now(), nil); err != nil {
			t.Fatalf("Write(%q): %v", db, err)
		}
	}
	n.fill(t, db)
}

// assertNoDatabaseRecords fails if the system store holds a record
// fillDatabase wrote.
func (n *homeNode) assertNoDatabaseRecords(t *testing.T) {
	t.Helper()
	n.assertSystemStoreClean(t)
	keys, err := n.system.List(nil)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, k := range keys {
		for _, bad := range []string{"appkey", "inventory", "cpuload"} {
			if strings.Contains(string(k), bad) {
				t.Errorf("the system store holds %q (%q)", k, bad)
			}
		}
	}
}

// TestDatabases_LiveInTenantHome_StandaloneAndRaft: an isolated tenant's
// implicit default database and its named one keep their keys, tables,
// metrics and collections in the tenant's home, a second transport reads them
// there, and a scan of the system store finds none of them.
func TestDatabases_LiveInTenantHome_StandaloneAndRaft(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		for _, db := range []string{tenant.DefaultDatabase, "orders"} {
			n.fillDatabase(t, db)
			ns := tenant.ComposeNamespace(homeTenant, db)
			parts := []string{ns + "appkey", "inventory", "events"}
			if timeSeriesCompiled {
				parts = append(parts, "cpuload")
			}
			for _, part := range parts {
				if !slices.ContainsFunc(n.homeKeys(t, part), func(key string) bool { return strings.Contains(key, ns) }) {
					t.Errorf("the home holds no %q key of %q", part, ns)
				}
			}
			reg := n.registry()
			kv, err := reg.KVService(homeTenant, db)
			if err != nil {
				t.Fatalf("KVService(%q): %v", db, err)
			}
			if got, err := kv.Get(ctx, "appkey"); err != nil || string(got) != db {
				t.Errorf("Get(%q) = %q, %v; want %q", db, got, err, db)
			}
			tables, err := reg.TableService(homeTenant, db)
			if err != nil {
				t.Fatalf("TableService(%q): %v", db, err)
			}
			if names, err := tables.ListTables(ctx, db); err != nil || !slices.Equal(names, []string{"inventory"}) {
				t.Errorf("ListTables(%q) = %v, %v; want inventory", db, names, err)
			}
		}
		n.assertNoDatabaseRecords(t)
	})
}

// TestDropDatabase_ReclaimsHomeDatabase: a drop removes the database's keys,
// tables, collections and compaction policy from the home, keeps the tenant's other
// database, and the home refuses a write resolved before it.
func TestDropDatabase_ReclaimsHomeDatabase(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		ctx := context.Background()
		n.fillDatabase(t, "orders")
		n.fillDatabase(t, tenant.DefaultDatabase)
		ns := tenant.ComposeNamespace(homeTenant, "orders")
		db, err := n.mgr.GetForTenant(tenant.WithTenantID(ctx, homeTenant), "orders")
		if err != nil {
			t.Fatalf("Get(orders): %v", err)
		}
		policies := n.home.MVCC.(service.CompactionStateStore)
		if err := policies.SetCompactionPolicy(ctx, ns, compaction.Binding{
			Policy: &compaction.Policy{Mode: compaction.Revision, RetainRevisions: 5},
			Tenant: homeTenant, Database: "orders", Incarnation: db.Incarnation(),
		}); err != nil {
			t.Fatalf("SetCompactionPolicy: %v", err)
		}
		late, err := n.registry().KVService(homeTenant, "orders")
		if err != nil {
			t.Fatalf("KVService: %v", err)
		}

		if err := n.mgr.DropForTenant(tenant.WithTenantID(ctx, homeTenant), "orders"); err != nil {
			t.Fatalf("Drop: %v", err)
		}
		// Not the metrics: reclamation lists keys through the KV engine, which
		// does not show it the time-series engine's own.
		for _, part := range []string{"appkey", "inventory", "events"} {
			kept := false
			for _, key := range n.homeKeys(t, part) {
				// The sweeper settles the journal entry, not the drop.
				if strings.Contains(key, ns) && !strings.HasPrefix(key, collectionWorkPrefix) {
					t.Errorf("the drop left %q in the home", key)
				}
				kept = kept || strings.Contains(key, tenant.ComposeNamespace(homeTenant, tenant.DefaultDatabase))
			}
			if !kept {
				t.Errorf("the drop removed the default database's %q", part)
			}
		}
		if st, err := policies.CompactionState(ctx, ns); err != nil || st != nil {
			t.Errorf("compaction record = %+v, %v; want none", st, err)
		}
		if err := late.Put(ctx, "late", []byte("v")); err == nil {
			t.Error("a write resolved before the drop was stored after it")
		}
	})
}

// TestHomeDatabase_UnopenableHomeRefuses: a home that cannot be opened
// refuses every engine of the tenant's databases with its own error, and a
// home group with no placement refuses the resolve; neither falls back.
func TestHomeDatabase_UnopenableHomeRefuses(t *testing.T) {
	ctx := context.Background()
	n := newHomeNode(t, false)
	kv, err := n.registry().KVService(homeTenant, "orders")
	if err != nil {
		t.Fatalf("KVService: %v", err)
	}
	n.local.sealed = true
	if err := kv.Put(ctx, "appkey", []byte("v")); !errors.Is(err, errHomeSealed) {
		t.Errorf("Put = %v, want errHomeSealed", err)
	}
	if _, err := kv.Get(ctx, "appkey"); !errors.Is(err, errHomeSealed) {
		t.Errorf("Get = %v, want errHomeSealed", err)
	}
	n.assertNoDatabaseRecords(t)

	placed := newHomeNode(t, true)
	registerVolumeTenant(t, placed.srv.opts.barrierRegistry, "unplaced")
	raft := placed.registry()
	info := &tenant.TenantInfo{ID: "unplaced", IsolationType: tenant.IsolationBarrier}
	var unavailable *rest.IsolationBackendUnavailableError
	if _, err := raft.resolveShared("unplaced", tenant.DefaultDatabase, tenant.IsolationBarrier, info, managedRecord{}); !errors.As(err, &unavailable) {
		t.Errorf("resolve with no home group = %v, want *rest.IsolationBackendUnavailableError", err)
	}
}

// TestHomeDatabase_OwnedByHomeGroup: with a home group, its leader sweeps the
// tenant's reclaim jobs; a standalone home leaves them with the system store's
// leader.
func TestHomeDatabase_OwnedByHomeGroup(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			n := newHomeNode(t, raft)
			reg := n.registry()
			var leader reclaimShardLeader
			if raft {
				leader = n.srv.opts.raftBackend
			}
			jobs := newReclaimStoreResolver(reg, leader, "")
			entry := service.ReclaimIndexEntry{TenantID: homeTenant, Database: "orders", Placement: service.StorePlacementShared}
			if got := jobs.Owns(entry, false); got != raft {
				t.Errorf("Owns off the system leader = %v, want %v", got, raft)
			}
			if !jobs.Owns(entry, true) {
				t.Error("no node owns the job")
			}
		})
	}
}

// TestHomeDatabase_FollowerOwnsNoReclaimJob: off the home group's leader a
// reclaim job is not this node's, even where it leads the system store.
func TestHomeDatabase_FollowerOwnsNoReclaimJob(t *testing.T) {
	jobs := newReclaimStoreResolver(newHomeNode(t, true).registry(), followerShards{}, "")
	entry := service.ReclaimIndexEntry{TenantID: homeTenant, Database: "orders", Placement: service.StorePlacementShared}
	if jobs.Owns(entry, true) {
		t.Error("a follower of the home group sweeps its reclaim job")
	}
}

// TestDropDatabase_SealedHomeRefuses: a drop whose home cannot be opened is
// refused, with the database's records still in the home.
func TestDropDatabase_SealedHomeRefuses(t *testing.T) {
	n := newHomeNode(t, false)
	n.fillDatabase(t, "orders")
	n.local.sealed = true
	err := n.mgr.DropForTenant(tenant.WithTenantID(context.Background(), homeTenant), "orders")
	if !errors.Is(err, errHomeSealed) {
		t.Errorf("Drop = %v, want errHomeSealed", err)
	}
	n.local.sealed = false
	if len(n.homeKeys(t, "appkey")) == 0 {
		t.Error("the refused drop removed the database's keys")
	}
}

// TestSchedulers_NoStandaloneHomes: a node with no standalone homes gives the
// schedulers none.
func TestSchedulers_NoStandaloneHomes(t *testing.T) {
	newHomeNode(t, true).srv.standaloneHomes(func(tenantID string, _ *DatabaseServices) {
		t.Errorf("visited a standalone home of %q", tenantID)
	})
}

// failingTenants fails every tenant lookup with err.
type failingTenants struct {
	barrierTenants
	err error
}

func (f *failingTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, f.err
}

// refusingHomes refuses to publish any tenant's engines with err.
type refusingHomes struct {
	*fakeLocalHomes
	err error
}

func (r *refusingHomes) HomeServices(string) (*DatabaseServices, error) { return nil, r.err }

// followerShards is a node that leads no database's group.
type followerShards struct{}

func (followerShards) LeadsDatabase(string, string) bool { return false }

// TestHomeDatabase_ResolveReturnsTheHomeError: the error of a home that yields
// no engines is the resolve's, on a standalone node and on a group whose tenant is being migrated;
// the shared store is not served in its place.
func TestHomeDatabase_ResolveReturnsTheHomeError(t *testing.T) {
	onBothHomes(t, func(t *testing.T, n *homeNode) {
		want := errHomeSealed
		if n.local != nil {
			homecoord.SetHomeServices(n.srv.opts.barrierRegistry, &refusingHomes{fakeLocalHomes: n.local, err: want})
		} else {
			want = ErrShardMigrationInProgress
			if err := n.srv.opts.raftBackend.CloseAll(); err != nil {
				t.Fatalf("CloseAll: %v", err)
			}
			n.srv.opts.raftBackend.migrating.Store(homeTenant, struct{}{})
		}
		info := &tenant.TenantInfo{ID: homeTenant, IsolationType: tenant.IsolationBarrier}
		svcs, err := n.registry().resolveShared(homeTenant, tenant.DefaultDatabase, tenant.IsolationBarrier, info, managedRecord{})
		if svcs != nil || !errors.Is(err, want) {
			t.Errorf("resolve = %v, %v; want %v", svcs, err, want)
		}
	})
}

// TestHomeGroup_NoneAndRefused: the system tenant, a tenant that cannot be
// looked up and a standalone home are in no home group; a group that is not
// placed is the lookup's error, not "no group".
func TestHomeGroup_NoneAndRefused(t *testing.T) {
	n := newHomeNode(t, true)
	reg := n.registry()
	if got, err := reg.homeGroup(homeTenant); err != nil || got != n.home.ShardID {
		t.Errorf("homeGroup = %d, %v; want %d", got, err, n.home.ShardID)
	}
	if got, err := reg.homeGroup(reg.systemTenant); err != nil || got != 0 {
		t.Errorf("homeGroup of the system tenant = %d, %v; want none", got, err)
	}
	registerVolumeTenant(t, n.srv.opts.barrierRegistry, "unplaced")
	if got, err := reg.homeGroup("unplaced"); !errors.Is(err, ErrRaftDatabaseUnknown) || got != 0 {
		t.Errorf("homeGroup with no placement = %d, %v; want ErrRaftDatabaseUnknown", got, err)
	}
	reg.tenantSvc = &failingTenants{err: tenant.ErrTenantNotFound}
	if reg.inHomeGroup(homeTenant) {
		t.Error("a tenant that cannot be looked up is in a home group")
	}
	if newHomeNode(t, false).registry().inHomeGroup(homeTenant) {
		t.Error("a standalone home is a home group")
	}
}

// TestSchedulers_CoverStandaloneHomes: retention and compaction run on each
// open standalone home, ungated: the home is this node's own.
func TestSchedulers_CoverStandaloneHomes(t *testing.T) {
	n := newHomeNode(t, false)
	want := "tenant home " + homeTenant
	if !slices.ContainsFunc(n.srv.retentionStores(context.Background()), func(s scheduledRetentionStore) bool {
		return s.name == want && s.leader == nil
	}) {
		t.Error("retention skips the open home")
	}
	if !slices.ContainsFunc(n.srv.compactionStores(context.Background()), func(s scheduledStore) bool {
		return s.name == want && s.leader == nil
	}) {
		t.Error("compaction skips the open home")
	}
}
