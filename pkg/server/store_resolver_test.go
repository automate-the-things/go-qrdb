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
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/internal/homevector"
	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// These cover the routing half of go-qrdb#412's reclamation: which store a
// tenant's composite-namespaced keys are in. Getting it wrong is silent --
// scanning the system store for a tenant whose keys are on a dedicated
// per-tenant Host finds nothing and reports a successful drop.

// isolatedTenantServicer reports one isolation type for every tenant.
type isolatedTenantServicer struct {
	mockTenantServicer
	isolation tenant.IsolationType
	err       error
}

func (s *isolatedTenantServicer) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &tenant.TenantInfo{ID: tenantID, Name: tenantID, IsolationType: s.isolation}, nil
}

// stubTenantServices returns a fixed service set, or an error.
type stubTenantServices struct {
	svcs *DatabaseServices
	err  error
}

func (s *stubTenantServices) Services(context.Context, string) (*DatabaseServices, error) {
	return s.svcs, s.err
}

// TestStoreResolver_RoutesAVolumeTenantToItsOwnHost is the branch that
// exists at all: a volume-isolated tenant's databases share a dedicated Host,
// so that is where their keys are.
func TestStoreResolver_RoutesAVolumeTenantToItsOwnHost(t *testing.T) {
	kv := newMockKVService()
	r := &storeResolver{
		hosts:        &stubTenantServices{svcs: &DatabaseServices{KV: kv}},
		tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationVolume},
		systemTenant: tenantid.System,
	}

	target, dedicated, err := r.ReclaimTarget(context.Background(), "acme")
	if err != nil {
		t.Fatalf("ReclaimTarget: %v", err)
	}
	if !dedicated {
		t.Fatal("a volume-isolated tenant's keys are not in the system store")
	}
	if target.KV == nil {
		t.Fatal("the tenant's own KV engine must be returned")
	}
}

// TestStoreResolver_UsesTheSystemStoreEverywhereElse covers the other
// isolation modes and the short-circuits, each of which must report
// dedicated=false rather than an error.
func TestStoreResolver_UsesTheSystemStoreEverywhereElse(t *testing.T) {
	hosts := &stubTenantServices{svcs: &DatabaseServices{KV: newMockKVService()}}

	tests := []struct {
		name     string
		resolver *storeResolver
		tenantID string
	}{
		{
			name: "prefix isolation",
			resolver: &storeResolver{
				hosts:        hosts,
				tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationPrefix},
				systemTenant: tenantid.System,
			},
			tenantID: "acme",
		},
		{
			name: "raft isolation — the shard is the database, not a shared prefix",
			resolver: &storeResolver{
				hosts:        hosts,
				tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationRaft},
				systemTenant: tenantid.System,
			},
			tenantID: "acme",
		},
		{
			name: "the system tenant is never volume isolated",
			resolver: &storeResolver{
				hosts:        hosts,
				tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationVolume},
				systemTenant: tenantid.System,
			},
			tenantID: tenantid.System,
		},
		{
			name: "an unknown tenant — a database outlives its tenant record exactly during a teardown",
			resolver: &storeResolver{
				hosts:        hosts,
				tenantSvc:    &isolatedTenantServicer{err: tenant.ErrTenantNotFound},
				systemTenant: tenantid.System,
			},
			tenantID: "acme",
		},
		{
			name: "no host registry configured",
			resolver: &storeResolver{
				tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationVolume},
				systemTenant: tenantid.System,
			},
			tenantID: "acme",
		},
		{
			name: "a typed-nil host registry",
			resolver: &storeResolver{
				hosts:        (*TenantHostRegistry)(nil),
				tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationVolume},
				systemTenant: tenantid.System,
			},
			tenantID: "acme",
		},
		{
			name: "no tenant service configured",
			resolver: &storeResolver{
				hosts:        hosts,
				systemTenant: tenantid.System,
			},
			tenantID: "acme",
		},
		{
			name: "an empty tenant is the system tenant",
			resolver: &storeResolver{
				hosts:        hosts,
				tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationVolume},
				systemTenant: tenantid.System,
			},
			tenantID: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, dedicated, err := tc.resolver.ReclaimTarget(context.Background(), tc.tenantID)
			if err != nil {
				t.Fatalf("ReclaimTarget: %v", err)
			}
			if dedicated {
				t.Error("these tenants' namespaced keys are in the system store")
			}
		})
	}
}

// TestStoreResolver_AnUnreachableHostFailsTheDrop is the fail-closed
// case, and it is the one that must NOT degrade to the system store: the
// tenant IS volume isolated, so the system store is the wrong place to look
// and finding nothing there would report a drop over untouched data.
func TestStoreResolver_AnUnreachableHostFailsTheDrop(t *testing.T) {
	boom := errors.New("volume sealed")
	r := &storeResolver{
		hosts:        &stubTenantServices{err: boom},
		tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationVolume},
		systemTenant: tenantid.System,
	}

	_, dedicated, err := r.ReclaimTarget(context.Background(), "acme")
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want the host failure surfaced", err)
	}
	if !dedicated {
		t.Error("the tenant is volume isolated; the caller must not be told to use the system store")
	}
}

// TestServer_WiresTheVolumeStoreResolver covers the wiring itself: without
// it, a volume-isolated tenant's drop scans the system store and reclaims
// nothing.
func TestServer_WiresTheVolumeStoreResolver(t *testing.T) {
	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: newMockKVService()})

	srv := New(&config.Config{}, nil, nil,
		WithKeyspaceReclaimService(reclaim),
		WithTenantHostRegistry(NewTenantHostRegistry(nil, nil, nil)),
		WithTenantService(&isolatedTenantServicer{isolation: tenant.IsolationVolume}),
	)
	if srv == nil {
		t.Fatal("New returned nil")
	}

	// The resolver is installed, so a volume-isolated tenant now routes to the
	// (here unavailable) Host rather than silently to the system store.
	err := reclaim.ReclaimDatabaseKeyspace(context.Background(), "acme", "reports", "", "")
	var want *service.ReclaimStoreUnavailableError
	if !errors.As(err, &want) {
		t.Fatalf("error = %v (%T), want the resolver to have been wired and to fail closed", err, err)
	}
}

// TestServer_WithoutATenantHostRegistryLeavesTheResolverUnset is the control:
// a server serving no volume-isolated tenants must not install a resolver,
// because every drop would then pay a tenant lookup it cannot use.
func TestServer_WithoutATenantHostRegistryLeavesTheResolverUnset(t *testing.T) {
	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: newMockKVService()})

	_ = New(&config.Config{}, nil, nil, WithKeyspaceReclaimService(reclaim))

	if err := reclaim.ReclaimDatabaseKeyspace(context.Background(), "acme", "reports", "", ""); err != nil {
		t.Fatalf("with no resolver the system store is the answer: %v", err)
	}
}

// TestServer_WiringIsANoOpWithoutAReclaimService covers the other guard on
// the wiring: a host registry with nothing to attach the resolver to.
func TestServer_WiringIsANoOpWithoutAReclaimService(t *testing.T) {
	srv := New(&config.Config{}, nil, nil, WithTenantHostRegistry(NewTenantHostRegistry(nil, nil, nil)))
	if srv == nil {
		t.Fatal("New returned nil")
	}
}

// TestStoreResolver_FenceTargetRoutesEachIsolationMode pins where a
// database's drop fence is written: the Raft group its writes are proposed
// to, which is the only place their guard reads.
func TestStoreResolver_FenceTargetRoutesEachIsolationMode(t *testing.T) {
	volumeKV := newMockKVService()
	raftKV := newMockKVService()
	hosts := &stubTenantServices{svcs: &DatabaseServices{KV: volumeKV}}
	raft := &stubRaftFence{svcs: &DatabaseServices{KV: raftKV}}
	barrierKV := newMockKVService()
	barrier := &stubBarrierFence{kv: barrierKV}

	tests := []struct {
		name            string
		resolver        *storeResolver
		tenantID        string
		wantKV          service.ReclaimKV
		wantDedicated   bool
		wantPerDatabase bool
	}{
		{
			name:          "volume isolation: the tenant's own Host",
			resolver:      &storeResolver{hosts: hosts, raft: raft, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationVolume}, systemTenant: tenantid.System},
			tenantID:      "acme",
			wantKV:        volumeKV,
			wantDedicated: true,
		},
		{
			name:            "raft isolation: the database's own shard, which is its incarnation",
			resolver:        &storeResolver{hosts: hosts, raft: raft, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationRaft}, systemTenant: tenantid.System},
			tenantID:        "acme",
			wantKV:          raftKV,
			wantDedicated:   true,
			wantPerDatabase: true,
		},
		{
			name:     "barrier isolation: the system store, where its data is served",
			resolver: &storeResolver{hosts: hosts, raft: raft, barrier: barrier, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationBarrier}, systemTenant: tenantid.System},
			tenantID: "acme",
		},
		{
			name:     "prefix isolation: the system store",
			resolver: &storeResolver{hosts: hosts, raft: raft, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationPrefix}, systemTenant: tenantid.System},
			tenantID: "acme",
		},
		{
			name:     "the system tenant",
			resolver: &storeResolver{hosts: hosts, raft: raft, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationRaft}, systemTenant: tenantid.System},
			tenantID: tenantid.System,
		},
		{
			name:     "a tenant that does not exist",
			resolver: &storeResolver{hosts: hosts, raft: raft, tenantSvc: &isolatedTenantServicer{err: tenant.ErrTenantNotFound}, systemTenant: tenantid.System},
			tenantID: "acme",
		},
		{
			name:     "no tenant service",
			resolver: &storeResolver{hosts: hosts, raft: raft, systemTenant: tenantid.System},
			tenantID: "acme",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, dedicated, err := tt.resolver.FenceTarget(context.Background(), tt.tenantID, "orders", "")
			if err != nil {
				t.Fatalf("FenceTarget: %v", err)
			}
			if dedicated != tt.wantDedicated || store.PerDatabase != tt.wantPerDatabase {
				t.Fatalf("(dedicated, perDatabase) = (%v, %v), want (%v, %v)", dedicated, store.PerDatabase, tt.wantDedicated, tt.wantPerDatabase)
			}
			if tt.wantKV != nil && store.KV != tt.wantKV {
				t.Fatal("FenceTarget returned the wrong store")
			}
		})
	}
}

// stubBarrierFence is a homeFenceSource whose every tenant's home group
// resolves to kv, or err; it records the database it was asked for.
type stubBarrierFence struct {
	kv    *mockKVService
	err   error
	asks  []string
	empty bool // the group's bundle has no engine
}

func (s *stubBarrierFence) Services(_ context.Context, _, db string) (*DatabaseServices, error) {
	s.asks = append(s.asks, db)
	if s.err != nil {
		return nil, s.err
	}
	if s.empty {
		return &DatabaseServices{}, nil
	}
	return &DatabaseServices{KV: s.kv}, nil
}

// TestStoreResolver_LogFenceTargetBarrierTenantUsesItsHomeGroup pins where a
// barrier tenant's named database's logs are fenced: in the home group they
// are proposed to (go-qrdb#1655), for any of its databases, a barrier
// database among them; and nowhere of their own where it has no home group.
func TestStoreResolver_LogFenceTargetBarrierTenantUsesItsHomeGroup(t *testing.T) {
	homeKV := newMockKVService()
	barrierTenant := &isolatedTenantServicer{isolation: tenant.IsolationBarrier}
	for _, db := range []string{"orders", "sealed-ledger"} {
		home := &stubBarrierFence{kv: homeKV}
		r := &storeResolver{barrier: home, tenantSvc: barrierTenant, systemTenant: tenantid.System}
		store, ok, err := r.LogFenceTarget(context.Background(), "acme", db, "inc-1")
		if err != nil {
			t.Fatalf("%s: LogFenceTarget: %v", db, err)
		}
		if !ok || store.PerDatabase || store.KV != service.ReclaimKV(homeKV) {
			t.Fatalf("%s: (ok, perDatabase, home) = (%v, %v, %v), want the shared home group", db, ok, store.PerDatabase, store.KV == service.ReclaimKV(homeKV))
		}
		if len(home.asks) != 1 || home.asks[0] != database.TenantHomeName {
			t.Fatalf("%s: resolved %v, want the home group %q", db, home.asks, database.TenantHomeName)
		}
	}

	t.Run("no tenant homes: no log marker", func(t *testing.T) {
		r := &storeResolver{tenantSvc: barrierTenant, systemTenant: tenantid.System}
		if _, ok, err := r.LogFenceTarget(context.Background(), "acme", "orders", "inc-1"); err != nil || ok {
			t.Fatalf("(ok, err) = (%v, %v), want no log marker", ok, err)
		}
	})

	// The collections of the database belong in the group: with no marker
	// there, a create would report success and leave them unguarded.
	t.Run("a missing home group refuses the create", func(t *testing.T) {
		r := &storeResolver{barrier: &stubBarrierFence{err: ErrRaftDatabaseUnknown}, tenantSvc: barrierTenant, systemTenant: tenantid.System}
		if _, ok, err := r.LogFenceTarget(context.Background(), "acme", "orders", "inc-1"); !ok || !errors.Is(err, ErrRaftDatabaseUnknown) {
			t.Errorf("(ok, err) = (%v, %v), want (true, ErrRaftDatabaseUnknown)", ok, err)
		}
		reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: newMockKVService()})
		reclaim.SetStoreResolver(r)
		if err := reclaim.UnfenceDatabaseKeyspace(context.Background(), "acme", "orders", "inc-1", ""); !errors.Is(err, ErrRaftDatabaseUnknown) {
			t.Errorf("UnfenceDatabaseKeyspace = %v, want ErrRaftDatabaseUnknown", err)
		}
	})

	t.Run("other isolations: no log marker", func(t *testing.T) {
		for _, iso := range []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationRaft, tenant.IsolationVolume} {
			r := &storeResolver{barrier: &stubBarrierFence{kv: homeKV}, tenantSvc: &isolatedTenantServicer{isolation: iso}, systemTenant: tenantid.System}
			_, ok, err := r.LogFenceTarget(context.Background(), "acme", "orders", "inc-1")
			if err != nil || ok {
				t.Fatalf("%s: (ok, err) = (%v, %v), want no log marker", iso, ok, err)
			}
		}
	})

	t.Run("a sealed home group is unavailable, not absent", func(t *testing.T) {
		r := &storeResolver{barrier: &stubBarrierFence{err: tenant.ErrTenantSealed}, tenantSvc: barrierTenant, systemTenant: tenantid.System}
		_, ok, err := r.LogFenceTarget(context.Background(), "acme", "orders", "inc-1")
		if !ok || !errors.Is(err, tenant.ErrTenantSealed) {
			t.Fatalf("(ok, err) = (%v, %v), want (true, ErrTenantSealed)", ok, err)
		}
	})
}

// TestStoreResolver_FenceTargetBarrierTenantUsesTheSystemStore: a barrier
// tenant's database data is served from the system store and guarded there
// (restServiceRegistry.resolveShared, sharedStoreFence), so its data marker
// stays in the system store even when the tenant has a home group.
func TestStoreResolver_FenceTargetBarrierTenantUsesTheSystemStore(t *testing.T) {
	home := &stubBarrierFence{kv: newMockKVService()}
	r := &storeResolver{barrier: home, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationBarrier}, systemTenant: tenantid.System}
	_, dedicated, err := r.FenceTarget(context.Background(), "acme", "orders", "inc-1")
	if err != nil || dedicated {
		t.Fatalf("(dedicated, err) = (%v, %v), want the system store", dedicated, err)
	}
	if len(home.asks) != 0 {
		t.Fatalf("resolved %v, want no home-group lookup for the data marker", home.asks)
	}
}

// TestStoreResolver_FenceTargetNeverFallsBackOnFailure covers every way the
// database's store can be unreachable. None of them may be answered with the
// system store: a fence written -- or a name marked live -- where the
// database's writes are not guarded does nothing, silently.
func TestStoreResolver_FenceTargetNeverFallsBackOnFailure(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("host down")
	lookupFailed := errors.New("tenant lookup timed out")
	unavailable := func(err error) bool {
		var e *rest.IsolationBackendUnavailableError
		return errors.As(err, &e)
	}

	tests := []struct {
		name     string
		resolver *storeResolver
		check    func(error) bool
	}{
		{
			name:     "a tenant lookup that fails for any reason but not-found",
			resolver: &storeResolver{hosts: &stubTenantServices{}, raft: &stubRaftFence{}, tenantSvc: &isolatedTenantServicer{err: lookupFailed}, systemTenant: tenantid.System},
			check:    func(err error) bool { return errors.Is(err, lookupFailed) },
		},
		{
			name:     "a volume tenant whose Host cannot be resolved",
			resolver: &storeResolver{hosts: &stubTenantServices{err: boom}, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationVolume}, systemTenant: tenantid.System},
			check:    func(err error) bool { return errors.Is(err, boom) },
		},
		{
			name:     "a volume tenant with no Host registry",
			resolver: &storeResolver{tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationVolume}, systemTenant: tenantid.System},
			check:    unavailable,
		},
		{
			name:     "a raft tenant whose shard cannot be resolved",
			resolver: &storeResolver{raft: &stubRaftFence{err: boom}, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationRaft}, systemTenant: tenantid.System},
			check:    func(err error) bool { return errors.Is(err, boom) },
		},
		{
			name:     "a raft tenant with no raft backend",
			resolver: &storeResolver{hosts: &stubTenantServices{}, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationRaft}, systemTenant: tenantid.System},
			check:    unavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, dedicated, err := tt.resolver.FenceTarget(ctx, "acme", "orders", "")
			if err == nil || !tt.check(err) {
				t.Fatalf("FenceTarget error = %v (%T), want the failure reported", err, err)
			}
			if !dedicated {
				t.Fatal("a failure must not be reported as the system store")
			}
		})
	}
}

// TestStoreResolver_FenceTargetMissingShard: a raft database whose shard is
// unknown is a dedicated store that does not exist -- nothing to mark.
func TestStoreResolver_FenceTargetMissingShard(t *testing.T) {
	unknown := &storeResolver{
		raft:         &stubRaftFence{err: &RaftBackendError{TenantID: "acme", Database: "orders", Op: "db-info", Err: ErrRaftDatabaseUnknown}},
		tenantSvc:    &isolatedTenantServicer{isolation: tenant.IsolationRaft},
		systemTenant: tenantid.System,
	}
	store, dedicated, err := unknown.FenceTarget(context.Background(), "acme", "orders", "")
	if err != nil || !dedicated || store.KV != nil || !store.PerDatabase {
		t.Fatalf("unknown shard: (%+v, dedicated=%v, %v), want a per-database store that does not exist", store, dedicated, err)
	}
}

// TestStoreResolver_ObjstoreDatabaseFencesSystemStoreAndHomeGroupLogs: a
// `backend: objstore` database is served from its own object-storage engine
// under every isolation, so neither its tenant's host nor a shard of its own
// holds its data: its drop fence is the system store's. A failed backend
// lookup is returned, never answered with the system store. The
// verifiable-log service still routes a barrier tenant's objstore database
// logs to the home group, so their log marker is the home group's, like any
// other database of that tenant.
func TestStoreResolver_ObjstoreDatabaseFencesSystemStoreAndHomeGroupLogs(t *testing.T) {
	ctx := context.Background()
	objstore := func(_ context.Context, tenantID, db string) (bool, error) {
		return tenantID == "acme" && db == "blobs", nil
	}
	hostKV := newMockKVService()
	for _, iso := range []tenant.IsolationType{tenant.IsolationRaft, tenant.IsolationVolume} {
		r := &storeResolver{
			hosts:        &stubTenantServices{svcs: &DatabaseServices{KV: hostKV}},
			raft:         &stubRaftFence{err: &RaftBackendError{TenantID: "acme", Database: "blobs", Op: "db-info", Err: ErrRaftDatabaseUnknown}},
			tenantSvc:    &isolatedTenantServicer{isolation: iso},
			systemTenant: tenantid.System,
			objstore:     objstore,
		}
		store, dedicated, err := r.FenceTarget(ctx, "acme", "blobs", "inc-1")
		if err != nil || dedicated || store.KV != nil || store.PerDatabase {
			t.Fatalf("%s: objstore database fence = (%+v, dedicated=%v, %v), want the system store", iso, store, dedicated, err)
		}
		// Any other database of the tenant keeps its isolation's store.
		if _, dedicated, _ := r.FenceTarget(ctx, "acme", "orders", "inc-1"); !dedicated {
			t.Fatalf("%s: a non-objstore database was fenced in the system store", iso)
		}

		boom := errors.New("catalog unreachable")
		failing := *r
		failing.objstore = func(context.Context, string, string) (bool, error) { return false, boom }
		if _, dedicated, err := failing.FenceTarget(ctx, "acme", "blobs", "inc-1"); !errors.Is(err, boom) || !dedicated {
			t.Fatalf("%s: lookup failure = (dedicated=%v, %v), want (true, %v)", iso, dedicated, err, boom)
		}
	}

	homeKV := newMockKVService()
	home := &stubBarrierFence{kv: homeKV}
	r := &storeResolver{barrier: home, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationBarrier}, systemTenant: tenantid.System, objstore: objstore}
	store, ok, err := r.LogFenceTarget(ctx, "acme", "blobs", "inc-1")
	if err != nil || !ok || store.PerDatabase || store.KV != service.ReclaimKV(homeKV) {
		t.Fatalf("barrier objstore log fence = (%+v, ok=%v, %v), want the home group", store, ok, err)
	}
	if len(home.asks) != 1 || home.asks[0] != database.TenantHomeName {
		t.Fatalf("barrier objstore log fence resolved %v, want the home group %q", home.asks, database.TenantHomeName)
	}
}

// TestServer_WiresTheResolverForARaftBackendAlone: a raft backend is reason
// enough to install the resolver, because a raft database's drop fence
// belongs in its own shard.
func TestServer_WiresTheResolverForARaftBackendAlone(t *testing.T) {
	reclaim := service.NewKeyspaceReclaimService(service.ReclaimTarget{KV: newMockKVService()})
	_ = New(&config.Config{}, nil, nil,
		WithKeyspaceReclaimService(reclaim),
		WithRaftBackendFactory(&RaftBackendFactory{}),
		WithTenantService(&isolatedTenantServicer{isolation: tenant.IsolationRaft}),
	)

	// A factory with no host cannot resolve the shard, and the resolver must
	// say so rather than fence the system store.
	err := reclaim.FenceDatabaseKeyspace(context.Background(), "acme", "orders", "inc-1", "")
	var unavailable *service.ReclaimStoreUnavailableError
	if !errors.As(err, &unavailable) {
		t.Fatalf("error = %v (%T), want the resolver to be wired and to fail closed", err, err)
	}
}

// ReclaimTarget answers a tenant lookup that fails for any reason but
// not-found with the failure, never with the system store: scanning the
// system store for a tenant whose keys are elsewhere would report a drop
// over data that is still there.
func TestStoreResolver_ReclaimTargetNeverFallsBackOnALookupFailure(t *testing.T) {
	lookupFailed := errors.New("tenant lookup timed out")
	r := &storeResolver{
		hosts:        &stubTenantServices{svcs: &DatabaseServices{KV: newMockKVService()}},
		tenantSvc:    &isolatedTenantServicer{err: lookupFailed},
		systemTenant: tenantid.System,
	}
	_, dedicated, err := r.ReclaimTarget(context.Background(), "acme")
	if !errors.Is(err, lookupFailed) || !dedicated {
		t.Fatalf("ReclaimTarget = (dedicated=%v, %v), want the lookup failure", dedicated, err)
	}

	notFound := &storeResolver{
		hosts:        &stubTenantServices{svcs: &DatabaseServices{KV: newMockKVService()}},
		tenantSvc:    &isolatedTenantServicer{err: tenant.ErrTenantNotFound},
		systemTenant: tenantid.System,
	}
	if _, dedicated, err := notFound.ReclaimTarget(context.Background(), "acme"); err != nil || dedicated {
		t.Fatalf("an unknown tenant: (dedicated=%v, %v), want the system store", dedicated, err)
	}
}

// absentTenantRecord answers a lookup with neither a record nor an error.
type absentTenantRecord struct{ mockTenantServicer }

func (*absentTenantRecord) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, nil
}

// TestStoreResolver_HomeLookups covers the answers about a tenant's home that
// are not the home itself. A tenant with no home here is reported as such; a
// lookup or an open that failed is an error, never "no home": a drop would
// report success over collections still there.
func TestStoreResolver_HomeLookups(t *testing.T) {
	ctx := context.Background()
	lookup := errors.New("tenant store unavailable")
	barrier := &isolatedTenantServicer{isolation: tenant.IsolationBarrier}
	reachable := &stubBarrierFence{kv: newMockKVService()}
	for _, tc := range []struct {
		name     string
		resolver *storeResolver
		tenantID string
		want     error
	}{
		{"unknown tenant", &storeResolver{barrier: reachable, tenantSvc: &isolatedTenantServicer{err: tenant.ErrTenantNotFound}}, "acme", nil},
		{"no tenant record", &storeResolver{barrier: reachable, tenantSvc: &absentTenantRecord{}}, "acme", nil},
		{"volume tenant", &storeResolver{barrier: reachable, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationVolume}}, "acme", nil},
		{"system tenant", &storeResolver{barrier: reachable, tenantSvc: barrier, systemTenant: tenantid.System}, tenantid.System, nil},
		{"no tenant homes", &storeResolver{tenantSvc: barrier}, "acme", nil},
		{"missing home group", &storeResolver{barrier: &stubBarrierFence{err: ErrRaftDatabaseUnknown}, tenantSvc: barrier}, "acme", ErrRaftDatabaseUnknown},
		{"failed lookup", &storeResolver{barrier: reachable, tenantSvc: &isolatedTenantServicer{err: lookup}}, "acme", lookup},
		{"sealed home group", &storeResolver{barrier: &stubBarrierFence{err: tenant.ErrTenantSealed}, tenantSvc: barrier}, "acme", tenant.ErrTenantSealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, release, ok, err := tc.resolver.HomeReclaimTarget(ctx, tc.tenantID)
			if ok || release != nil || !errors.Is(err, tc.want) {
				t.Errorf("HomeReclaimTarget = (held %v, ok %v, %v), want no home and %v", release != nil, ok, err, tc.want)
			}
			// The marker of a home that failed to answer has a store: the
			// error, not the system store, is the answer.
			_, ok, err = tc.resolver.LogFenceTarget(ctx, tc.tenantID, "orders", "inc-1")
			if ok != (tc.want != nil) || !errors.Is(err, tc.want) {
				t.Errorf("LogFenceTarget = (%v, %v), want (%v, %v)", ok, err, tc.want != nil, tc.want)
			}
		})
	}
}

// TestStoreResolver_StandaloneHome: on a node whose only tenant stores are
// its standalone homes, a barrier tenant's collections are reclaimed from and
// marked in the home, its data stays fenced in the system store, and a home
// that cannot be opened is an error.
func TestStoreResolver_StandaloneHome(t *testing.T) {
	ctx := context.Background()
	kv := newMockKVService()
	vectors := homevector.NewService(nil)
	homes := &fakeLocalHomes{svcs: &DatabaseServices{KV: kv}, each: &DatabaseServices{Vector: vectors}}
	reg := newVolumePooledRegistry(t)
	homecoord.SetHomeServices(reg, homes)
	r := &storeResolver{homes: reg, homesOnly: true, tenantSvc: &isolatedTenantServicer{isolation: tenant.IsolationBarrier}, systemTenant: tenantid.System}

	if _, dedicated, err := r.FenceTarget(ctx, homeTenant, "orders", "inc-1"); err != nil || dedicated {
		t.Errorf("FenceTarget = (%v, %v), want the system store", dedicated, err)
	}
	target, release, ok, err := r.HomeReclaimTarget(ctx, homeTenant)
	if err != nil || !ok || target.KV != service.ReclaimKV(kv) {
		t.Fatalf("HomeReclaimTarget = (%+v, %v, %v), want the home's engines", target, ok, err)
	}
	if target.Vector != service.ReclaimVector(vectors) {
		t.Error("the reclaim does not use the vector service the databases write through")
	}
	if homes.held != 1 {
		t.Errorf("the reclaim holds the home %d times, want 1", homes.held)
	}
	release()

	store, ok, err := r.LogFenceTarget(ctx, homeTenant, "orders", "inc-1")
	if err != nil || !ok || store.PerDatabase {
		t.Fatalf("LogFenceTarget = (%+v, %v, %v), want the shared home", store, ok, err)
	}
	if err := store.KV.Put(ctx, "marker", []byte("m")); err != nil || string(kv.store["marker"]) != "m" {
		t.Errorf("the marker was not written to the home: %v", err)
	}
	if homes.held != 0 {
		t.Errorf("%d holds on the home were not released", homes.held)
	}

	homes.sealed = true
	if _, _, ok, err := r.HomeReclaimTarget(ctx, homeTenant); ok || !errors.Is(err, errHomeSealed) {
		t.Errorf("HomeReclaimTarget of a sealed home = (%v, %v), want errHomeSealed", ok, err)
	}
	if _, err := store.KV.Get(ctx, "marker"); !errors.Is(err, errHomeSealed) {
		t.Errorf("the marker of a sealed home = %v, want errHomeSealed", err)
	}
}

// TestStoreResolver_FenceTargetNoTenantRecord: a lookup that finds no record
// and no error fences the system store, as an unknown tenant does.
func TestStoreResolver_FenceTargetNoTenantRecord(t *testing.T) {
	r := &storeResolver{tenantSvc: &absentTenantRecord{}, systemTenant: tenantid.System}
	if _, dedicated, err := r.FenceTarget(context.Background(), "acme", "orders", "inc-1"); err != nil || dedicated {
		t.Errorf("FenceTarget = (%v, %v), want the system store", dedicated, err)
	}
}
