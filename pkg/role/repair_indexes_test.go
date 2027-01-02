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

package role

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// repairFaultKV fails Get on chosen keys, and can run a hook before a guarded
// batch, so a test can reach each error path of RepairIndexes on a store that
// otherwise behaves like memKVStore.
type repairFaultKV struct {
	*memKVStore
	failGet     map[string]bool
	beforeBatch func()
	batchErr    error
}

func (r *repairFaultKV) Get(ctx context.Context, key string) ([]byte, error) {
	if r.failGet[key] {
		return nil, errInjected
	}
	return r.memKVStore.Get(ctx, key)
}

func (r *repairFaultKV) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if len(writes) > 0 {
		if r.beforeBatch != nil {
			r.beforeBatch()
		}
		if r.batchErr != nil {
			return false, r.batchErr
		}
	}
	return r.memKVStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

// strandRole creates a role through svc and then deletes its name and tenant
// index entries from kv, leaving the primary record alone: the state a create
// whose primary Put committed despite an error leaves behind (#1911).
func strandRole(t *testing.T, ctx context.Context, svc RoleServicer, kv kvstore.KVStore, tenantID, name string) *Role {
	t.Helper()
	r, err := svc.CreateRole(ctx, &CreateRoleRequest{
		Name: name, TenantID: tenantID,
		Permissions: []permission.Permission{permission.KVGet},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	for _, k := range []string{nameIndexKey(r.TenantID, name), tenantIndexKey(r.TenantID, r.ID)} {
		if err := kv.Delete(ctx, k); err != nil {
			t.Fatalf("Delete %s: %v", k, err)
		}
	}
	if _, err := svc.GetRoleByName(ctx, r.TenantID, name); err == nil {
		t.Fatal("stranded role still found by name")
	}
	return r
}

func assertIndexed(t *testing.T, ctx context.Context, svc RoleServicer, kv kvstore.KVStore, r *Role) {
	t.Helper()
	got, err := svc.GetRoleByName(ctx, r.TenantID, r.Name)
	if err != nil || got.ID != r.ID {
		t.Fatalf("GetRoleByName after repair = (%+v, %v), want id %q", got, err, r.ID)
	}
	raw, err := kv.Get(ctx, tenantIndexKey(r.TenantID, r.ID))
	if err != nil || entryRoleID(raw) != r.ID {
		t.Fatalf("tenant index after repair = (%q, %v), want %q", raw, err, r.ID)
	}
}

func asKV(t *testing.T, svc RoleServicer) *kvRoleStore {
	t.Helper()
	kv, ok := svc.(*kvRoleStore)
	if !ok {
		t.Fatalf("NewStore returned %T, want *kvRoleStore", svc)
	}
	return kv
}

func TestRepairIndexes_RejectsIncompleteRole(t *testing.T) {
	s := asKV(t, mustNewStore(t, newMemKVStore()))
	for _, r := range []*Role{nil, {Name: "x"}, {ID: "x"}} {
		var ve *ValidationError
		if err := s.RepairIndexes(context.Background(), r); !errors.As(err, &ve) {
			t.Errorf("RepairIndexes(%+v) = %v, want *ValidationError", r, err)
		}
	}
}

func mustNewStore(t *testing.T, kv kvstore.KVStore) RoleServicer {
	t.Helper()
	svc, err := NewStore(kv)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return svc
}

func TestRepairIndexes_PrimaryFaults(t *testing.T) {
	ctx := context.Background()
	mem := newMemKVStore()
	fkv := &repairFaultKV{memKVStore: mem, failGet: map[string]bool{}}
	s := asKV(t, mustNewStore(t, fkv))

	var nf *RoleNotFoundError
	if err := s.RepairIndexes(ctx, &Role{ID: "missing", Name: "m", TenantID: "acme"}); !errors.As(err, &nf) {
		t.Fatalf("missing primary = %v, want *RoleNotFoundError", err)
	}

	fkv.failGet[primaryKey("faulty")] = true
	var se *StoreError
	if err := s.RepairIndexes(ctx, &Role{ID: "faulty", Name: "f", TenantID: "acme"}); !errors.As(err, &se) || !errors.Is(err, errInjected) {
		t.Fatalf("primary read fault = %v, want *StoreError wrapping the fault", err)
	}

	if err := mem.Put(ctx, primaryKey("corrupt"), []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if err := s.RepairIndexes(ctx, &Role{ID: "corrupt", Name: "c", TenantID: "acme"}); !errors.As(err, &se) {
		t.Fatalf("corrupt primary = %v, want *StoreError", err)
	}
}

func TestRepairIndexes_RefusesARoleThatDoesNotMatchTheRecord(t *testing.T) {
	ctx := context.Background()
	mem := newMemKVStore()
	svc := mustNewStore(t, mem)
	r := strandRole(t, ctx, svc, mem, "acme", "reader")
	s := asKV(t, svc)

	for _, bad := range []*Role{
		{ID: r.ID, Name: "other", TenantID: "acme"},
		{ID: r.ID, Name: "reader", TenantID: "globex"},
	} {
		var ve *ValidationError
		if err := s.RepairIndexes(ctx, bad); !errors.As(err, &ve) {
			t.Errorf("RepairIndexes(%+v) = %v, want *ValidationError", bad, err)
		}
	}
	if raw, _ := mem.Get(ctx, nameIndexKey("acme", "other")); raw != nil {
		t.Fatal("a refused repair wrote a name index")
	}
}

func TestRepairIndexes_Sequential(t *testing.T) {
	ctx := context.Background()

	t.Run("restores both indexes and is idempotent", func(t *testing.T) {
		mem := newMemKVStore()
		svc := mustNewStore(t, mem)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		s := asKV(t, svc)
		if err := s.RepairIndexes(ctx, r); err != nil {
			t.Fatalf("RepairIndexes: %v", err)
		}
		assertIndexed(t, ctx, svc, mem, r)
		if err := s.RepairIndexes(ctx, r); err != nil {
			t.Fatalf("second RepairIndexes: %v", err)
		}
		assertIndexed(t, ctx, svc, mem, r)
	})

	t.Run("an empty tenant is the system tenant", func(t *testing.T) {
		mem := newMemKVStore()
		svc := mustNewStore(t, mem)
		r := strandRole(t, ctx, svc, mem, tenantid.System, "sys-reader")
		s := asKV(t, svc)
		if err := s.RepairIndexes(ctx, &Role{ID: r.ID, Name: r.Name}); err != nil {
			t.Fatalf("RepairIndexes: %v", err)
		}
		assertIndexed(t, ctx, svc, mem, r)
	})

	t.Run("a name held by another role is refused", func(t *testing.T) {
		mem := newMemKVStore()
		svc := mustNewStore(t, mem)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		if err := mem.Put(ctx, nameIndexKey("acme", "reader"), []byte("someone-else")); err != nil {
			t.Fatal(err)
		}
		var ne *RoleNameExistsError
		if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.As(err, &ne) {
			t.Fatalf("RepairIndexes = %v, want *RoleNameExistsError", err)
		}
		if raw, _ := mem.Get(ctx, tenantIndexKey("acme", r.ID)); raw != nil {
			t.Fatal("a refused repair wrote the tenant index")
		}
	})

	t.Run("a name index read fault is returned", func(t *testing.T) {
		mem := newMemKVStore()
		fkv := &repairFaultKV{memKVStore: mem, failGet: map[string]bool{}}
		svc := mustNewStore(t, fkv)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		if err := mem.Put(ctx, nameIndexKey("acme", "reader"), []byte(r.ID)); err != nil {
			t.Fatal(err)
		}
		fkv.failGet[nameIndexKey("acme", "reader")] = true
		if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.Is(err, errInjected) {
			t.Fatalf("RepairIndexes = %v, want the injected read fault", err)
		}
	})

	t.Run("write faults are returned", func(t *testing.T) {
		for _, which := range []string{"name", "tenant"} {
			fs := newFaultStore()
			svc := mustNewStore(t, fs)
			r := strandRole(t, ctx, svc, fs, "acme", "reader")
			key := nameIndexKey("acme", "reader")
			if which == "tenant" {
				key = tenantIndexKey("acme", r.ID)
			}
			fs.failPut[key] = 1
			var se *StoreError
			if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.As(err, &se) || !errors.Is(err, errInjected) {
				t.Fatalf("%s index write fault: RepairIndexes = %v, want *StoreError wrapping it", which, err)
			}
			if err := asKV(t, svc).RepairIndexes(ctx, r); err != nil {
				t.Fatalf("%s index: retry after the fault: %v", which, err)
			}
			assertIndexed(t, ctx, svc, fs, r)
		}
	})

	t.Run("a store without conditional puts is refused", func(t *testing.T) {
		mem := newMemKVStore()
		svc := mustNewStore(t, mem)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		s := &kvRoleStore{store: guardlessKVStore{KVStore: mem}}
		if err := s.RepairIndexes(ctx, r); !errors.Is(err, ErrStoreNotAtomic) {
			t.Fatalf("RepairIndexes = %v, want ErrStoreNotAtomic", err)
		}
	})
}

func TestRepairIndexes_Atomic(t *testing.T) {
	ctx := context.Background()

	t.Run("restores both indexes in one batch", func(t *testing.T) {
		mem := newMemKVStore()
		svc := newAtomicTestStore(t, mem)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		if err := asKV(t, svc).RepairIndexes(ctx, r); err != nil {
			t.Fatalf("RepairIndexes: %v", err)
		}
		assertIndexed(t, ctx, svc, mem, r)
		// A repeat finds the name index held by this id: a completed repair.
		if err := asKV(t, svc).RepairIndexes(ctx, r); err != nil {
			t.Fatalf("second RepairIndexes: %v", err)
		}
	})

	t.Run("a name held by another role is refused", func(t *testing.T) {
		mem := newMemKVStore()
		svc := newAtomicTestStore(t, mem)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		if err := mem.Put(ctx, nameIndexKey("acme", "reader"), []byte("someone-else")); err != nil {
			t.Fatal(err)
		}
		var ne *RoleNameExistsError
		if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.As(err, &ne) {
			t.Fatalf("RepairIndexes = %v, want *RoleNameExistsError", err)
		}
		if raw, _ := mem.Get(ctx, tenantIndexKey("acme", r.ID)); raw != nil {
			t.Fatal("a refused batch wrote the tenant index")
		}
	})

	newFaulty := func(t *testing.T) (*repairFaultKV, RoleServicer) {
		t.Helper()
		mem := newMemKVStore()
		fkv := &repairFaultKV{memKVStore: mem, failGet: map[string]bool{}}
		idx, err := newLiveIdentityIndex(fkv)
		if err != nil {
			t.Fatalf("tenant.NewIdentityIndex: %v", err)
		}
		svc, err := NewStore(fkv, WithIdentityIndex(idx), WithAtomicIdentity())
		if err != nil {
			t.Fatalf("NewStore: %v", err)
		}
		return fkv, svc
	}

	t.Run("a primary changed under the repair is reported", func(t *testing.T) {
		fkv, svc := newFaulty(t)
		r := strandRole(t, ctx, svc, fkv, "acme", "reader")
		fkv.beforeBatch = func() {
			_ = fkv.memKVStore.Put(ctx, primaryKey(r.ID), []byte(`{"changed":true}`))
		}
		var se *StoreError
		if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.As(err, &se) {
			t.Fatalf("RepairIndexes = %v, want *StoreError", err)
		}
		if raw, _ := fkv.Get(ctx, nameIndexKey("acme", "reader")); raw != nil {
			t.Fatal("the guarded batch wrote over a changed primary")
		}
	})

	t.Run("a batch fault is returned", func(t *testing.T) {
		fkv, svc := newFaulty(t)
		r := strandRole(t, ctx, svc, fkv, "acme", "reader")
		fkv.batchErr = errInjected
		var se *StoreError
		if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.As(err, &se) || !errors.Is(err, errInjected) {
			t.Fatalf("RepairIndexes = %v, want *StoreError wrapping the fault", err)
		}
	})

	t.Run("a name index read fault after a refused batch is returned", func(t *testing.T) {
		fkv, svc := newFaulty(t)
		r := strandRole(t, ctx, svc, fkv, "acme", "reader")
		key := nameIndexKey("acme", "reader")
		if err := fkv.memKVStore.Put(ctx, key, []byte(r.ID)); err != nil {
			t.Fatal(err)
		}
		fkv.failGet[key] = true
		if err := asKV(t, svc).RepairIndexes(ctx, r); !errors.Is(err, errInjected) {
			t.Fatalf("RepairIndexes = %v, want the injected read fault", err)
		}
	})

	t.Run("a store without guarded batches is refused", func(t *testing.T) {
		mem := newMemKVStore()
		svc := newAtomicTestStore(t, mem)
		r := strandRole(t, ctx, svc, mem, "acme", "reader")
		s := &kvRoleStore{store: guardlessKVStore{KVStore: mem}, atomicIdentity: true}
		var se *StoreError
		if err := s.RepairIndexes(ctx, r); !errors.As(err, &se) {
			t.Fatalf("RepairIndexes = %v, want *StoreError", err)
		}
	})
}

type indexRepairer interface {
	RepairIndexes(ctx context.Context, r *Role) error
}

func TestRoutingRoleService_RepairIndexes(t *testing.T) {
	newRouted := func(t *testing.T) (*fakeResolver, *faultStore, indexRepairer, RoleServicer) {
		t.Helper()
		tenantStore := newFaultStore()
		resolver := &fakeResolver{
			shared:  newFakeKVStore(),
			tenants: map[string]kvstore.KVStore{"acme": tenantStore},
			sealed:  map[string]bool{},
		}
		svc, err := NewRoutingService(resolver)
		if err != nil {
			t.Fatalf("NewRoutingService: %v", err)
		}
		rep, ok := svc.(indexRepairer)
		if !ok {
			t.Fatalf("%T does not repair indexes", svc)
		}
		return resolver, tenantStore, rep, svc
	}
	ctx := tenant.WithTenantID(context.Background(), "acme")

	t.Run("repairs through the tenant's own store", func(t *testing.T) {
		_, tenantStore, rep, svc := newRouted(t)
		r := strandRole(t, ctx, svc, tenantStore, "acme", "reader")
		// The caller's role may leave the tenant to the context.
		if err := rep.RepairIndexes(ctx, &Role{ID: r.ID, Name: r.Name}); err != nil {
			t.Fatalf("RepairIndexes: %v", err)
		}
		assertIndexed(t, ctx, svc, tenantStore, r)
	})

	t.Run("nil role", func(t *testing.T) {
		_, _, rep, _ := newRouted(t)
		var ve *ValidationError
		if err := rep.RepairIndexes(ctx, nil); !errors.As(err, &ve) {
			t.Fatalf("RepairIndexes(nil) = %v, want *ValidationError", err)
		}
	})

	t.Run("another tenant's role is refused", func(t *testing.T) {
		_, _, rep, _ := newRouted(t)
		if err := rep.RepairIndexes(ctx, &Role{ID: "x", Name: "reader", TenantID: "globex"}); err == nil {
			t.Fatal("RepairIndexes across tenants succeeded")
		}
	})

	t.Run("a routed store that cannot repair is refused", func(t *testing.T) {
		_, tenantStore, rep, svc := newRouted(t)
		r := strandRole(t, ctx, svc, tenantStore, "acme", "reader")
		routed, ok := svc.(*routingRoleService)
		if !ok {
			t.Fatalf("NewRoutingService returned %T", svc)
		}
		// An embedder's wrapper around the tenant's store: it serves roles
		// but is not the kvRoleStore whose keys the repair writes.
		cached, _ := routed.stores.Load(tenantStore)
		routed.stores.Store(tenantStore, struct{ RoleServicer }{cached.(RoleServicer)})
		var se *StoreError
		if err := rep.RepairIndexes(ctx, r); !errors.As(err, &se) {
			t.Fatalf("RepairIndexes = %v, want *StoreError", err)
		}
		if raw, _ := tenantStore.Get(ctx, nameIndexKey("acme", "reader")); raw != nil {
			t.Fatal("a refused repair wrote the name index")
		}
	})

	t.Run("a sealed tenant fails closed", func(t *testing.T) {
		resolver, tenantStore, rep, svc := newRouted(t)
		r := strandRole(t, ctx, svc, tenantStore, "acme", "reader")
		resolver.sealed["acme"] = true
		if err := rep.RepairIndexes(ctx, r); err == nil {
			t.Fatal("RepairIndexes on a sealed tenant succeeded")
		}
		if raw, _ := tenantStore.Get(ctx, nameIndexKey("acme", "reader")); raw != nil {
			t.Fatal("a sealed tenant's name index was written")
		}
	})
}
