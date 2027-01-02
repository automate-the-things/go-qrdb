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

package database

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// tenantContext returns a context with the given tenant ID set.
func tenantContext(tenantID string) context.Context {
	return tenant.WithTenantID(context.Background(), tenantID)
}

func TestManager_CreateForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := validMemoryConfig("tenant-a-db")
	db, err := mgr.CreateForTenant(ctx, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}
	if db.TenantID() != "tenant-a" {
		t.Errorf("TenantID() = %q, want %q", db.TenantID(), "tenant-a")
	}
	if db.Name() != "tenant-a-db" {
		t.Errorf("Name() = %q, want %q", db.Name(), "tenant-a-db")
	}
}

func TestManager_CreateForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := context.Background()
	cfg := validMemoryConfig("db1")
	_, err := mgr.CreateForTenant(ctx, cfg)
	if err == nil {
		t.Fatal("CreateForTenant() with no tenant = nil, want error")
	}
	var tidErr *TenantIDRequiredError
	if !errors.As(err, &tidErr) {
		t.Fatalf("error type = %T, want *TenantIDRequiredError", err)
	}
}

func TestManager_GetForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := validMemoryConfig("get-tenant-db")
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	db, err := mgr.GetForTenant(ctx, "get-tenant-db")
	if err != nil {
		t.Fatalf("GetForTenant() error = %v", err)
	}
	if db.TenantID() != "tenant-a" {
		t.Errorf("TenantID() = %q, want %q", db.TenantID(), "tenant-a")
	}
}

func TestManager_GetForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("cross-tenant-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	_, err := mgr.GetForTenant(ctxB, "cross-tenant-db")
	if err == nil {
		t.Fatal("GetForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
	if accessErr.Name != "cross-tenant-db" {
		t.Errorf("Name = %q, want %q", accessErr.Name, "cross-tenant-db")
	}
}

// TestManager_GetForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_GetForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	_, err := mgr.GetForTenant(context.Background(), "any-db")
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("GetForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_GetForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	_, err := mgr.GetForTenant(ctx, "nonexistent-db")
	if err == nil {
		t.Fatal("GetForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

func TestManager_ListForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	ctxB := tenantContext("tenant-b")

	if _, err := mgr.CreateForTenant(ctxA, validMemoryConfig("a-db1")); err != nil {
		t.Fatalf("CreateForTenant(a-db1) error = %v", err)
	}
	if _, err := mgr.CreateForTenant(ctxA, validMemoryConfig("a-db2")); err != nil {
		t.Fatalf("CreateForTenant(a-db2) error = %v", err)
	}
	if _, err := mgr.CreateForTenant(ctxB, validMemoryConfig("b-db1")); err != nil {
		t.Fatalf("CreateForTenant(b-db1) error = %v", err)
	}

	listA, err := mgr.ListForTenant(ctxA)
	if err != nil {
		t.Fatalf("ListForTenant(a) error = %v", err)
	}
	if len(listA) != 2 {
		t.Fatalf("ListForTenant(a) = %d entries, want 2", len(listA))
	}

	listB, err := mgr.ListForTenant(ctxB)
	if err != nil {
		t.Fatalf("ListForTenant(b) error = %v", err)
	}
	if len(listB) != 1 {
		t.Fatalf("ListForTenant(b) = %d entries, want 1", len(listB))
	}
	if listB[0].Name != "b-db1" {
		t.Errorf("ListForTenant(b)[0].Name = %q, want %q", listB[0].Name, "b-db1")
	}
}

func TestManager_ListForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	// No tenant is the system tenant, which lists its own databases -- here
	// none -- rather than being refused.
	infos, err := mgr.ListForTenant(context.Background())
	if err != nil || len(infos) != 0 {
		t.Fatalf("ListForTenant() with no tenant = %v, %v; want an empty list", infos, err)
	}
}

func TestManager_ListForTenant_Sorted(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-sort")
	for _, name := range []string{"zebra", "alpha", "mango"} {
		if _, err := mgr.CreateForTenant(ctx, validMemoryConfig(name)); err != nil {
			t.Fatalf("CreateForTenant(%q) error = %v", name, err)
		}
	}

	list, err := mgr.ListForTenant(ctx)
	if err != nil {
		t.Fatalf("ListForTenant() error = %v", err)
	}
	expected := []string{"alpha", "mango", "zebra"}
	for i, want := range expected {
		if list[i].Name != want {
			t.Errorf("list[%d].Name = %q, want %q", i, list[i].Name, want)
		}
	}
}

func TestManager_ListForTenant_Empty(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("empty-tenant")
	list, err := mgr.ListForTenant(ctx)
	if err != nil {
		t.Fatalf("ListForTenant() error = %v", err)
	}
	if len(list) != 0 {
		t.Errorf("ListForTenant() for empty tenant = %d entries, want 0", len(list))
	}
}

func TestManager_DropForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := validMemoryConfig("drop-tenant-db")
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	if err := mgr.DropForTenant(ctx, "drop-tenant-db"); err != nil {
		t.Fatalf("DropForTenant() error = %v", err)
	}

	_, err := mgr.Get("drop-tenant-db")
	if err == nil {
		t.Fatal("Get() after DropForTenant() = nil, want error")
	}
}

func TestManager_DropForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("no-drop-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	err := mgr.DropForTenant(ctxB, "no-drop-db")
	if err == nil {
		t.Fatal("DropForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
}

// TestManager_GetForTenant_CrossTenantDroppingIndistinguishableFromMissing is
// SEC-8(b): GetOwned (then getOwned) used to resolve ownership through Get, whose drop-fence
// refusal (DroppingError) fires before ownership is ever checked. A probe of
// another tenant's DROPPING database therefore answered 409/ABORTED while the
// identical probe of a name nobody holds answered 404/NOT_FOUND -- an oracle
// telling tenant B that tenant A's database exists and is mid-drop. Both
// answers must now be the same NotFoundError, byte for byte once the name is
// normalized out.
func TestManager_GetForTenant_CrossTenantDroppingIndistinguishableFromMissing(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("acme-ledger")
	db, err := mgr.CreateForTenant(ctxA, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}
	db.SetDropping(true)

	_, owned := mgr.GetOwned("acme-ledger", "tenant-b")
	_, missing := mgr.GetOwned("nobody-has-this", "tenant-b")

	var ownedNotFound, missingNotFound *NotFoundError
	if !errors.As(owned, &ownedNotFound) {
		t.Fatalf("cross-tenant probe of a DROPPING database = %v (%T), want *NotFoundError", owned, owned)
	}
	if !errors.As(missing, &missingNotFound) {
		t.Fatalf("probe of a missing database = %v (%T), want *NotFoundError", missing, missing)
	}
	if ownedNotFound.Error() == "" || missingNotFound.Error() == "" {
		t.Fatal("empty error message")
	}

	// The same probe through the exported, context-based accessor (what an
	// HTTP handler actually calls) must agree.
	if _, err := mgr.GetForTenant(tenantContext("tenant-b"), "acme-ledger"); !errors.As(err, &ownedNotFound) {
		t.Fatalf("GetForTenant cross-tenant on a DROPPING database = %v (%T), want *NotFoundError", err, err)
	}
}

// TestManager_DropForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_DropForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.DropForTenant(context.Background(), "any-db")
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("DropForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_DropForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	err := mgr.DropForTenant(ctx, "nonexistent-db")
	if err == nil {
		t.Fatal("DropForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

func TestManager_UpdateProtocolForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := validMemoryConfig("proto-tenant-db")
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	protocol := ProtocolConfig{MySQL: true, PostgreSQL: true}
	if err := mgr.UpdateProtocolForTenant(ctx, "proto-tenant-db", protocol); err != nil {
		t.Fatalf("UpdateProtocolForTenant() error = %v", err)
	}

	db, err := mgr.Get("proto-tenant-db")
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if !db.ProtocolConfig().MySQL {
		t.Error("ProtocolConfig().MySQL = false, want true")
	}
}

func TestManager_UpdateProtocolForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("proto-cross-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	err := mgr.UpdateProtocolForTenant(ctxB, "proto-cross-db", ProtocolConfig{MySQL: true})
	if err == nil {
		t.Fatal("UpdateProtocolForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
}

func TestManager_UpdateEtcdForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	// etcd needs a replicated log: only a raft-backend database may enable it.
	cfg := validMemoryConfig("etcd-tenant-db")
	cfg.Backend = BackendRaft
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	etcd := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"}
	if err := mgr.UpdateEtcdForTenant(ctx, "etcd-tenant-db", etcd); err != nil {
		t.Fatalf("UpdateEtcdForTenant() error = %v", err)
	}
}

// TestManager_ProtocolAndEtcdUpdatesAreSeparate: an update of the MySQL or
// PostgreSQL setting leaves the etcd setting as it was, in memory and in the
// catalog record, and never reaches the etcd observer; an etcd update sets
// and clears etcd alone.
func TestManager_ProtocolAndEtcdUpdatesAreSeparate(t *testing.T) {
	const name = "separate-db"
	ctx := tenantContext("tenant-a")
	etcd := &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379", AdvertiseClientURLs: []string{"https://db.example:2379"}}

	updates := map[string]func(*Manager, ProtocolConfig) error{
		"UpdateProtocol": func(m *Manager, p ProtocolConfig) error { return m.UpdateProtocol(name, p) },
		"UpdateProtocolForTenant": func(m *Manager, p ProtocolConfig) error {
			return m.UpdateProtocolForTenant(ctx, name, p)
		},
	}
	for verb, update := range updates {
		t.Run(verb, func(t *testing.T) {
			mgr := newTestManager(t)
			defer func() { _ = mgr.Close() }()
			cfg := validMemoryConfig(name)
			cfg.Backend = BackendRaft
			if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
				t.Fatalf("CreateForTenant() error = %v", err)
			}
			notified := 0
			mgr.SetEtcdObserver(func(_, _ string, _ *EtcdConfig) error {
				notified++
				return nil
			})
			assertProtocol := func(step string, want ProtocolConfig, wantNotified int) {
				t.Helper()
				db, err := mgr.Get(name)
				if err != nil {
					t.Fatalf("%s: Get() error = %v", step, err)
				}
				if got := db.ProtocolConfig(); !sameProtocol(got, want) {
					t.Fatalf("%s: ProtocolConfig() = %+v (etcd %+v), want %+v (etcd %+v)", step, got, got.Etcd, want, want.Etcd)
				}
				if got := catalogRecord(t, mgr, "tenant-a", name).Protocol; !sameProtocol(got, want) {
					t.Fatalf("%s: catalog protocol = %+v (etcd %+v), want %+v (etcd %+v)", step, got, got.Etcd, want, want.Etcd)
				}
				if notified != wantNotified {
					t.Fatalf("%s: etcd observer called %d times, want %d", step, notified, wantNotified)
				}
			}

			if err := mgr.UpdateEtcdForTenant(ctx, name, etcd); err != nil {
				t.Fatalf("UpdateEtcdForTenant() error = %v", err)
			}
			assertProtocol("etcd set", ProtocolConfig{Etcd: etcd}, 1)

			if err := update(mgr, ProtocolConfig{MySQL: true, PostgreSQL: true}); err != nil {
				t.Fatalf("%s(on) error = %v", verb, err)
			}
			assertProtocol("protocols on", ProtocolConfig{MySQL: true, PostgreSQL: true, Etcd: etcd}, 1)

			// An etcd setting handed to this verb is not applied either.
			if err := update(mgr, ProtocolConfig{PostgreSQL: true, Etcd: &EtcdConfig{}}); err != nil {
				t.Fatalf("%s(mysql off) error = %v", verb, err)
			}
			assertProtocol("mysql off", ProtocolConfig{PostgreSQL: true, Etcd: etcd}, 1)

			if err := mgr.UpdateEtcdForTenant(ctx, name, nil); err != nil {
				t.Fatalf("UpdateEtcdForTenant(nil) error = %v", err)
			}
			assertProtocol("etcd cleared", ProtocolConfig{PostgreSQL: true}, 2)
		})
	}
}

func TestManager_UpdateEtcdForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("etcd-cross-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	err := mgr.UpdateEtcdForTenant(ctxB, "etcd-cross-db", &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"})
	if err == nil {
		t.Fatal("UpdateEtcdForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
}

func TestManager_UpdateRaftForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := DatabaseConfig{Name: "raft-tenant-db", Backend: BackendRaft}
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	raft := &DatabaseRaftConfig{ClusterMode: RaftNone}
	if err := mgr.UpdateRaftForTenant(ctx, "raft-tenant-db", raft); err != nil {
		t.Fatalf("UpdateRaftForTenant() error = %v", err)
	}
}

func TestManager_UpdateRaftForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("raft-cross-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	err := mgr.UpdateRaftForTenant(ctxB, "raft-cross-db", &DatabaseRaftConfig{ClusterMode: RaftNone})
	if err == nil {
		t.Fatal("UpdateRaftForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
}

// TestManager_UpdateBarrierForTenant verifies that enabling a barrier via
// UpdateBarrierForTenant on a database that was created WITHOUT one active
// is rejected: enabling after creation is a re-encryption migration this
// method does not perform (see Manager.UpdateBarrier).
func TestManager_UpdateBarrierForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := validDedicatedMemoryConfig(t, "barrier-tenant-db")
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	barrier := &DatabaseBarrierConfig{Enabled: true, Mode: "passphrase"}
	err := mgr.UpdateBarrierForTenant(ctx, "barrier-tenant-db", barrier)
	if err == nil {
		t.Fatal("UpdateBarrierForTenant() enabling a never-active barrier = nil, want *BarrierMigrationNotSupportedError")
	}
	var migErr *BarrierMigrationNotSupportedError
	if !errors.As(err, &migErr) {
		t.Fatalf("error type = %T, want *BarrierMigrationNotSupportedError", err)
	}
}

func TestManager_UpdateBarrierForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("barrier-cross-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	err := mgr.UpdateBarrierForTenant(ctxB, "barrier-cross-db", &DatabaseBarrierConfig{Enabled: true})
	if err == nil {
		t.Fatal("UpdateBarrierForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
}

func TestManager_UpdateConnectionForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	cfg := validMemoryConfig("conn-tenant-db")
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	if err := mgr.UpdateConnectionForTenant(ctx, "conn-tenant-db", conn); err != nil {
		t.Fatalf("UpdateConnectionForTenant() error = %v", err)
	}
}

func TestManager_UpdateConnectionForTenant_CrossTenantDenied(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	cfg := validMemoryConfig("conn-cross-db")
	if _, err := mgr.CreateForTenant(ctxA, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	ctxB := tenantContext("tenant-b")
	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	err := mgr.UpdateConnectionForTenant(ctxB, "conn-cross-db", conn)
	if err == nil {
		t.Fatal("UpdateConnectionForTenant() cross-tenant = nil, want error")
	}
	var accessErr *NotFoundError
	if !errors.As(err, &accessErr) {
		t.Fatalf("error type = %T, want *NotFoundError (another tenant's database is answered as missing)", err)
	}
}

func TestManager_CreateForTenant_TenantIDInInfo(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-info")
	cfg := validMemoryConfig("info-tenant-db")
	db, err := mgr.CreateForTenant(ctx, cfg)
	if err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	info := db.Info()
	if info.TenantID != "tenant-info" {
		t.Errorf("Info().TenantID = %q, want %q", info.TenantID, "tenant-info")
	}
}

func TestManager_UpdateProtocolForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	err := mgr.UpdateProtocolForTenant(ctx, "nonexistent-db", ProtocolConfig{MySQL: true})
	if err == nil {
		t.Fatal("UpdateProtocolForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateProtocolForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_UpdateProtocolForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateProtocolForTenant(context.Background(), "any-db", ProtocolConfig{})
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("UpdateProtocolForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_UpdateEtcdForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	err := mgr.UpdateEtcdForTenant(ctx, "nonexistent-db", &EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379"})
	if err == nil {
		t.Fatal("UpdateEtcdForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateEtcdForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_UpdateEtcdForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateEtcdForTenant(context.Background(), "any-db", nil)
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("UpdateEtcdForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_UpdateRaftForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	err := mgr.UpdateRaftForTenant(ctx, "nonexistent-db", &DatabaseRaftConfig{ClusterMode: RaftNone})
	if err == nil {
		t.Fatal("UpdateRaftForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateRaftForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_UpdateRaftForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateRaftForTenant(context.Background(), "any-db", nil)
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("UpdateRaftForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_UpdateBarrierForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	err := mgr.UpdateBarrierForTenant(ctx, "nonexistent-db", &DatabaseBarrierConfig{Enabled: true})
	if err == nil {
		t.Fatal("UpdateBarrierForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateBarrierForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_UpdateBarrierForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateBarrierForTenant(context.Background(), "any-db", nil)
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("UpdateBarrierForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_UpdateConnectionForTenant_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-a")
	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	err := mgr.UpdateConnectionForTenant(ctx, "nonexistent-db", conn)
	if err == nil {
		t.Fatal("UpdateConnectionForTenant() for nonexistent db = nil, want error")
	}
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("error type = %T, want *NotFoundError", err)
	}
}

// TestManager_UpdateConnectionForTenant_NoTenant: a context with no tenant is the system tenant, held to
// the ownership rule rather than refused; it owns no database named any-db,
// so the name is answered as missing.
func TestManager_UpdateConnectionForTenant_NoTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	err := mgr.UpdateConnectionForTenant(context.Background(), "any-db", nil)
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("UpdateConnectionForTenant() with no tenant = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_ListForTenant_TenantIDInInfo(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctx := tenantContext("tenant-list-info")
	cfg := validMemoryConfig("list-info-db")
	if _, err := mgr.CreateForTenant(ctx, cfg); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	list, err := mgr.ListForTenant(ctx)
	if err != nil {
		t.Fatalf("ListForTenant() error = %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("ListForTenant() = %d entries, want 1", len(list))
	}
	if list[0].TenantID != "tenant-list-info" {
		t.Errorf("list[0].TenantID = %q, want %q", list[0].TenantID, "tenant-list-info")
	}
}

// ---------------------------------------------------------------------------
// TenantDatabases -- the catalog behind the tenant teardown's refusal
// (go-qrdb#413)
// ---------------------------------------------------------------------------

// TestTenantDatabases_ReturnsOnlyTheTenantsOwn is the property the refusal
// rests on: a tenant is refused for ITS databases, never another's.
func TestTenantDatabases_ReturnsOnlyTheTenantsOwn(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })

	for _, tc := range []struct{ name, owner string }{
		{"ledger", "acme"},
		{"reports", "acme"},
		{"books", "globex"},
	} {
		if _, err := m.Create(DatabaseConfig{
			Name: tc.name, TenantID: tc.owner,
			Backend: BackendMemory,
		}); err != nil {
			t.Fatalf("Create %s: %v", tc.name, err)
		}
	}

	got, err := m.TenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	if len(got) != 2 || got[0] != "ledger" || got[1] != "reports" {
		t.Errorf("TenantDatabases(acme) = %v, want [ledger reports] sorted", got)
	}

	other, err := m.TenantDatabases(ctx, "globex")
	if err != nil {
		t.Fatalf("TenantDatabases(globex): %v", err)
	}
	if len(other) != 1 || other[0] != "books" {
		t.Errorf("TenantDatabases(globex) = %v, want [books]", other)
	}
}

// TestTenantDatabases_UnknownTenantOwnsNone: "none" is not an error, because
// a tenant with no databases is exactly the tenant a delete may proceed on.
func TestTenantDatabases_UnknownTenantOwnsNone(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })

	got, err := m.TenantDatabases(ctx, "never-existed")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("TenantDatabases(unknown) = %v, want none", got)
	}
}

// TestTenantDatabases_SystemTenantSeesUnownedDatabases matches
// GetForTenant's view: a database recorded with no owner belongs to the
// system tenant, and the two must not disagree about that.
func TestTenantDatabases_SystemTenantSeesUnownedDatabases(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })

	if _, err := m.Create(DatabaseConfig{
		Name: "bootstrap", Backend: BackendMemory,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := m.Create(DatabaseConfig{
		Name: "owned", TenantID: "acme", Backend: BackendMemory,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := m.TenantDatabases(ctx, tenantid.System)
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	if len(got) != 1 || got[0] != "bootstrap" {
		t.Errorf("TenantDatabases(system) = %v, want [bootstrap]", got)
	}
}

// TestTenantDatabases_ReflectsADrop closes the loop the refusal describes:
// drop the databases and the tenant becomes deletable.
func TestTenantDatabases_ReflectsADrop(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })

	if _, err := m.Create(DatabaseConfig{
		Name: "ledger", TenantID: "acme", Backend: BackendMemory,
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := m.Drop(ctx, "ledger"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	got, err := m.TenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("TenantDatabases after the drop = %v, want none", got)
	}
}

// TestManager_CloseTenant_ClosesOnlyThatTenantsDatabases covers a tenant
// home's close through the default factory: the tenant's open on-disk
// databases close and leave the manager, its memory database, whose only
// copy is its open store, stays open with every record written to it, and
// another tenant's database stays open.
func TestManager_CloseTenant_ClosesOnlyThatTenantsDatabases(t *testing.T) {
	ctx := context.Background()
	m := newCatalogManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })

	acme, err := m.Create(DatabaseConfig{Name: "ledger", TenantID: "acme", Backend: BackendPebble})
	if err != nil {
		t.Fatalf("Create acme: %v", err)
	}
	cache, err := m.Create(DatabaseConfig{Name: "cache", TenantID: "acme", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create acme cache: %v", err)
	}
	if err := cache.Backend().Put(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	globex, err := m.Create(DatabaseConfig{Name: "orders", TenantID: "globex", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create globex: %v", err)
	}

	if err := m.CloseTenant("acme"); err != nil {
		t.Fatalf("CloseTenant: %v", err)
	}
	if acme.Status() == StatusOpen {
		t.Errorf("acme database status = %v after CloseTenant, want closed", acme.Status())
	}
	if globex.Status() != StatusOpen {
		t.Errorf("globex database status = %v after closing acme, want open", globex.Status())
	}
	if _, ok := m.databases.Load(dbKey{tenant: "acme", name: "ledger"}); ok {
		t.Error("acme database still held by the manager after CloseTenant")
	}
	if _, ok := m.databases.Load(dbKey{tenant: "globex", name: "orders"}); !ok {
		t.Error("globex database dropped from the manager by closing acme")
	}
	// The memory database is kept, with what was written to it.
	if got, ok := m.databases.Load(dbKey{tenant: "acme", name: "cache"}); !ok || got != cache {
		t.Fatalf("acme memory database evicted by CloseTenant (held %v)", ok)
	}
	if v, err := cache.Backend().Get(ctx, []byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("memory database record after CloseTenant = %q, %v; want \"v\"", v, err)
	}
	// A second close of a tenant with nothing on disk open is a no-op.
	if err := m.CloseTenant("acme"); err != nil {
		t.Fatalf("second CloseTenant: %v", err)
	}
}

// TestManager_CloseTenant_KeepsMemoryStoreDatabases pins go-qrdb#1771
// round 6 P0 3: a database the binding factory holds in a memory store of
// its own has no copy anywhere else, so a tenant migration's CloseTenant
// keeps it open instead of evicting (and losing) it; a database in an
// on-disk store of its own is still closed.
func TestManager_CloseTenant_KeepsMemoryStoreDatabases(t *testing.T) {
	root := t.TempDir()
	bindings := map[string]*Binding{
		"cache":  {TenantID: "acme", Database: "cache", Backend: BackendMemory, Encryptor: EncryptorTenant},
		"ledger": {TenantID: "acme", Database: "ledger", Backend: BackendPebble, DataRoot: filepath.Join(root, "ledger"), Encryptor: EncryptorTenant},
	}
	f := &migrationFactory{bindings: bindings, described: bindings}
	m := newMigrationManager(t, f, nil, nil)
	t.Cleanup(func() { _ = m.Close() })
	cache, err := m.Create(DatabaseConfig{Name: "cache", TenantID: "acme", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create cache: %v", err)
	}
	ledger, err := m.Create(DatabaseConfig{Name: "ledger", TenantID: "acme", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create ledger: %v", err)
	}
	if err := m.CloseTenant("acme"); err != nil {
		t.Fatalf("CloseTenant: %v", err)
	}
	if cache.Status() != StatusOpen {
		t.Fatalf("memory-store database status = %v after CloseTenant, want open", cache.Status())
	}
	if got, ok := m.databases.Load(dbKey{tenant: "acme", name: "cache"}); !ok || got != cache {
		t.Fatal("memory-store database evicted by CloseTenant: its contents are lost")
	}
	if ledger.Status() == StatusOpen {
		t.Fatalf("on-disk database status = %v after CloseTenant, want closed", ledger.Status())
	}
}

// A binding lookup that fails during CloseTenant cannot tell a memory store
// from an on-disk one: the database stays open and the error is returned, so
// a transient lookup failure never discards the only copy of its contents.
func TestManager_CloseTenant_BindingLookupErrorKeepsDatabaseOpen(t *testing.T) {
	bindings := map[string]*Binding{
		"cache": {TenantID: "acme", Database: "cache", Backend: BackendMemory, Encryptor: EncryptorTenant},
	}
	f := &migrationFactory{bindings: bindings, described: bindings}
	m := newMigrationManager(t, f, nil, nil)
	t.Cleanup(func() { _ = m.Close() })
	cache, err := m.Create(DatabaseConfig{Name: "cache", TenantID: "acme", Backend: BackendMemory})
	if err != nil {
		t.Fatalf("Create cache: %v", err)
	}
	lookup := errors.New("tenant lookup unavailable")
	f.errs = map[string]error{"cache": lookup}
	if err := m.CloseTenant("acme"); !errors.Is(err, lookup) {
		t.Fatalf("CloseTenant = %v, want the binding lookup error", err)
	}
	if cache.Status() != StatusOpen {
		t.Fatalf("database status = %v after a failed lookup, want open", cache.Status())
	}
	if got, ok := m.databases.Load(dbKey{tenant: "acme", name: "cache"}); !ok || got != cache {
		t.Fatal("database evicted after a failed binding lookup: its contents are lost")
	}
}

func TestTenantRecords_ListsARecordThisNodeHasNotOpened(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	creator := newCatalogManager(nil, dir)
	lister := newCatalogManager(nil, dir)
	t.Cleanup(func() { _ = creator.Close(); _ = lister.Close() })

	for _, name := range []string{"reports", "ledger"} {
		if _, err := creator.Create(DatabaseConfig{
			Name: name, TenantID: "acme", Backend: BackendMemory,
			Protocol: ProtocolConfig{MySQL: true},
		}); err != nil {
			t.Fatalf("Create %s: %v", name, err)
		}
	}

	got, err := lister.TenantRecords(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantRecords: %v", err)
	}
	if len(got) != 2 || got[0].Name != "ledger" || got[1].Name != "reports" {
		t.Fatalf("TenantRecords(acme) = %v, want [ledger reports] sorted", got)
	}
	if !got[0].Protocol.MySQL {
		t.Errorf("TenantRecords carries the recorded protocol: got %+v", got[0].Protocol)
	}
	if _, open := lister.Local("ledger", "acme"); open {
		t.Error("TenantRecords opened a database; it must only read the catalog")
	}
}

func TestTenantRecords_WithoutACatalogFailsTyped(t *testing.T) {
	m := NewManager(nil, t.TempDir())
	t.Cleanup(func() { _ = m.Close() })

	_, err := m.TenantRecords(context.Background(), "acme")
	var required *CatalogRequiredError
	if !errors.As(err, &required) {
		t.Fatalf("TenantRecords without a catalog = %v, want *CatalogRequiredError", err)
	}
}
