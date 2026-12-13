package service

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TestTenantTransferStore_RefusesRemoteDatabase refuses, at export, a
// database that proxies to a remote server: the bundle carries no
// connection, so the destination could not create it.
func TestTenantTransferStore_RefusesRemoteDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme", Name: "proxied", Backend: database.BackendMemory, Mode: database.ModeRemote,
		Connection: &database.DatabaseConnectionConfig{Transport: "grpc", Address: "db.example:7443"},
	}); err != nil {
		t.Fatalf("create remote database: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	exporter := newTenantExportService(t)
	SetTenantTransferStore(exporter, store, store)

	_, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
	var remote *TenantDatabaseRemoteError
	if !errors.As(err, &remote) || remote.TenantID != "acme" || remote.Database != "proxied" {
		t.Fatalf("ExportTenantBundle = %v, want a TenantDatabaseRemoteError for acme/proxied", err)
	}
}

// dedicatedWALSnapshot exports acme/orders, created with a dedicated WAL.
func dedicatedWALSnapshot(t *testing.T) []byte {
	t.Helper()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory, DedicatedWAL: true}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	snap, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	cfg, _, err := decodeTenantDatabaseSnapshot(snap)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !cfg.DedicatedWAL {
		t.Fatal("the snapshot dropped the database's dedicated WAL")
	}
	return snap
}

// clearingProvisioner creates a database but reports it without the
// dedicated WAL asked for, as a destination that cannot place one does.
type clearingProvisioner struct{ recordingProvisioner }

func (p *clearingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.recordingProvisioner.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	return &database.DatabaseInfo{Name: cfg.Name, DedicatedWAL: false}, nil
}

// TestTenantTransferStore_DedicatedWAL carries a database's dedicated WAL
// through the snapshot, restores it on a destination that honours it, and
// refuses one that cannot: a tenant off the raft rung, or a provisioner
// that clears the flag (whose database is dropped again).
func TestTenantTransferStore_DedicatedWAL(t *testing.T) {
	ctx := context.Background()
	snap := dedicatedWALSnapshot(t)

	t.Run("raft destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
			t.Fatalf("RestoreTenantDatabase: %v", err)
		}
		db, err := mgr.GetOwned("orders", "acme")
		if err != nil || !db.Config().DedicatedWAL {
			t.Fatalf("restored database = %v (%v), want a dedicated WAL", db, err)
		}
	})

	t.Run("barrier destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationBarrier})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) || wal.Database != "orders" {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
			t.Fatalf("a refused restore created %v", names)
		}
	})

	t.Run("flag cleared", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		prov := &clearingProvisioner{recordingProvisioner{mgr: mgr}}
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr),
			WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
			t.Fatalf("dropped = %v, want the database without its dedicated WAL dropped", prov.dropped)
		}
	})
}
