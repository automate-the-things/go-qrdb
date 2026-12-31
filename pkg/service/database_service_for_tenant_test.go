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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package service

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// newTestDatabaseServiceWithOpts creates a DatabaseService backed by a real
// Manager, with optional functional options applied.
func newTestDatabaseServiceWithOpts(t *testing.T, opts ...DatabaseServiceOption) DatabaseServicer {
	t.Helper()
	dataDir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	mgr := databasetest.NewManager(logger, dataDir)
	t.Cleanup(func() { _ = mgr.Close() })
	return NewDatabaseService(mgr, opts...)
}

func TestWithBarrierManager_Option(t *testing.T) {
	// A nil manager passed through the option leaves the service without one.
	svc := newTestDatabaseServiceWithOpts(t, WithBarrierManager(nil))
	if svc == nil {
		t.Fatal("expected non-nil service")
	}
	// SealDatabase on the caller's own database should still return
	// BarrierManagerNotConfiguredError since we passed nil.
	if _, err := svc.Create(testDBConfig("db")); err != nil {
		t.Fatal(err)
	}
	err := svc.SealDatabase(context.Background(), "db")
	var bmErr *BarrierManagerNotConfiguredError
	if !errors.As(err, &bmErr) {
		t.Fatalf("expected *BarrierManagerNotConfiguredError, got %T: %v", err, bmErr)
	}
}

func TestDatabaseService_UpdateEtcd_Success(t *testing.T) {
	svc := newTestDatabaseService(t)

	if _, err := svc.Create(testEtcdDBConfig("etcd-db")); err != nil {
		t.Fatalf("Create() error: %v", err)
	}

	etcdCfg := &database.EtcdConfig{
		Enabled:    true,
		ListenAddr: "localhost:2379",
	}
	info, err := svc.UpdateEtcd("etcd-db", etcdCfg)
	if err != nil {
		t.Fatalf("UpdateEtcd() unexpected error: %v", err)
	}
	if info.Name != "etcd-db" {
		t.Errorf("UpdateEtcd().Name = %q, want %q", info.Name, "etcd-db")
	}
}

func TestDatabaseService_UpdateEtcd_NotFound(t *testing.T) {
	svc := newTestDatabaseService(t)

	_, err := svc.UpdateEtcd("phantom-db", &database.EtcdConfig{})
	if err == nil {
		t.Fatal("UpdateEtcd() returned nil, want error")
	}
	var notFound *database.NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("expected *database.NotFoundError, got %T: %v", err, err)
	}
}

func TestDatabaseService_UnsealDatabase_NoBarrierManager(t *testing.T) {
	svc := newTestDatabaseService(t)
	if _, err := svc.Create(testDBConfig("db")); err != nil {
		t.Fatal(err)
	}

	err := svc.UnsealDatabase(context.Background(), "db", seal.Credentials{})
	if err == nil {
		t.Fatal("UnsealDatabase() returned nil, want *BarrierManagerNotConfiguredError")
	}
	var bmErr *BarrierManagerNotConfiguredError
	if !errors.As(err, &bmErr) {
		t.Fatalf("expected *BarrierManagerNotConfiguredError, got %T: %v", err, err)
	}
}

func TestDatabaseService_DatabaseBarrierStatus_NilBarrierMgrTyped(t *testing.T) {
	// Use the typed struct directly to access unexported field.
	svc := newTestDatabaseService(t)
	if _, err := svc.Create(testDBConfig("db")); err != nil {
		t.Fatal(err)
	}
	s, ok := svc.(*DatabaseService)
	if !ok || s.barrierMgr != nil {
		t.Fatal("the test needs a *DatabaseService with no barrier manager")
	}
	_, err := s.DatabaseBarrierStatus(context.Background(), "db")
	var bmErr *BarrierManagerNotConfiguredError
	if !errors.As(err, &bmErr) {
		t.Fatalf("expected *BarrierManagerNotConfiguredError, got %T: %v", err, err)
	}
}

func TestDatabaseService_CreateForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-alpha")

	info, err := svc.CreateForTenant(ctx, testDBConfig("t-create-db"))
	if err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}
	if info.Name != "t-create-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-create-db")
	}
}

func TestDatabaseService_CreateForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	// A system/no-tenant context routes to the admin (cross-tenant) path,
	// which is not ownership-restricted, so the create succeeds.
	info, err := svc.CreateForTenant(context.Background(), testDBConfig("sys-create-db"))
	if err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	if info.Name != "sys-create-db" {
		t.Errorf("Name = %q, want %q", info.Name, "sys-create-db")
	}
}

func TestDatabaseService_GetForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-beta")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-get-db")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	info, err := svc.GetForTenant(ctx, "t-get-db")
	if err != nil {
		t.Fatalf("GetForTenant() error: %v", err)
	}
	if info.Name != "t-get-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-get-db")
	}
}

func TestDatabaseService_GetForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	// System context routes to the admin path: create then get succeed.
	if _, err := svc.CreateForTenant(context.Background(), testDBConfig("sys-get-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	info, err := svc.GetForTenant(context.Background(), "sys-get-db")
	if err != nil {
		t.Fatalf("GetForTenant() as system error: %v", err)
	}
	if info.Name != "sys-get-db" {
		t.Errorf("Name = %q, want %q", info.Name, "sys-get-db")
	}
}

func TestDatabaseService_ListForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-gamma")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-list-db1")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}
	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-list-db2")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	list, err := svc.ListForTenant(ctx)
	if err != nil {
		t.Fatalf("ListForTenant() error: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(list))
	}
}

func TestDatabaseService_ListForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	// System context routes to the admin (cross-tenant) list, which succeeds.
	if _, err := svc.CreateForTenant(context.Background(), testDBConfig("sys-list-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	list, err := svc.ListForTenant(context.Background())
	if err != nil {
		t.Fatalf("ListForTenant() as system error: %v", err)
	}
	if len(list) == 0 {
		t.Fatal("ListForTenant() as system returned no databases, want >= 1")
	}
}

func TestDatabaseService_DropForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-delta")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-drop-db")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	if err := svc.DropForTenant(ctx, "t-drop-db"); err != nil {
		t.Fatalf("DropForTenant() error: %v", err)
	}
}

func TestDatabaseService_DropForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	// System context routes to the admin path: create then drop succeed.
	if _, err := svc.CreateForTenant(context.Background(), testDBConfig("sys-drop-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	if err := svc.DropForTenant(context.Background(), "sys-drop-db"); err != nil {
		t.Fatalf("DropForTenant() as system error: %v", err)
	}
}

func TestDatabaseService_UpdateProtocolForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-proto")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-proto-db")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	info, err := svc.UpdateProtocolForTenant(ctx, "t-proto-db", database.ProtocolConfig{MySQL: true})
	if err != nil {
		t.Fatalf("UpdateProtocolForTenant() error: %v", err)
	}
	if info.Name != "t-proto-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-proto-db")
	}
	if !info.Protocol.MySQL {
		t.Error("Protocol.MySQL = false, want true")
	}
}

func TestDatabaseService_UpdateProtocolForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	if _, err := svc.CreateForTenant(context.Background(), testDBConfig("sys-proto-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	info, err := svc.UpdateProtocolForTenant(context.Background(), "sys-proto-db", database.ProtocolConfig{MySQL: true})
	if err != nil {
		t.Fatalf("UpdateProtocolForTenant() as system error: %v", err)
	}
	if !info.Protocol.MySQL {
		t.Error("Protocol.MySQL = false, want true")
	}
}

func TestDatabaseService_UpdateEtcdForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-etcd")

	if _, err := svc.CreateForTenant(ctx, testEtcdDBConfig("t-etcd-db")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	etcdCfg := &database.EtcdConfig{
		Enabled:    true,
		ListenAddr: "localhost:2379",
	}
	info, err := svc.UpdateEtcdForTenant(ctx, "t-etcd-db", etcdCfg)
	if err != nil {
		t.Fatalf("UpdateEtcdForTenant() error: %v", err)
	}
	if info.Name != "t-etcd-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-etcd-db")
	}
}

func TestDatabaseService_UpdateEtcdForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	if _, err := svc.CreateForTenant(context.Background(), testEtcdDBConfig("sys-etcd-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	info, err := svc.UpdateEtcdForTenant(context.Background(), "sys-etcd-db", &database.EtcdConfig{
		Enabled:    true,
		ListenAddr: "localhost:2379",
	})
	if err != nil {
		t.Fatalf("UpdateEtcdForTenant() as system error: %v", err)
	}
	if info.Name != "sys-etcd-db" {
		t.Errorf("Name = %q, want %q", info.Name, "sys-etcd-db")
	}
}

func TestDatabaseService_UpdateRaftForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-raft")

	if _, err := svc.CreateForTenant(ctx, testRaftDBConfig("t-raft-db")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	raftCfg := &database.DatabaseRaftConfig{
		ClusterMode: database.RaftLocal,
		ReplicaID:   1,
	}
	info, err := svc.UpdateRaftForTenant(ctx, "t-raft-db", raftCfg)
	if err != nil {
		t.Fatalf("UpdateRaftForTenant() error: %v", err)
	}
	if info.Name != "t-raft-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-raft-db")
	}
}

func TestDatabaseService_UpdateRaftForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	if _, err := svc.CreateForTenant(context.Background(), testRaftDBConfig("sys-raft-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	info, err := svc.UpdateRaftForTenant(context.Background(), "sys-raft-db", &database.DatabaseRaftConfig{
		ClusterMode: database.RaftLocal,
		ReplicaID:   1,
	})
	if err != nil {
		t.Fatalf("UpdateRaftForTenant() as system error: %v", err)
	}
	if info.Name != "sys-raft-db" {
		t.Errorf("Name = %q, want %q", info.Name, "sys-raft-db")
	}
}

// TestDatabaseService_UpdateBarrierForTenant_Success verifies tenant-scoped
// routing for UpdateBarrierForTenant. Enabling a barrier for the first time
// via UpdateBarrier is a re-encryption migration this API does not perform
// (database.BarrierMigrationNotSupportedError), so the database is created
// WITH its barrier already active; the update below exercises the one safe
// transition UpdateBarrier does perform: re-affirming an already-active
// barrier (refreshing non-secret bookkeeping). A barrier is only accepted on
// a non-raft store of the database's own, which the tenant-scoped create path
// never builds from caller input, so the tenant's database is provisioned
// through the Manager with its owner and DataDir set.
func TestDatabaseService_UpdateBarrierForTenant_Success(t *testing.T) {
	svc, mgr := newTestDatabaseServiceWithBarrier(t)
	ctx := tenantCtx("tenant-barrier")

	cfg := testDBConfig("t-barrier-db")
	cfg.TenantID = "tenant-barrier"
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := mgr.CreateWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte("s3cret"))); err != nil {
		t.Fatalf("CreateWithCredentials() error: %v", err)
	}

	barrierCfg := &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	info, err := svc.UpdateBarrierForTenant(ctx, "t-barrier-db", barrierCfg)
	if err != nil {
		t.Fatalf("UpdateBarrierForTenant() error: %v", err)
	}
	if info.Name != "t-barrier-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-barrier-db")
	}
	if info.Barrier == nil || !info.Barrier.Enabled {
		t.Error("Barrier.Enabled = false, want true")
	}
}

// TestDatabaseService_UpdateBarrierForTenant_SystemTenantRoutesToAdmin
// verifies that an unscoped (system-tenant) context routes
// UpdateBarrierForTenant to the admin path. As above, the database is
// created WITH its barrier already active (enabling via UpdateBarrier is
// not supported) and the update re-affirms that active state.
func TestDatabaseService_UpdateBarrierForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc, _ := newTestDatabaseServiceWithBarrier(t)

	cfg := testDBConfig("sys-barrier-db")
	cfg.DataDir = t.TempDir()
	cfg.Barrier = &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	if _, err := svc.CreateForTenantWithCredentials(context.Background(), cfg, seal.MustCredentials(context.Background(), []byte("s3cret"))); err != nil {
		t.Fatalf("CreateForTenantWithCredentials() as system error: %v", err)
	}
	info, err := svc.UpdateBarrierForTenant(context.Background(), "sys-barrier-db", &database.DatabaseBarrierConfig{
		Enabled: true,
		Mode:    database.BarrierModePassphrase,
	})
	if err != nil {
		t.Fatalf("UpdateBarrierForTenant() as system error: %v", err)
	}
	if info.Barrier == nil || !info.Barrier.Enabled {
		t.Error("Barrier.Enabled = false, want true")
	}
}

func TestDatabaseService_UpdateConnectionForTenant_Success(t *testing.T) {
	svc := newTestDatabaseService(t)
	ctx := tenantCtx("tenant-conn")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-conn-db")); err != nil {
		t.Fatalf("CreateForTenant() error: %v", err)
	}

	connCfg := &database.DatabaseConnectionConfig{
		Transport: "grpc",
		Address:   "localhost:9090",
		CAFile:    "/certs/ca.pem",
	}
	info, err := svc.UpdateConnectionForTenant(ctx, "t-conn-db", connCfg)
	if err != nil {
		t.Fatalf("UpdateConnectionForTenant() error: %v", err)
	}
	if info.Name != "t-conn-db" {
		t.Errorf("Name = %q, want %q", info.Name, "t-conn-db")
	}
	if info.Connection == nil || info.Connection.Transport != "grpc" {
		t.Error("Connection.Transport != grpc")
	}
}

func TestDatabaseService_UpdateConnectionForTenant_SystemTenantRoutesToAdmin(t *testing.T) {
	svc := newTestDatabaseService(t)

	if _, err := svc.CreateForTenant(context.Background(), testDBConfig("sys-conn-db")); err != nil {
		t.Fatalf("CreateForTenant() as system error: %v", err)
	}
	info, err := svc.UpdateConnectionForTenant(context.Background(), "sys-conn-db", &database.DatabaseConnectionConfig{
		Transport: "grpc",
		Address:   "localhost:9090",
	})
	if err != nil {
		t.Fatalf("UpdateConnectionForTenant() as system error: %v", err)
	}
	if info.Connection == nil || info.Connection.Transport != "grpc" {
		t.Error("Connection.Transport != grpc")
	}
}
