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
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestWithBarrierManager_NilManager(t *testing.T) {
	// The option accepts a nil manager and stores it as given.
	opt := WithBarrierManager(nil)
	// Build a minimal DatabaseService and invoke the option directly.
	s := &DatabaseService{}
	opt(s)
	// After invocation, barrierMgr is nil — that is the expected state.
	if s.barrierMgr != nil {
		t.Fatal("expected nil barrierMgr after applying nil option")
	}
}

func TestDatabaseService_UpdateProtocol_GetNotFoundAfterUpdate(t *testing.T) {
	// Create a DB, update, then verify the service returns updated info.
	svc := newTestDatabaseService(t)
	_, err := svc.Create(testDBConfig("proto-get-db"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// UpdateProtocol should work and return updated info.
	info, err := svc.UpdateProtocol("proto-get-db", database.ProtocolConfig{MySQL: false, PostgreSQL: false})
	if err != nil {
		t.Fatalf("UpdateProtocol: %v", err)
	}
	if info.Name != "proto-get-db" {
		t.Fatalf("expected proto-get-db, got %s", info.Name)
	}
}

func newErrorOnlyLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

func newTempDirDatabaseManager(t *testing.T) *database.Manager {
	t.Helper()
	dir := t.TempDir()
	mgr := databasetest.NewManager(newErrorOnlyLogger(), dir)
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

func TestDatabaseService_WithBarrierManager_Option(t *testing.T) {
	// Without the WithBarrierManager option, UnsealDatabase should return
	// BarrierManagerNotConfiguredError because barrierMgr is nil.
	svc := newTestDatabaseService(t)
	if _, err := svc.Create(testDBConfig("any")); err != nil {
		t.Fatal(err)
	}
	err := svc.UnsealDatabase(context.Background(), "any", seal.Credentials{})
	var bmErr *BarrierManagerNotConfiguredError
	if !errors.As(err, &bmErr) {
		t.Fatalf("expected *BarrierManagerNotConfiguredError without option, got %T: %v", err, err)
	}
}

func newTenantDatabaseService(t *testing.T) DatabaseServicer {
	t.Helper()
	return NewDatabaseService(newTempDirDatabaseManager(t))
}

func TestDatabaseService_GetForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.GetForTenant(ctx, "no-such-db")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestDatabaseService_ListForTenant_Empty(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	infos, err := svc.ListForTenant(ctx)
	if err != nil {
		t.Fatalf("ListForTenant returned unexpected error: %v", err)
	}
	if len(infos) != 0 {
		t.Fatalf("expected 0 databases, got %d", len(infos))
	}
}

func TestDatabaseService_ListForTenant_AfterCreate(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-db1")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	if _, err := svc.CreateForTenant(ctx, testDBConfig("t-db2")); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	infos, err := svc.ListForTenant(ctx)
	if err != nil {
		t.Fatalf("ListForTenant returned unexpected error: %v", err)
	}
	if len(infos) != 2 {
		t.Fatalf("expected 2 databases, got %d", len(infos))
	}
}

func TestDatabaseService_DropForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	err := svc.DropForTenant(ctx, "ghost-db")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestDatabaseService_UpdateProtocolForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.UpdateProtocolForTenant(ctx, "no-db", database.ProtocolConfig{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestDatabaseService_UpdateEtcdForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.UpdateEtcdForTenant(ctx, "no-db", &database.EtcdConfig{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestDatabaseService_UpdateRaftForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.UpdateRaftForTenant(ctx, "no-db", &database.DatabaseRaftConfig{ClusterMode: database.RaftLocal})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestDatabaseService_UpdateBarrierForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.UpdateBarrierForTenant(ctx, "no-db", &database.DatabaseBarrierConfig{Enabled: true})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestDatabaseService_UpdateConnectionForTenant_NotFound(t *testing.T) {
	svc := newTenantDatabaseService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	_, err := svc.UpdateConnectionForTenant(ctx, "no-db", &database.DatabaseConnectionConfig{Transport: "grpc", Address: "h:9"})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}
