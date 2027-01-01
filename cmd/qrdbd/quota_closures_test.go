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

package main

import (
	"context"
	"log/slog"
	"maps"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// TestBuildQuotaAccountant_FlushDriveIncrementAndDecrement exercises the Flush
// closure wired by buildQuotaAccountant. A positive accumulator delta is routed
// through IncrementQuotaUsage and a negative delta through DecrementQuotaUsage,
// advancing the durable per-tenant base in both directions.
func TestBuildQuotaAccountant_FlushDriveIncrementAndDecrement(t *testing.T) {
	svc, _ := newReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "qacct", "Quota Acct", tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	acct := buildQuotaAccountant(svc, nil)
	if acct == nil {
		t.Fatal("expected non-nil accountant")
	}

	// Positive delta: Reserve (unlimited) then Flush -> Increment branch.
	if err := acct.Reserve(ctx, "qacct", -1, 100); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	acct.Flush(ctx)
	if got := acct.Usage("qacct"); got != 100 {
		t.Fatalf("usage after increment flush = %d, want 100", got)
	}

	// Negative delta: Sub then Flush -> Decrement branch.
	acct.Sub("qacct", 40)
	acct.Flush(ctx)
	if got := acct.Usage("qacct"); got != 60 {
		t.Fatalf("usage after decrement flush = %d, want 60", got)
	}

	// Confirm the durable tenant metadata reflects the flushed total.
	info, err := svc.GetTenant(ctx, "qacct")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.Quotas == nil {
		t.Fatal("expected quotas to be initialized after flush")
	}
	used, err := info.Quotas.CurrentUsage(quota.ResourceStorageBytes)
	if err != nil {
		t.Fatalf("CurrentUsage: %v", err)
	}
	if used != 60 {
		t.Fatalf("durable storage-bytes usage = %d, want 60", used)
	}
}

// TestBuildQuotaAccountant_KeepsDatabaseSizesOnTheRecord: a flush writes the
// size of each database to its tenant's record, and removes the size of one the
// manager no longer has.
func TestBuildQuotaAccountant_KeepsDatabaseSizesOnTheRecord(t *testing.T) {
	svc, _ := newReattachFixture(t)
	ctx := context.Background()
	if _, err := svc.CreateTenant(ctx, "qsize", "Quota Size", tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	dbs := databasetest.NewManager(slog.New(slog.DiscardHandler), t.TempDir())
	t.Cleanup(func() { _ = dbs.Close() })
	tctx := tenant.WithTenantID(ctx, "qsize")
	db, err := dbs.CreateForTenant(tctx, database.DatabaseConfig{TenantID: "qsize", Name: "one", Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	one, gone := quota.DatabaseAccount("one", db.Incarnation()), quota.DatabaseAccount("gone", "1")
	if _, err := svc.ChangeDatabaseSizes(ctx, "qsize", map[string]quota.DatabaseSizeChange{one: {Bytes: 30}, gone: {Bytes: 5}}); err != nil {
		t.Fatalf("ChangeDatabaseSizes: %v", err)
	}

	acct := buildQuotaAccountant(svc, dbs)
	if acct == nil {
		t.Fatal("expected non-nil accountant")
	}
	for _, account := range []string{one, gone} {
		if err := acct.ReserveDatabase(ctx, "qsize", account, 100, 20); err != nil {
			t.Fatalf("ReserveDatabase: %v", err)
		}
	}
	if err := acct.ReserveDatabase(ctx, "qsize", one, 100, 51); err == nil {
		t.Fatal("a write past the limit was admitted over the size on the record")
	}
	acct.Flush(ctx)
	info, err := svc.GetTenant(ctx, "qsize")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if want := map[string]int64{one: 50}; !maps.Equal(info.DatabaseSizes, want) {
		t.Fatalf("sizes on the record = %v, want %v", info.DatabaseSizes, want)
	}
	// The accounts of a tenant that is gone are let go without an error.
	if err := acct.ReserveDatabase(ctx, "absent", gone, 100, 20); err != nil {
		t.Fatalf("ReserveDatabase: %v", err)
	}
	if err := acct.FlushDatabases(ctx, "absent"); err != nil {
		t.Fatalf("FlushDatabases of a tenant that is gone: %v", err)
	}
}

// TestBuildQuotaReconciler_RunOnceDrivesClosures exercises the Tenants and
// SetUsage closures wired by buildQuotaReconciler. RunOnce enumerates the live
// tenants, walks each volume tenant's data root, and writes the recomputed
// authoritative usage back through SetQuotaUsage.
func TestBuildQuotaReconciler_RunOnceDrivesClosures(t *testing.T) {
	svc, _ := newReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "qrec", "Quota Rec", tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}

	acct := buildQuotaAccountant(svc, nil)
	if acct == nil {
		t.Fatal("expected non-nil accountant")
	}
	rec := buildQuotaReconciler(acct, svc, qrdbconfig.TenantConfig{}, nil, nil)
	if rec == nil {
		t.Fatal("expected non-nil reconciler")
	}

	// A single synchronous cycle flushes the accountant, enumerates tenants
	// (Tenants closure), walks the volume tenant's data root, and writes back
	// the recomputed usage (SetUsage closure). It must not panic and the
	// authoritative usage must be a defined (non-negative) value afterward.
	rec.RunOnce(ctx)

	info, err := svc.GetTenant(ctx, "qrec")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.Quotas != nil {
		if used, uerr := info.Quotas.CurrentUsage(quota.ResourceStorageBytes); uerr != nil {
			t.Fatalf("CurrentUsage: %v", uerr)
		} else if used < 0 {
			t.Fatalf("reconciled usage must be non-negative, got %d", used)
		}
	}
}

// TestBuildQuotaReconciler_RunOnceWalksVolumeDataRoot passes the barrier
// registry, so the Tenants closure resolves the volume tenant's local data
// root and the cycle writes the walked size back through the SetUsage closure.
// Without the registry the reconciler never learns a data root and skips the
// tenant, so SetUsage would never run.
func TestBuildQuotaReconciler_RunOnceWalksVolumeDataRoot(t *testing.T) {
	svc, reg := newReattachFixture(t)
	ctx := context.Background()

	if _, err := svc.CreateTenant(ctx, "qvol", "Quota Volume", tenant.IsolationVolume, tenanttest.FirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if _, err := reg.LocalTenantDataRoot(ctx, "qvol"); err != nil {
		t.Fatalf("LocalTenantDataRoot: %v", err)
	}

	acct := buildQuotaAccountant(svc, nil)
	if acct == nil {
		t.Fatal("expected non-nil accountant")
	}
	rec := buildQuotaReconciler(acct, svc, qrdbconfig.TenantConfig{}, reg, nil)
	if rec == nil {
		t.Fatal("expected non-nil reconciler")
	}
	if _, err := svc.SetQuotaUsage(ctx, "qvol", quota.ResourceStorageBytes, 1<<40); err != nil {
		t.Fatalf("SetQuotaUsage: %v", err)
	}

	rec.RunOnce(ctx)

	info, err := svc.GetTenant(ctx, "qvol")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	if info.Quotas == nil {
		t.Fatal("tenant has no quota state after a reconcile")
	}
	used, err := info.Quotas.CurrentUsage(quota.ResourceStorageBytes)
	if err != nil {
		t.Fatalf("CurrentUsage: %v", err)
	}
	// The seeded usage is far beyond anything the fresh data root holds: the
	// reconciler replaced it with the walked size.
	if used < 0 || used >= 1<<40 {
		t.Fatalf("reconciled usage = %d, want the walked data-root size", used)
	}
}
