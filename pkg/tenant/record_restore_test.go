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

package tenant

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestTenantRecord_RoundTripsOntoAFreshCatalog: the bytes TenantRecord reads
// from one catalog, given to RestoreTenantRecord on a catalog that does not
// hold the tenant, make it a tenant there; a catalog that holds it keeps its
// own record, and a record naming another tenant is refused.
func TestTenantRecord_RoundTripsOntoAFreshCatalog(t *testing.T) {
	ctx := context.Background()
	newSvc := func() TenantServicer {
		svc, err := NewKVTenantService(newMemKVStore(), slog.Default())
		if err != nil {
			t.Fatalf("NewKVTenantService: %v", err)
		}
		return svc
	}
	type records interface {
		TenantRecord(ctx context.Context, tenantID string) ([]byte, error)
		RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error
	}

	src := newSvc()
	if rec, err := src.(records).TenantRecord(ctx, "acme"); err != nil || rec != nil {
		t.Fatalf("TenantRecord(absent) = %q, %v; want nil, nil", rec, err)
	}
	if _, err := src.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	rec, err := src.(records).TenantRecord(ctx, "acme")
	if err != nil || len(rec) == 0 {
		t.Fatalf("TenantRecord(acme) = %q, %v; want the record", rec, err)
	}

	dst := newSvc()
	if err := dst.(records).RestoreTenantRecord(ctx, "other", rec); err == nil {
		t.Fatal("RestoreTenantRecord accepted a record naming another tenant")
	}
	if err := dst.(records).RestoreTenantRecord(ctx, "acme", rec); err != nil {
		t.Fatalf("RestoreTenantRecord(acme): %v", err)
	}
	info, err := dst.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme Corp" {
		t.Fatalf("GetTenant(acme) after restore = %+v, %v", info, err)
	}

	// The record already there stays: a second restore is a no-op.
	if _, err := dst.UpdateTenant(ctx, "acme", TenantPatch{Name: "Renamed"}); err != nil {
		t.Fatalf("UpdateTenant: %v", err)
	}
	if err := dst.(records).RestoreTenantRecord(ctx, "acme", rec); err != nil {
		t.Fatalf("RestoreTenantRecord(existing): %v", err)
	}
	if info, err := dst.GetTenant(ctx, "acme"); err != nil || info.Name != "Renamed" {
		t.Fatalf("GetTenant(acme) after a second restore = %+v, %v; want the catalog's own record kept", info, err)
	}
}

// TestRestoreTenantRecord_RefusesAStoreThatCannotCommitAtomically: a
// catalog whose store has no fenced create refuses a restored record with
// ErrTenantStoreNotAtomic and holds no tenant afterwards, as CreateTenant
// refuses the same store.
func TestRestoreTenantRecord_RefusesAStoreThatCannotCommitAtomically(t *testing.T) {
	ctx := context.Background()
	src, _ := newTestServiceWithStore(t, seal.NewMemoryBackend())
	if _, err := src.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	rec, err := src.TenantRecord(ctx, "acme")
	if err != nil || len(rec) == 0 {
		t.Fatalf("TenantRecord(acme) = %q, %v; want the record", rec, err)
	}

	dst, _ := newTestServiceWithStore(t, unfencedBackend{seal.NewMemoryBackend()})
	if err := dst.RestoreTenantRecord(ctx, "acme", rec); !errors.Is(err, ErrTenantStoreNotAtomic) {
		t.Fatalf("RestoreTenantRecord on an unfenced store = %v; want ErrTenantStoreNotAtomic", err)
	}
	if got, err := dst.TenantRecord(ctx, "acme"); err != nil || got != nil {
		t.Fatalf("TenantRecord(acme) after the refused restore = %q, %v; want nil, nil", got, err)
	}
}
