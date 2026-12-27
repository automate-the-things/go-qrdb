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
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestTenantRecord_BarrierServiceRoundTrip pins the record export, restore
// and removal on the barrier-backed tenant service.
func TestTenantRecord_BarrierServiceRoundTrip(t *testing.T) {
	ctx := context.Background()
	newSvc := func() *TenantService {
		svc, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
		if err != nil {
			t.Fatalf("NewTenantService: %v", err)
		}
		return svc
	}
	src := newSvc()
	if _, err := src.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	rec, err := src.TenantRecord(ctx, "acme")
	if err != nil || len(rec) == 0 {
		t.Fatalf("TenantRecord(acme) = %q, %v; want the record", rec, err)
	}

	dst := newSvc()
	if err := dst.RestoreTenantRecord(ctx, "acme", rec); err != nil {
		t.Fatalf("RestoreTenantRecord(acme): %v", err)
	}
	if info, err := dst.GetTenant(ctx, "acme"); err != nil || info.Name != "Acme Corp" {
		t.Fatalf("GetTenant(acme) after restore = %+v, %v", info, err)
	}

	if err := dst.RemoveTenantRecord(ctx, ""); !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("RemoveTenantRecord(\"\") = %v, want ErrEmptyTenantID", err)
	}
	if err := dst.RemoveTenantRecord(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantRecord(acme): %v", err)
	}
	if rec, err := dst.TenantRecord(ctx, "acme"); err != nil || rec != nil {
		t.Errorf("TenantRecord after removal = %q, %v; want nil, nil", rec, err)
	}
	// Removing a record that is already gone is not an error.
	if err := dst.RemoveTenantRecord(ctx, "acme"); err != nil {
		t.Errorf("RemoveTenantRecord(absent) = %v, want nil", err)
	}
}

// TestTenantRecord_KVServiceRemove pins the record removal on the KV
// tenant service.
func TestTenantRecord_KVServiceRemove(t *testing.T) {
	ctx := context.Background()
	svc, err := NewKVTenantService(newMemKVStore(), testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	kv := svc.(*kvTenantService)
	if err := kv.RemoveTenantRecord(ctx, ""); !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("RemoveTenantRecord(\"\") = %v, want ErrEmptyTenantID", err)
	}
	if _, err := kv.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if err := kv.RemoveTenantRecord(ctx, "acme"); err != nil {
		t.Fatalf("RemoveTenantRecord(acme): %v", err)
	}
	if rec, err := kv.TenantRecord(ctx, "acme"); err != nil || rec != nil {
		t.Errorf("TenantRecord after removal = %q, %v; want nil, nil", rec, err)
	}
}
