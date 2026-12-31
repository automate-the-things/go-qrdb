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

	if err := dst.RemoveTenantRecord(ctx, "", nil); !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("RemoveTenantRecord(\"\") = %v, want ErrEmptyTenantID", err)
	}
	if err := dst.RemoveTenantRecord(ctx, "acme", rec); err != nil {
		t.Fatalf("RemoveTenantRecord(acme): %v", err)
	}
	if got, err := dst.TenantRecord(ctx, "acme"); err != nil || got != nil {
		t.Errorf("TenantRecord after removal = %q, %v; want nil, nil", got, err)
	}
	// Removing a record that is already gone is not an error.
	if err := dst.RemoveTenantRecord(ctx, "acme", rec); err != nil {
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
	if err := kv.RemoveTenantRecord(ctx, "", nil); !errors.Is(err, ErrEmptyTenantID) {
		t.Errorf("RemoveTenantRecord(\"\") = %v, want ErrEmptyTenantID", err)
	}
	if _, err := kv.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	rec, err := kv.TenantRecord(ctx, "acme")
	if err != nil || len(rec) == 0 {
		t.Fatalf("TenantRecord(acme) = %q, %v; want the record", rec, err)
	}
	if err := kv.RemoveTenantRecord(ctx, "acme", rec); err != nil {
		t.Fatalf("RemoveTenantRecord(acme): %v", err)
	}
	if rec, err := kv.TenantRecord(ctx, "acme"); err != nil || rec != nil {
		t.Errorf("TenantRecord after removal = %q, %v; want nil, nil", rec, err)
	}
}

// tenantRecords is the record surface both tenant services have.
type tenantRecords interface {
	TenantServicer
	TenantRecord(ctx context.Context, tenantID string) ([]byte, error)
	RestoreTenantRecord(ctx context.Context, tenantID string, record []byte) error
	RemoveTenantRecord(ctx context.Context, tenantID string, record []byte) error
}

// newTenantRecordServices returns one of each tenant service over an empty
// catalog.
func newTenantRecordServices(t *testing.T) map[string]tenantRecords {
	t.Helper()
	kv, err := NewKVTenantService(newMemKVStore(), testLogger())
	if err != nil {
		t.Fatalf("NewKVTenantService: %v", err)
	}
	barrier, err := NewTenantService(seal.NewMemoryBackend(), newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return map[string]tenantRecords{"kv": kv.(*kvTenantService), "barrier": barrier}
}

// TestRemoveTenantRecord_KeepsAnotherWritersRecord: a record written after
// the caller's own stays in the catalog, and the removal says so.
func TestRemoveTenantRecord_KeepsAnotherWritersRecord(t *testing.T) {
	ctx := context.Background()
	for name, svc := range newTenantRecordServices(t) {
		t.Run(name, func(t *testing.T) {
			if _, err := svc.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			rec, err := svc.TenantRecord(ctx, "acme")
			if err != nil {
				t.Fatalf("TenantRecord: %v", err)
			}
			if _, err := svc.UpdateTenant(ctx, "acme", TenantPatch{Name: "Renamed"}); err != nil {
				t.Fatalf("UpdateTenant: %v", err)
			}
			if err := svc.RemoveTenantRecord(ctx, "acme", rec); !errors.Is(err, ErrConcurrentUpdate) {
				t.Errorf("RemoveTenantRecord(stale record) = %v, want ErrConcurrentUpdate", err)
			}
			if info, err := svc.GetTenant(ctx, "acme"); err != nil || info.Name != "Renamed" {
				t.Errorf("GetTenant after the refused removal = %+v, %v; want the renamed tenant", info, err)
			}
		})
	}
}

// TestRestoreTenantRecord_RefusesARetiredID: a deleted tenant's id stays
// retired, whatever a backup holds for it.
func TestRestoreTenantRecord_RefusesARetiredID(t *testing.T) {
	ctx := context.Background()
	for name, svc := range newTenantRecordServices(t) {
		t.Run(name, func(t *testing.T) {
			if _, err := svc.CreateTenant(ctx, "acme", "Acme Corp", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			rec, err := svc.TenantRecord(ctx, "acme")
			if err != nil {
				t.Fatalf("TenantRecord: %v", err)
			}
			if err := svc.DeleteTenant(ctx, "acme"); err != nil {
				t.Fatalf("DeleteTenant: %v", err)
			}
			var deleted *TenantDeletedError
			if err := svc.RestoreTenantRecord(ctx, "acme", rec); !errors.As(err, &deleted) {
				t.Errorf("RestoreTenantRecord(retired id) = %v, want a TenantDeletedError", err)
			}
			if got, err := svc.TenantRecord(ctx, "acme"); err != nil || got != nil {
				t.Errorf("TenantRecord after the refused restore = %q, %v; want nil, nil", got, err)
			}
		})
	}
}
