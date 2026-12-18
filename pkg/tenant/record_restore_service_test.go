// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
