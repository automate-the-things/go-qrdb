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

package tenantconv

import (
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
)

func TestToListDeletedTenantsResponse(t *testing.T) {
	if got := ToListDeletedTenantsResponse(nil); got == nil || len(got.Tenants) != 0 || got.NextPageToken != "" {
		t.Fatalf("nil response = %+v; want an empty page", got)
	}
	deleted := time.Date(2026, 9, 20, 14, 31, 7, 0, time.UTC)
	got := ToListDeletedTenantsResponse(&pb.TenantListDeletedResponse{
		NextPageToken: "tok",
		Tenants: []*pb.DeletedTenant{
			{Id: "acme", Name: "Acme", IsolationType: "volume", DeletedAt: deleted.Format(time.RFC3339)},
			{Id: "undated", DeletedAt: "not a time"},
		},
	})
	if got.NextPageToken != "tok" || len(got.Tenants) != 2 {
		t.Fatalf("page = %+v", got)
	}
	a := got.Tenants[0]
	// VolumePool is left unset: the protobuf has no VolumePool field yet
	// (TODO(volume-pools transport lane) in tenantconv.go), and its retired
	// DataRoot field is no longer read.
	if a.ID != "acme" || a.Name != "Acme" || a.IsolationType != "volume" || a.VolumePool != "" ||
		!a.DeletedAt.Equal(deleted) || !a.CreatedAt.IsZero() {
		t.Fatalf("record = %+v", a)
	}
	if !got.Tenants[1].DeletedAt.IsZero() {
		t.Fatal("a malformed timestamp must leave the field zero")
	}
}

func TestToReconcileDeletedTenantsResponse(t *testing.T) {
	if got := ToReconcileDeletedTenantsResponse(nil); got == nil || got.Inspected != 0 {
		t.Fatalf("nil response = %+v", got)
	}
	got := ToReconcileDeletedTenantsResponse(&pb.TenantReconcileDeletedResponse{
		Inspected: 2,
		Reclaimed: []*pb.TenantResiduePath{{TenantId: "a", Path: "/p/a"}},
		Skipped:   []*pb.TenantResiduePath{{TenantId: "b", Path: "/p/b", Reason: "overlaps-live-tenant"}},
	})
	if got.Inspected != 2 || len(got.Reclaimed) != 1 || got.Reclaimed[0].Path != "/p/a" ||
		len(got.Skipped) != 1 || got.Skipped[0].Reason != "overlaps-live-tenant" {
		t.Fatalf("report = %+v", got)
	}
}
