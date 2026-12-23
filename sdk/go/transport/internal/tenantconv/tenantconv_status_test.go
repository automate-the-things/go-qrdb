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

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// A set status reaches the wire; a nil one stays absent ("unchanged").
func TestUpdateRequest_Status(t *testing.T) {
	s := transport.TenantStatusSuspended
	set := UpdateRequest(&transport.UpdateTenantRequest{TenantID: "acme", Status: &s})
	if set.Status == nil || set.GetStatus() != "suspended" {
		t.Fatalf("set request status = %v; want suspended", set.Status)
	}
	unchanged := UpdateRequest(&transport.UpdateTenantRequest{TenantID: "acme"})
	if unchanged.Status != nil {
		t.Fatalf("unchanged request status = %q; want absent", unchanged.GetStatus())
	}
}

// The read carries the status the server answered, and none when it sent none.
func TestToTenantInfo_Status(t *testing.T) {
	if got := ToTenantInfo(&pb.TenantResponse{Id: "acme", Status: "disabled"}).Status; got != transport.TenantStatusDisabled {
		t.Fatalf("Status = %q; want disabled", got)
	}
	if got := ToTenantInfo(&pb.TenantResponse{Id: "acme"}).Status; got != "" {
		t.Fatalf("Status = %q; want empty", got)
	}
}
