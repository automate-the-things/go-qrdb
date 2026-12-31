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

// TestUpdateRequest_IsolationPolicy proves a set isolation policy reaches the
// wire request as its own copy, and an unset one stays absent so the update
// leaves the tenant's policy unchanged.
func TestUpdateRequest_IsolationPolicy(t *testing.T) {
	p := "strict"
	set := UpdateRequest(&transport.UpdateTenantRequest{TenantID: "acme", IsolationPolicy: &p})
	if set.IsolationPolicy == nil || set.GetIsolationPolicy() != "strict" {
		t.Fatalf("set request isolation policy = %v; want strict", set.IsolationPolicy)
	}
	if set.IsolationPolicy == &p {
		t.Fatal("set request shares the caller's isolation policy pointer; want a copy")
	}
	unchanged := UpdateRequest(&transport.UpdateTenantRequest{TenantID: "acme"})
	if unchanged.IsolationPolicy != nil {
		t.Fatalf("unchanged request isolation policy = %q; want absent", unchanged.GetIsolationPolicy())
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

// TestToTenantInfo_IsolationPolicy proves the protobuf transports (gRPC,
// QUIC, unix) carry the tenant's isolation policy, and leave it empty when
// the tenant inherits the cluster floor.
func TestToTenantInfo_IsolationPolicy(t *testing.T) {
	if got := ToTenantInfo(&pb.TenantResponse{Id: "acme", IsolationPolicy: "strict"}).IsolationPolicy; got != "strict" {
		t.Fatalf("IsolationPolicy = %q; want strict", got)
	}
	if got := ToTenantInfo(&pb.TenantResponse{Id: "acme"}).IsolationPolicy; got != "" {
		t.Fatalf("IsolationPolicy = %q; want empty", got)
	}
}
