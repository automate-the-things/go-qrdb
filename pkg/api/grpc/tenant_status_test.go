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

package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The update request carries status, the read returns it, and an absent
// status leaves it unchanged.
func TestGRPC_TenantUpdate_StatusRoundTrip(t *testing.T) {
	s := descriptiveGRPCServer(t)
	ctx := context.Background()
	got, err := s.TenantGet(ctx, &pb.TenantGetRequest{Id: "acme"})
	if err != nil || got.GetStatus() != string(tenant.StatusActive) {
		t.Fatalf("new tenant status = %q, %v; want active", got.GetStatus(), err)
	}
	for _, want := range []tenant.Status{tenant.StatusSuspended, tenant.StatusDisabled, tenant.StatusActive} {
		resp, err := s.TenantUpdate(ctx, &pb.TenantUpdateRequest{Id: "acme", Status: proto.String(string(want))})
		if err != nil || resp.GetStatus() != string(want) {
			t.Fatalf("update to %s = %q, %v", want, resp.GetStatus(), err)
		}
		read, err := s.TenantGet(ctx, &pb.TenantGetRequest{Id: "acme"})
		if err != nil || read.GetStatus() != string(want) {
			t.Fatalf("read after %s = %q, %v", want, read.GetStatus(), err)
		}
	}
	if _, err := s.TenantUpdate(ctx, &pb.TenantUpdateRequest{Id: "acme", Status: proto.String("suspended")}); err != nil {
		t.Fatal(err)
	}
	resp, err := s.TenantUpdate(ctx, &pb.TenantUpdateRequest{Id: "acme", Description: proto.String("d")})
	if err != nil || resp.GetStatus() != string(tenant.StatusSuspended) {
		t.Fatalf("absent status changed it: %q, %v", resp.GetStatus(), err)
	}
}

// An unknown status is the caller's error; a transition the table does not
// allow depends on the tenant's state. Neither is stored.
func TestGRPC_TenantUpdate_StatusRefusals(t *testing.T) {
	s := descriptiveGRPCServer(t)
	ctx := context.Background()
	if _, err := s.TenantUpdate(ctx, &pb.TenantUpdateRequest{Id: "acme", Status: proto.String("paused")}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown status: code = %s; want InvalidArgument (%v)", status.Code(err), err)
	}
	if _, err := s.TenantUpdate(ctx, &pb.TenantUpdateRequest{Id: "acme", Status: proto.String("disabled")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TenantUpdate(ctx, &pb.TenantUpdateRequest{Id: "acme", Status: proto.String("suspended")}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("disabled -> suspended: code = %s; want FailedPrecondition (%v)", status.Code(err), err)
	}
	got, err := s.TenantGet(ctx, &pb.TenantGetRequest{Id: "acme"})
	if err != nil || got.GetStatus() != string(tenant.StatusDisabled) {
		t.Fatalf("refused transition was stored: %q, %v", got.GetStatus(), err)
	}
}
