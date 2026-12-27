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

package unix

import (
	"context"
	"errors"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// protoToUser
// ---------------------------------------------------------------------------

func TestUnixProtoToUser_Nil(t *testing.T) {
	if got := protoToUser(nil); got != nil {
		t.Fatalf("protoToUser(nil) = %v, want nil", got)
	}
}

func TestUnixProtoToUser_Valid(t *testing.T) {
	in := &pb.UserResponse{
		Id:        1,
		TenantId:  "tenant-a",
		Username:  "alice",
		RoleIds:   []string{"role1", "role2"},
		Lifecycle: "active",
		System:    false,
		CreatedAt: "2026-01-01T00:00:00Z",
		UpdatedAt: "2026-02-01T00:00:00Z",
	}
	out := protoToUser(in)
	if out == nil {
		t.Fatal("protoToUser returned nil")
	}
	if out.ID != 1 || out.TenantID != "tenant-a" || out.Username != "alice" {
		t.Errorf("identity mismatch: %+v", out)
	}
	if len(out.RoleIDs) != 2 || out.RoleIDs[0] != "role1" || out.RoleIDs[1] != "role2" {
		t.Errorf("role mismatch: %v", out.RoleIDs)
	}
	if out.Lifecycle != "active" || out.System {
		t.Errorf("flag mismatch: lifecycle=%q system=%v", out.Lifecycle, out.System)
	}
	if out.CreatedAt != "2026-01-01T00:00:00Z" || out.UpdatedAt != "2026-02-01T00:00:00Z" {
		t.Errorf("timestamps mismatch: %+v", out)
	}
}

// ---------------------------------------------------------------------------
// protoToRole
// ---------------------------------------------------------------------------

func TestUnixProtoToRole_Nil(t *testing.T) {
	if got := protoToRole(nil); got != nil {
		t.Fatalf("protoToRole(nil) = %v, want nil", got)
	}
}

func TestUnixProtoToRole_Valid(t *testing.T) {
	in := &pb.RoleResponse{
		Id:          "r1",
		TenantId:    "t1",
		Name:        "admin",
		Permissions: []string{"kv.read", "kv.write"},
		System:      true,
		CreatedAt:   "2026-01-01T00:00:00Z",
		UpdatedAt:   "2026-02-01T00:00:00Z",
	}
	out := protoToRole(in)
	if out == nil {
		t.Fatal("protoToRole returned nil")
	}
	if out.ID != "r1" || out.TenantID != "t1" || out.Name != "admin" {
		t.Errorf("identity mismatch: %+v", out)
	}
	if len(out.Permissions) != 2 {
		t.Errorf("permissions mismatch: %v", out.Permissions)
	}
	if !out.System {
		t.Errorf("System = false, want true")
	}
}

// ---------------------------------------------------------------------------
// protoToCertRecord
// ---------------------------------------------------------------------------

func TestUnixProtoToCertRecord_Nil(t *testing.T) {
	if got := protoToCertRecord(nil); got != nil {
		t.Fatalf("protoToCertRecord(nil) = %v, want nil", got)
	}
}

func TestUnixProtoToCertRecord_Valid(t *testing.T) {
	in := &pb.CertRecord{
		Serial:    "abc123",
		Username:  "bob",
		TenantId:  "t1",
		IssuedAt:  "2026-01-01T00:00:00Z",
		ExpiresAt: "2027-01-01T00:00:00Z",
		Revoked:   true,
	}
	out := protoToCertRecord(in)
	if out == nil {
		t.Fatal("protoToCertRecord returned nil")
	}
	if out.Serial != "abc123" || out.Username != "bob" || out.TenantID != "t1" {
		t.Errorf("identity mismatch: %+v", out)
	}
	if !out.Revoked {
		t.Errorf("Revoked = false, want true")
	}
}

// ---------------------------------------------------------------------------
// Closed-state tests for User / Role / Cert methods.
// These guard the closed-check shortcuts in every transport method.
// ---------------------------------------------------------------------------

func TestUnixUser_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	ctx := context.Background()

	if _, err := tr.CreateUser(ctx, &transport.CreateUserRequest{WithoutEmailLoginKey: true}); !errors.As(err, &ce) {
		t.Errorf("CreateUser: %v", err)
	}
	if _, err := tr.GetUser(ctx, 1); !errors.As(err, &ce) {
		t.Errorf("GetUser: %v", err)
	}
	if _, err := tr.GetUserByUsername(ctx, "t", "u"); !errors.As(err, &ce) {
		t.Errorf("GetUserByUsername: %v", err)
	}
	if _, err := tr.UpdateUser(ctx, &transport.UpdateUserRequest{}); !errors.As(err, &ce) {
		t.Errorf("UpdateUser: %v", err)
	}
	if err := tr.DeleteUser(ctx, 1); !errors.As(err, &ce) {
		t.Errorf("DeleteUser: %v", err)
	}
	if _, err := tr.ListUsers(ctx, &transport.ListUsersRequest{}); !errors.As(err, &ce) {
		t.Errorf("ListUsers: %v", err)
	}
	if err := tr.EnableUser(ctx, 1); !errors.As(err, &ce) {
		t.Errorf("EnableUser: %v", err)
	}
	if err := tr.DisableUser(ctx, 1); !errors.As(err, &ce) {
		t.Errorf("DisableUser: %v", err)
	}
}

func TestUnixRole_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	ctx := context.Background()

	if _, err := tr.CreateRole(ctx, &transport.CreateRoleRequest{}); !errors.As(err, &ce) {
		t.Errorf("CreateRole: %v", err)
	}
	if _, err := tr.GetRole(ctx, "r"); !errors.As(err, &ce) {
		t.Errorf("GetRole: %v", err)
	}
	if _, err := tr.UpdateRole(ctx, &transport.UpdateRoleRequest{}); !errors.As(err, &ce) {
		t.Errorf("UpdateRole: %v", err)
	}
	if err := tr.DeleteRole(ctx, "r"); !errors.As(err, &ce) {
		t.Errorf("DeleteRole: %v", err)
	}
	if _, err := tr.ListRoles(ctx, &transport.ListRolesRequest{}); !errors.As(err, &ce) {
		t.Errorf("ListRoles: %v", err)
	}
	if err := tr.AssignRole(ctx, 1, "r"); !errors.As(err, &ce) {
		t.Errorf("AssignRole: %v", err)
	}
	if err := tr.UnassignRole(ctx, 1, "r"); !errors.As(err, &ce) {
		t.Errorf("UnassignRole: %v", err)
	}
	if _, err := tr.ListPermissions(ctx); !errors.As(err, &ce) {
		t.Errorf("ListPermissions: %v", err)
	}
}

func TestUnixCert_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	ctx := context.Background()

	if _, err := tr.IssueCert(ctx, &transport.IssueCertRequest{}); !errors.As(err, &ce) {
		t.Errorf("IssueCert: %v", err)
	}
	if _, err := tr.EnrollCert(ctx, &transport.EnrollCertRequest{}); !errors.As(err, &ce) {
		t.Errorf("EnrollCert: %v", err)
	}
	if _, err := tr.RevokeCert(ctx, "s"); !errors.As(err, &ce) {
		t.Errorf("RevokeCert: %v", err)
	}
	if _, err := tr.ListCerts(ctx, "t"); !errors.As(err, &ce) {
		t.Errorf("ListCerts: %v", err)
	}
	if _, err := tr.AddTrustAnchors(ctx, &transport.AddTrustAnchorsRequest{}); !errors.As(err, &ce) {
		t.Errorf("AddTrustAnchors: %v", err)
	}
	if _, err := tr.ListTrustAnchors(ctx, "t"); !errors.As(err, &ce) {
		t.Errorf("ListTrustAnchors: %v", err)
	}
	if err := tr.RemoveTrustAnchor(ctx, "t", "fp"); !errors.As(err, &ce) {
		t.Errorf("RemoveTrustAnchor: %v", err)
	}
}
