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

// These tests check that a closed transport refuses every method with a
// ClosedError, that server users and roles keep their fields when they become
// SDK types, and that a decode error names and wraps its cause.

package mcp

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// transport_auth.go — pure conversion helpers
// ===========================================================================

func TestMCPServerUserToTransport(t *testing.T) {
	in := &serverUser{
		ID:        1,
		Username:  "alice",
		TenantID:  "t1",
		RoleIDs:   []string{"r1", "r2"},
		Lifecycle: "active",
		System:    false,
		CreatedAt: "2026-01-01T00:00:00Z",
		UpdatedAt: "2026-02-01T00:00:00Z",
	}
	out := serverUserToTransport(in)
	if out == nil {
		t.Fatal("nil")
	}
	if out.ID != 1 || out.Username != "alice" || out.TenantID != "t1" {
		t.Errorf("identity: %+v", out)
	}
	if !slices.Equal(out.RoleIDs, in.RoleIDs) || out.Lifecycle != "active" || out.System {
		t.Errorf("flags: %+v", out)
	}
	if out.CreatedAt != in.CreatedAt || out.UpdatedAt != in.UpdatedAt {
		t.Errorf("timestamps: %+v", out)
	}
}

func TestMCPServerRoleToTransport(t *testing.T) {
	in := &serverRole{
		ID:          "r1",
		Name:        "admin",
		TenantID:    "t1",
		Permissions: []string{"kv.read", "kv.write"},
		System:      true,
		CreatedAt:   "2026-01-01T00:00:00Z",
		UpdatedAt:   "2026-02-01T00:00:00Z",
	}
	out := serverRoleToTransport(in)
	if out == nil {
		t.Fatal("nil")
	}
	if out.ID != "r1" || out.Name != "admin" || out.TenantID != "t1" {
		t.Errorf("identity: %+v", out)
	}
	if !slices.Equal(out.Permissions, in.Permissions) || !out.System {
		t.Errorf("perms: %+v", out)
	}
	if out.CreatedAt != in.CreatedAt || out.UpdatedAt != in.UpdatedAt {
		t.Errorf("timestamps: %+v", out)
	}
}

func TestMCPRoleIDsToCSV(t *testing.T) {
	cases := []struct {
		in   []string
		want string
	}{
		{nil, ""},
		{[]string{}, ""},
		{[]string{"r1"}, "r1"},
		{[]string{"r1", "r2"}, "r1,r2"},
		{[]string{"r1", "r2", "r3"}, "r1,r2,r3"},
	}
	for _, tc := range cases {
		if got := roleIDsToCSV(tc.in); got != tc.want {
			t.Errorf("roleIDsToCSV(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// ===========================================================================
// errors.go — typed error formatting and unwrap
// ===========================================================================

func TestMCPJSONDecodeError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("boom")
	e := &jsonDecodeError{Err: inner}
	if got, want := e.Error(), "mcp transport: JSON decode failed: boom"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(e, inner) {
		t.Error("Unwrap chain broken")
	}
}

// ===========================================================================
// transport.go — Scan / Exists / Capabilities closed paths
// ===========================================================================

func TestMCPScan_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.Scan(context.Background(), "p")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Errorf("Scan: %v", err)
	}
}

func TestMCPExists_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.Exists(context.Background(), "k")
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Errorf("Exists: %v", err)
	}
}

func TestMCPCapabilities_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	_, err := tr.Capabilities(context.Background())
	var ce *transport.ClosedError
	if !errors.As(err, &ce) {
		t.Errorf("Capabilities: %v", err)
	}
}

// ===========================================================================
// transport_auth.go — Cert/Role assignment closed paths
// ===========================================================================

func TestMCPAuthExtras_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	ctx := context.Background()

	if _, err := tr.GetUserByUsername(ctx, "t", "u"); !errors.As(err, &ce) {
		t.Errorf("GetUserByUsername: %v", err)
	}
	if err := tr.AssignRole(ctx, 1, "r"); !errors.As(err, &ce) {
		t.Errorf("AssignRole: %v", err)
	}
	if err := tr.UnassignRole(ctx, 1, "r"); !errors.As(err, &ce) {
		t.Errorf("UnassignRole: %v", err)
	}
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

// transport_collection.go is now fully implemented over MCP (callTool-based
// client wiring); its NotImplemented stub test was removed. The MCP collection
// surface is exercised end-to-end in test/integration/collection_cli_test.go.

// ===========================================================================
// transport_ceremony.go — closed paths
// ===========================================================================

// ===========================================================================
// transport_barrier.go — extra closed paths
// ===========================================================================

// ===========================================================================
// transport_user_auth_factor.go — closed paths
// ===========================================================================

func TestMCPUserAuthFactor_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	ctx := context.Background()

	if _, err := tr.AddAuthFactor(ctx, &transport.AuthFactorAddRequest{}); !errors.As(err, &ce) {
		t.Errorf("AddAuthFactor: %v", err)
	}
	if _, err := tr.ListAuthFactors(ctx, &transport.AuthFactorListRequest{}); !errors.As(err, &ce) {
		t.Errorf("ListAuthFactors: %v", err)
	}
	if _, err := tr.GetAuthFactor(ctx, &transport.AuthFactorGetRequest{}); !errors.As(err, &ce) {
		t.Errorf("GetAuthFactor: %v", err)
	}
	if _, err := tr.RemoveAuthFactor(ctx, &transport.AuthFactorRemoveRequest{}); !errors.As(err, &ce) {
		t.Errorf("RemoveAuthFactor: %v", err)
	}
	if _, err := tr.DeleteAuthFactor(ctx, &transport.AuthFactorDeleteRequest{}); !errors.As(err, &ce) {
		t.Errorf("DeleteAuthFactor: %v", err)
	}
	if _, err := tr.RotateAuthFactor(ctx, &transport.AuthFactorRotateRequest{}); !errors.As(err, &ce) {
		t.Errorf("RotateAuthFactor: %v", err)
	}
	if _, err := tr.RelabelAuthFactor(ctx, &transport.AuthFactorRelabelRequest{}); !errors.As(err, &ce) {
		t.Errorf("RelabelAuthFactor: %v", err)
	}
	if _, err := tr.LoginAuthFactor(ctx, &transport.AuthFactorLoginRequest{}); !errors.As(err, &ce) {
		t.Errorf("LoginAuthFactor: %v", err)
	}
}

// ===========================================================================
// transport_vector.go — extra closed paths
// ===========================================================================

func TestMCPVectorExtras_AfterClose(t *testing.T) {
	tr := newClosedTransport()
	var ce *transport.ClosedError
	ctx := context.Background()

	if _, err := tr.GetNamespaceInfo(ctx, &transport.GetNamespaceInfoRequest{}); !errors.As(err, &ce) {
		t.Errorf("GetNamespaceInfo: %v", err)
	}
	if _, err := tr.UpsertVector(ctx, &transport.UpsertVectorRequest{}); !errors.As(err, &ce) {
		t.Errorf("UpsertVector: %v", err)
	}
	if _, err := tr.GetVector(ctx, &transport.GetVectorRequest{}); !errors.As(err, &ce) {
		t.Errorf("GetVector: %v", err)
	}
	if _, err := tr.DeleteVector(ctx, &transport.DeleteVectorRequest{}); !errors.As(err, &ce) {
		t.Errorf("DeleteVector: %v", err)
	}
	if _, err := tr.BatchUpsert(ctx, &transport.BatchUpsertRequest{}); !errors.As(err, &ce) {
		t.Errorf("BatchUpsert: %v", err)
	}
	if _, err := tr.BatchDeleteVectors(ctx, &transport.BatchDeleteVectorsRequest{}); !errors.As(err, &ce) {
		t.Errorf("BatchDeleteVectors: %v", err)
	}
	if _, err := tr.ListVectors(ctx, &transport.ListVectorsRequest{}); !errors.As(err, &ce) {
		t.Errorf("ListVectors: %v", err)
	}
	if _, err := tr.SearchSimilar(ctx, &transport.SearchSimilarRequest{}); !errors.As(err, &ce) {
		t.Errorf("SearchSimilar: %v", err)
	}
	if _, err := tr.SearchByMetadata(ctx, &transport.SearchByMetadataRequest{}); !errors.As(err, &ce) {
		t.Errorf("SearchByMetadata: %v", err)
	}
	if _, err := tr.HybridSearch(ctx, &transport.HybridSearchRequest{}); !errors.As(err, &ce) {
		t.Errorf("HybridSearch: %v", err)
	}
}

// ===========================================================================
// transport_custodian_group.go — NotImplemented stubs
// ===========================================================================

// ===========================================================================
// transport_seal_store.go — NotImplemented stubs
// ===========================================================================
