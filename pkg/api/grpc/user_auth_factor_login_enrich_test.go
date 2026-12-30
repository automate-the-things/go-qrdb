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

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// TestUserAuthFactorLogin_EnrichesFromUserService verifies the Login handler
// resolves the user record and populates username, tenant, and roles when a
// user servicer is wired.
func TestUserAuthFactorLogin_EnrichesFromUserService(t *testing.T) {
	factorSvc := newMockUserAuthFactorSvc() // lookup returns UserID 42
	userSvc := &mockUserService{
		getResult: &user.User{
			ID:        42,
			Username:  "alice",
			TenantID:  "acme",
			RoleIDs:   []string{"admin", "editor"},
			Lifecycle: user.LifecycleActive,
		},
	}
	srv := &userAuthFactorServer{svc: factorSvc, userSvc: userSvc}

	resp, err := srv.Login(context.Background(), &pb.UserAuthFactorLoginRequest{
		Type:      "totp",
		LookupKey: []byte("key"),
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if resp.UserId != 42 {
		t.Errorf("UserId: got %d, want 42", resp.UserId)
	}
	if resp.Username != "alice" {
		t.Errorf("Username: got %q, want %q", resp.Username, "alice")
	}
	if resp.TenantId != "acme" {
		t.Errorf("TenantId: got %q, want %q", resp.TenantId, "acme")
	}
	if len(resp.Roles) != 2 || resp.Roles[0] != "admin" {
		t.Errorf("Roles: got %v, want [admin editor]", resp.Roles)
	}
	if !resp.Active {
		t.Error("Active: got false, want true")
	}
	if userSvc.lastGetID != 42 {
		t.Errorf("lastGetID: got %d, want 42", userSvc.lastGetID)
	}
}

// TestUserAuthFactorLogin_NoUserServiceLeavesBaseFields verifies the handler
// returns the resolved user ID and factor without enrichment when no user
// servicer is wired (backward-compatible behavior).
func TestUserAuthFactorLogin_NoUserServiceLeavesBaseFields(t *testing.T) {
	srv := &userAuthFactorServer{svc: newMockUserAuthFactorSvc()}

	resp, err := srv.Login(context.Background(), &pb.UserAuthFactorLoginRequest{
		Type:      "totp",
		LookupKey: []byte("key"),
	})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if resp.UserId != 42 {
		t.Errorf("UserId: got %d, want 42", resp.UserId)
	}
	if resp.Username != "" {
		t.Errorf("Username: got %q, want empty", resp.Username)
	}
	if !resp.Active {
		t.Error("Active: got false, want true (default when unenriched)")
	}
}
