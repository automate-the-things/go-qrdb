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

package rest

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestResolveUserAuthFactorLogin_Enriches verifies the REST login resolver
// populates username, tenant, roles, and enabled state from the user service.
func TestResolveUserAuthFactorLogin_Enriches(t *testing.T) {
	factorSvc := &mockUserAuthFactorService{
		lookupByCredentialFn: func(_ context.Context, ty auth.AuthFactorType, _ []byte) (*auth.AuthFactor, error) {
			return &auth.AuthFactor{ID: "factor-1", UserID: 42, Type: ty}, nil
		},
	}
	var gotID uint64
	userSvc := &mockUserService{
		getUserFn: func(_ context.Context, id uint64) (*user.User, error) {
			gotID = id
			return &user.User{
				ID:        42,
				Username:  "alice",
				TenantID:  "acme",
				RoleIDs:   []string{"admin", "editor"},
				Lifecycle: user.LifecycleActive,
			}, nil
		},
	}
	s := &Server{userAuthFactorSvc: factorSvc, userSvc: userSvc}

	resp, err := s.resolveUserAuthFactorLogin(context.Background(), &transport.AuthFactorLoginRequest{
		Type:      "totp",
		LookupKey: []byte("key"),
	})
	if err != nil {
		t.Fatalf("resolveUserAuthFactorLogin: %v", err)
	}
	if resp.UserID != 42 {
		t.Errorf("UserID: got %d, want 42", resp.UserID)
	}
	if resp.Username != "alice" {
		t.Errorf("Username: got %q, want %q", resp.Username, "alice")
	}
	if resp.TenantID != "acme" {
		t.Errorf("TenantID: got %q, want %q", resp.TenantID, "acme")
	}
	if len(resp.Roles) != 2 || resp.Roles[0] != "admin" {
		t.Errorf("Roles: got %v, want [admin editor]", resp.Roles)
	}
	if !resp.Active {
		t.Error("Active: got false, want true")
	}
	if gotID != 42 {
		t.Errorf("GetUser called with id %d, want 42", gotID)
	}
}

// TestResolveUserAuthFactorLogin_NoUserService verifies the resolver returns
// the base identifiers when no user service is wired.
func TestResolveUserAuthFactorLogin_NoUserService(t *testing.T) {
	factorSvc := &mockUserAuthFactorService{
		lookupByCredentialFn: func(_ context.Context, ty auth.AuthFactorType, _ []byte) (*auth.AuthFactor, error) {
			return &auth.AuthFactor{ID: "factor-1", UserID: 7, Type: ty}, nil
		},
	}
	s := &Server{userAuthFactorSvc: factorSvc}

	resp, err := s.resolveUserAuthFactorLogin(context.Background(), &transport.AuthFactorLoginRequest{
		Type:      "totp",
		LookupKey: []byte("key"),
	})
	if err != nil {
		t.Fatalf("resolveUserAuthFactorLogin: %v", err)
	}
	if resp.UserID != 7 {
		t.Errorf("UserID: got %d, want 7", resp.UserID)
	}
	if resp.Username != "" {
		t.Errorf("Username: got %q, want empty", resp.Username)
	}
}
