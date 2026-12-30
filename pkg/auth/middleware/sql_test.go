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

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ---------------------------------------------------------------------------
// Authenticate tests
// ---------------------------------------------------------------------------

func TestAuthenticateSQL_Success(t *testing.T) {
	id := &auth.Identity{Subject: "alice", TenantID: "t1"}
	authn := &mockAuthenticator{name: "test-authn", identity: id}
	authz := &mockAuthorizer{}

	m := newTestMiddleware(authz, WithAuthenticator(authn))

	ctx, identity, err := m.Authenticate(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if identity == nil {
		t.Fatal("expected non-nil identity")
	}
	if identity.Subject != "alice" {
		t.Errorf("expected subject 'alice', got %q", identity.Subject)
	}
	if identity.TenantID != "t1" {
		t.Errorf("expected tenant 't1', got %q", identity.TenantID)
	}

	// Verify identity is stored in context.
	ctxID := auth.IdentityFromContext(ctx)
	if ctxID == nil {
		t.Fatal("expected identity in context")
	}
	if ctxID.Subject != "alice" {
		t.Errorf("expected context subject 'alice', got %q", ctxID.Subject)
	}
}

func TestAuthenticateSQL_Unauthenticated(t *testing.T) {
	authn := &mockAuthenticator{name: "mtls", err: auth.ErrUnauthenticated}
	authz := &mockAuthorizer{}

	m := newTestMiddleware(authz, WithAuthenticator(authn))

	_, _, err := m.Authenticate(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("expected ErrUnauthenticated, got %v", err)
	}
}

func TestAuthenticateSQL_NoAuthenticators(t *testing.T) {
	authz := &mockAuthorizer{}
	m := newTestMiddleware(authz)

	_, _, err := m.Authenticate(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	if !errors.Is(err, auth.ErrUnauthenticated) {
		t.Errorf("expected ErrUnauthenticated, got %v", err)
	}
}

func TestAuthenticateSQL_UserEnrichment(t *testing.T) {
	id := &auth.Identity{Subject: "charlie", TenantID: "t1", Roles: []string{"base"}}
	authn := &mockAuthenticator{name: "test-authn", identity: id}
	authz := &mockAuthorizer{}
	users := &mockUserServicer{
		user: &user.User{
			Username:  "charlie",
			TenantID:  "t1",
			RoleIDs:   []string{"admin", "operator"},
			Lifecycle: user.LifecycleActive,
		},
	}

	m := newTestMiddleware(authz, WithAuthenticator(authn), WithUserService(users))

	_, identity, err := m.Authenticate(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(identity.Roles) != 2 {
		t.Fatalf("expected 2 roles, got %d", len(identity.Roles))
	}
	if identity.Roles[0] != "admin" || identity.Roles[1] != "operator" {
		t.Errorf("expected roles [admin operator], got %v", identity.Roles)
	}
}

func TestAuthenticateSQL_UserDisabled(t *testing.T) {
	id := &auth.Identity{Subject: "disabled-user", TenantID: "t1"}
	authn := &mockAuthenticator{name: "test-authn", identity: id}
	authz := &mockAuthorizer{}
	users := &mockUserServicer{
		user: &user.User{
			Username:  "disabled-user",
			TenantID:  "t1",
			Lifecycle: user.LifecycleDisabled,
		},
	}

	m := newTestMiddleware(authz, WithAuthenticator(authn), WithUserService(users))

	_, _, err := m.Authenticate(context.Background())
	if err == nil {
		t.Fatal("expected error for disabled user")
	}

	var ude *UserDisabledError
	if !errors.As(err, &ude) {
		t.Fatalf("expected UserDisabledError, got %T: %v", err, err)
	}
}

func TestAuthenticateSQL_StoreUnavailable(t *testing.T) {
	id := &auth.Identity{Subject: "alice", TenantID: "t1"}
	authn := &mockAuthenticator{name: "test-authn", identity: id}
	authz := &mockAuthorizer{}
	users := &mockUserServicer{err: errors.New("raft not ready")}

	m := newTestMiddleware(authz, WithAuthenticator(authn), WithUserService(users))

	_, _, err := m.Authenticate(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}

	var sue *StoreUnavailableError
	if !errors.As(err, &sue) {
		t.Fatalf("expected StoreUnavailableError, got %T: %v", err, err)
	}
}
