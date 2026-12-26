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

package quic

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// loginFactorSvc is a UserAuthFactorServicer whose lookup returns a real
// factor so the login enrichment path can be exercised.
type loginFactorSvc struct{}

var _ service.UserAuthFactorServicer = (*loginFactorSvc)(nil)

func (loginFactorSvc) Add(_ context.Context, _ uint64, _ *auth.AuthFactor) error { return nil }
func (loginFactorSvc) AddConditional(_ context.Context, _ uint64, _ *auth.AuthFactor, _ auth.FactorAddCondition) (uint64, error) {
	return 0, nil
}
func (loginFactorSvc) FactorSetVersion(_ context.Context, _ uint64) (uint64, error) { return 0, nil }
func (loginFactorSvc) List(_ context.Context, _ uint64) ([]*auth.AuthFactor, error) {
	return nil, nil
}
func (loginFactorSvc) Get(_ context.Context, _ string) (*auth.AuthFactor, error) { return nil, nil }
func (loginFactorSvc) LookupByCredentialKey(_ context.Context, ty auth.AuthFactorType, _ []byte) (*auth.AuthFactor, error) {
	return &auth.AuthFactor{ID: "factor-1", UserID: 42, Type: ty}, nil
}
func (loginFactorSvc) Remove(_ context.Context, _ string, _ bool) error { return nil }
func (loginFactorSvc) Delete(_ context.Context, _ string, _ bool) error { return nil }
func (loginFactorSvc) Rotate(_ context.Context, _ string, _ *auth.AuthFactor) error {
	return nil
}
func (loginFactorSvc) Relabel(_ context.Context, _ string, _ string) error     { return nil }
func (loginFactorSvc) MarkUsed(_ context.Context, _ string, _ time.Time) error { return nil }

func TestQUICUserAuthFactorLogin_Enriches(t *testing.T) {
	userSvc := &mockUserService{
		getUserFn: func(_ context.Context, id uint64) (*user.User, error) {
			if id != 42 {
				t.Fatalf("GetUser id = %d, want 42", id)
			}
			return &user.User{
				ID:        42,
				Username:  "alice",
				TenantID:  "acme",
				RoleIDs:   []string{"admin"},
				Lifecycle: user.LifecycleActive,
			}, nil
		},
	}
	srv := NewServer(nil, nil, "localhost:0",
		WithUserAuthFactorService(loginFactorSvc{}),
		WithUserService(userSvc),
	)

	payload, _ := json.Marshal(quicUserFactorLoginRequest{Type: "totp", LookupKey: []byte("key")})
	out, err := srv.handleUserAuthFactorLogin(context.Background(), payload)
	if err != nil {
		t.Fatalf("handleUserAuthFactorLogin: %v", err)
	}
	var resp map[string]any
	if err := json.Unmarshal(out, &resp); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp["username"] != "alice" {
		t.Errorf("username: got %v, want alice", resp["username"])
	}
	if resp["tenant_id"] != "acme" {
		t.Errorf("tenant_id: got %v, want acme", resp["tenant_id"])
	}
	roles, ok := resp["roles"].([]any)
	if !ok || len(roles) != 1 || roles[0] != "admin" {
		t.Errorf("roles: got %v, want [admin]", resp["roles"])
	}
	if active, _ := resp["active"].(bool); !active {
		t.Errorf("active: got %v, want true", resp["active"])
	}
}
