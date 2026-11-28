// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package node_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTenantServiceContext_ActsInOneTenantUnderTheCeiling proves the tenant
// service context reads, updates and enables the tenant's own users, and
// that the authorizer's ordinary checks refuse every other tenant and every
// permission outside the fixed ceiling, even when the principal holds it.
func TestTenantServiceContext_ActsInOneTenantUnderTheCeiling(t *testing.T) {
	principal := uniquePrincipal("tenant-ceremony")
	permission.RegisterRoleGrant(principal,
		permission.UsersRead, permission.UsersUpdate, permission.UsersEnable,
		permission.UsersDelete, permission.UsersCreate)
	n, _, trail := newDelegatingNodeWithTrail(t, principal)

	ctx, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	if err != nil {
		t.Fatalf("TenantServiceContext: %v", err)
	}
	users := n.Client().Users()

	u, err := users.GetUserByUsername(ctx, delegatingTenant, delegatingTenant+"-admin")
	if err != nil {
		t.Fatalf("GetUserByUsername in %s: %v", delegatingTenant, err)
	}
	if _, err := users.UpdateUser(ctx, &transport.UpdateUserRequest{ID: u.ID, Name: "Ceremony Updated"}); err != nil {
		t.Fatalf("UpdateUser in %s: %v", delegatingTenant, err)
	}
	if err := users.EnableUser(ctx, u.ID); err != nil {
		t.Fatalf("EnableUser in %s: %v", delegatingTenant, err)
	}

	// Outside the ceiling: refused although the principal holds the grant.
	var denied *sdk.PermissionDeniedError
	if err := users.DeleteUser(ctx, u.ID); !errors.As(err, &denied) {
		t.Fatalf("DeleteUser = %v (%T); want *PermissionDeniedError", err, err)
	}
	if _, err := users.CreateUser(ctx, &transport.CreateUserRequest{
		Username: "ceremony-new", WithoutEmailLoginKey: true, TenantID: delegatingTenant,
	}); !errors.As(err, &denied) {
		t.Fatalf("CreateUser = %v (%T); want *PermissionDeniedError", err, err)
	}

	// Another tenant and the system tenant: refused.
	for _, other := range []string{otherTenant, tenantid.System} {
		if _, err := users.GetUserByUsername(ctx, other, other+"-admin"); err == nil {
			t.Errorf("GetUserByUsername in %s admitted the %s tenant service context", other, delegatingTenant)
		}
	}

	// Each allowed decision is recorded under the principal in the tenant's trail.
	subject := sdk.ServicePrincipalSubjectPrefix + principal
	for _, p := range []permission.Permission{permission.UsersRead, permission.UsersUpdate, permission.UsersEnable} {
		page, err := trail.Query(context.Background(), audit.Filter{
			TenantID: delegatingTenant, Actor: subject, Action: "auth.authorize", Resource: string(p), Outcome: "success",
		})
		if err != nil {
			t.Fatalf("Query(%s): %v", p, err)
		}
		if len(page.Events) == 0 {
			t.Errorf("no %s authorization by %s recorded under %s", p, subject, delegatingTenant)
		}
	}
}

// TestTenantServiceContext_Refused proves every refusal is typed and fails
// closed before any identity is minted.
func TestTenantServiceContext_Refused(t *testing.T) {
	principal := uniquePrincipal("tenant-ceremony-refused")
	permission.RegisterRoleGrant(principal, permission.UsersRead)
	n, _, _ := newDelegatingNodeWithTrail(t, principal)
	ctx := context.Background()

	suspended := tenant.StatusSuspended
	if _, err := n.Services().Tenant.UpdateTenant(ctx, otherTenant, tenant.TenantPatch{Status: &suspended}); err != nil {
		t.Fatalf("suspend %s: %v", otherTenant, err)
	}

	for name, id := range map[string]string{
		"missing":   "",
		"system":    tenantid.System,
		"invalid":   "../escape",
		"unknown":   "no-such-tenant",
		"suspended": otherTenant,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := n.TenantServiceContext(ctx, id)
			var refused *node.TenantServiceContextError
			if !errors.As(err, &refused) || got != nil {
				t.Fatalf("TenantServiceContext(%q) = %v, %v (%T); want *TenantServiceContextError", id, got, err, err)
			}
			if refused.TenantID != id {
				t.Fatalf("refused.TenantID = %q; want %q", refused.TenantID, id)
			}
		})
	}
}

// TestTenantServiceContext_NoCeilingGrantRefused proves a principal holding
// none of the ceiling's permissions gets no context.
func TestTenantServiceContext_NoCeilingGrantRefused(t *testing.T) {
	principal := uniquePrincipal("tenant-ceremony-ungranted")
	permission.RegisterRoleGrant(principal, permission.UsersDelete, permission.AdminStatus)
	n, _, _ := newDelegatingNodeWithTrail(t, principal)

	_, err := n.TenantServiceContext(context.Background(), delegatingTenant)
	var refused *node.TenantServiceContextError
	if !errors.As(err, &refused) {
		t.Fatalf("TenantServiceContext without a ceiling grant = %v (%T); want *TenantServiceContextError", err, err)
	}
}

// TestTenantServiceContext_NoServicePrincipal proves a node with no service
// principal refuses with ErrNoServicePrincipal.
func TestTenantServiceContext_NoServicePrincipal(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	n, err := node.NewStandaloneNode(context.Background(), cfg, nil)
	if err != nil {
		t.Fatalf("NewStandaloneNode: %v", err)
	}
	t.Cleanup(func() { _ = n.Close() })
	for name, nd := range map[string]*node.Node{"a started node": n, "a zero node": {}} {
		t.Run(name, func(t *testing.T) {
			if ctx, err := nd.TenantServiceContext(context.Background(), delegatingTenant); ctx != nil || !errors.Is(err, node.ErrNoServicePrincipal) {
				t.Fatalf("TenantServiceContext = %v, %v; want ErrNoServicePrincipal", ctx, err)
			}
		})
	}
}
