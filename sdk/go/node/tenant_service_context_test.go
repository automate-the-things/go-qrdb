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
	// The ceremony context acts only in a non-strict tenant (owner ruling
	// 1807 item 1), which a FIPS-140 build's strict floor never leaves.
	node.WithoutFIPSFloorForTest(t)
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

	member, err := n.Services().User.GetUserByUsername(tenant.WithTenantID(context.Background(), delegatingTenant), delegatingTenant, delegatingTenant+"-admin")
	if err != nil {
		t.Fatalf("resolve %s-admin: %v", delegatingTenant, err)
	}
	u, err := users.GetUser(ctx, member.ID)
	if err != nil {
		t.Fatalf("GetUser in %s: %v", delegatingTenant, err)
	}
	if u.Username != "" || u.RoleIDs != nil || u.CreatedAt != "" {
		t.Errorf("GetUser under the ceremony returned more than the ceremony view: %+v", u)
	}

	// ActivatePending on an active user: refused by the conditional activation.
	var notPending *transport.AccountNotPendingError
	if _, err := users.ActivatePending(ctx, u.ID); !errors.As(err, &notPending) {
		t.Fatalf("ActivatePending(active) = %v (%T); want *AccountNotPendingError", err, err)
	}

	// Outside the ceremony operations: refused although the principal holds the grant.
	refusedOps := map[string]error{
		"UpdateUser": func() error {
			_, err := users.UpdateUser(ctx, &transport.UpdateUserRequest{ID: u.ID, Name: "Ceremony Updated"})
			return err
		}(),
		"EnableUser": users.EnableUser(ctx, u.ID),
		"DeleteUser": users.DeleteUser(ctx, u.ID),
		"GetUserByUsername": func() error {
			_, err := users.GetUserByUsername(ctx, delegatingTenant, delegatingTenant+"-admin")
			return err
		}(),
		"CreateUser": func() error {
			_, err := users.CreateUser(ctx, &transport.CreateUserRequest{
				Username: "ceremony-new", WithoutEmailLoginKey: true, TenantID: delegatingTenant,
			})
			return err
		}(),
	}
	for op, err := range refusedOps {
		var refused *node.CeremonyOperationRefusedError
		if !errors.As(err, &refused) || !errors.Is(err, node.ErrCeremonyOperationRefused) || refused.Method != op {
			t.Errorf("%s = %v (%T); want *CeremonyOperationRefusedError for %s", op, err, err, op)
		}
	}
	after, err := users.GetUser(ctx, u.ID)
	if err != nil {
		t.Fatalf("GetUser after refusals: %v", err)
	}
	if after.Name != u.Name {
		t.Errorf("a refused UpdateUser changed Name to %q", after.Name)
	}

	// Another tenant's user, by id, and the system tenant by email: refused.
	for _, other := range []string{otherTenant} {
		ou, err := n.Services().User.GetUserByUsername(tenant.WithTenantID(context.Background(), other), other, other+"-admin")
		if err != nil {
			t.Fatalf("resolve %s-admin: %v", other, err)
		}
		if _, err := users.GetUser(ctx, ou.ID); err == nil {
			t.Errorf("GetUser of a %s user admitted the %s tenant service context", other, delegatingTenant)
		}
	}
	if _, err := users.GetUserByEmail(ctx, tenantid.System, "admin@system.test"); err == nil {
		t.Errorf("GetUserByEmail in the system tenant admitted the %s tenant service context", delegatingTenant)
	}

	// Each allowed decision is recorded under the principal in the tenant's trail.
	subject := sdk.ServicePrincipalSubjectPrefix + principal
	for _, p := range []permission.Permission{permission.UsersRead, permission.UsersEnable} {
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
	// A non-strict tenant, so the refusal is the missing ceiling grant and
	// not a FIPS-140 build's strict floor.
	node.WithoutFIPSFloorForTest(t)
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
	cfg.Storage.Backend = string(database.BackendMemory)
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
