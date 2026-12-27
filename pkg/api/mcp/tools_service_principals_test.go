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

package mcp

import (
	"context"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func newTestPrincipalStore(t *testing.T) serviceprincipal.Store {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(mcpPolicyStores{
		"acme":   kvstoretest.NewGuardedMemoryStore(),
		"globex": kvstoretest.NewGuardedMemoryStore(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// TestServicePrincipalToolsLifecycle drives the five tools.
func TestServicePrincipalToolsLifecycle(t *testing.T) {
	store := newTestPrincipalStore(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	var created serviceprincipal.ServicePrincipal
	if err := dekCall(t, ctx, handleServicePrincipalCreate(store), map[string]any{"name": "billing"}, &created); err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.ID == "" || created.TenantID != "acme" || created.Kind != "svc" || created.Name != "billing" || !created.Active() {
		t.Fatalf("created = %+v", created)
	}
	id := map[string]any{"id": created.ID}
	var got serviceprincipal.ServicePrincipal
	if err := dekCall(t, ctx, handleServicePrincipalGet(store), id, &got); err != nil || got != created {
		t.Fatalf("get = %+v, %v; want %+v", got, err, created)
	}
	if err := dekCall(t, ctx, handleServicePrincipalCreate(store), map[string]any{"name": "zeta"}, &got); err != nil {
		t.Fatalf("create a second: %v", err)
	}
	var list serviceprincipal.ListResponse
	if err := dekCall(t, ctx, handleServicePrincipalList(store), map[string]any{"page": 1, "page_size": 1}, &list); err != nil ||
		len(list.ServicePrincipals) != 1 || list.Total != 2 || !list.HasMore {
		t.Fatalf("list = %+v, %v; want one of two", list, err)
	}
	if err := dekCall(t, ctx, handleServicePrincipalDisable(store), id, &got); err != nil || got.State != serviceprincipal.StateDisabled {
		t.Fatalf("disable = %+v, %v", got, err)
	}
	var deleted map[string]bool
	if err := dekCall(t, ctx, handleServicePrincipalDelete(store), id, &deleted); err != nil || !deleted["deleted"] {
		t.Fatalf("delete = %v, %v", deleted, err)
	}
	if err := dekCall(t, ctx, handleServicePrincipalGet(store), id, &got); err != nil || !got.Deleted() || got.Name != "billing" {
		t.Fatalf("get after delete = %+v, %v, want the deleted one's name", got, err)
	}
	other := tenant.WithTenantID(context.Background(), "globex")
	if code := ServiceErrorCode(dekCall(t, other, handleServicePrincipalGet(store), id, &got)); code != wire.CodeNotFound {
		t.Fatalf("get of another tenant's deleted one: code %v, want NotFound", code)
	}
	if code := ServiceErrorCode(dekCall(t, ctx, handleServicePrincipalDelete(store), id, &deleted)); code != wire.CodeNotFound {
		t.Fatalf("second delete: code %v, want NotFound", code)
	}
}

// TestServicePrincipalToolErrorsCarryTheSharedClassification holds each
// refusal, another tenant's caller included, to the wire code the other
// transports give it.
func TestServicePrincipalToolErrorsCarryTheSharedClassification(t *testing.T) {
	store := newTestPrincipalStore(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	other := tenant.WithTenantID(context.Background(), "globex")
	created, err := store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	mine := map[string]any{"id": created.ID}
	missing := map[string]any{"id": "00000000-0000-4000-8000-000000000000"}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		h    func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args map[string]any
		want wire.Code
	}{
		{"create taken", ctx, handleServicePrincipalCreate(store), map[string]any{"name": "billing"}, wire.CodeAlreadyExists},
		{"get missing", ctx, handleServicePrincipalGet(store), missing, wire.CodeNotFound},
		{"disable missing", ctx, handleServicePrincipalDisable(store), missing, wire.CodeNotFound},
		{"delete missing", ctx, handleServicePrincipalDelete(store), missing, wire.CodeNotFound},
		{"create in another tenant", other, handleServicePrincipalCreate(store), map[string]any{"name": "x", "tenant_id": "acme"}, wire.CodePermissionDenied},
		{"list another tenant", other, handleServicePrincipalList(store), map[string]any{"tenant_id": "acme"}, wire.CodePermissionDenied},
		{"get from another tenant", other, handleServicePrincipalGet(store), mine, wire.CodeNotFound},
		{"disable from another tenant", other, handleServicePrincipalDisable(store), mine, wire.CodeNotFound},
		{"delete from another tenant", other, handleServicePrincipalDelete(store), mine, wire.CodeNotFound},
	} {
		var out any
		err := dekCall(t, tc.ctx, tc.h, tc.args, &out)
		if code := ServiceErrorCode(err); err == nil || code != tc.want {
			t.Errorf("%s: code %v (err %v), want %v", tc.name, code, err, tc.want)
		}
	}
	if got, err := store.Get(ctx, created.ID); err != nil || !got.Active() {
		t.Fatalf("after the refusals = %+v, %v, want it active", got, err)
	}
}

// TestServicePrincipalToolsRequireTheirArguments holds a missing required
// argument to a tool-result error.
func TestServicePrincipalToolsRequireTheirArguments(t *testing.T) {
	store := newTestPrincipalStore(t)
	for name, h := range map[string]func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error){
		"create":  handleServicePrincipalCreate(store),
		"get":     handleServicePrincipalGet(store),
		"disable": handleServicePrincipalDisable(store),
		"delete":  handleServicePrincipalDelete(store),
	} {
		res, err := h(context.Background(), mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: map[string]any{}}})
		if err != nil || !res.IsError {
			t.Errorf("%s: %+v, %v, want a tool-result error", name, res, err)
		}
	}
}

// TestServicePrincipalToolsRegisteredOnlyWithTheStore holds
// WithServicePrincipals to the five tools.
func TestServicePrincipalToolsRegisteredOnlyWithTheStore(t *testing.T) {
	bare := NewServer(newMockKVService(), newMockAdminService(), ":0")
	with := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServicePrincipals(newTestPrincipalStore(t)))
	for _, verb := range []string{"create", "get", "list", "disable", "delete"} {
		n := "qrdb_service_principal_" + verb
		if bare.mcpSrv.GetTool(n) != nil {
			t.Errorf("%s registered without WithServicePrincipals", n)
		}
		if with.mcpSrv.GetTool(n) == nil {
			t.Errorf("%s not registered with WithServicePrincipals", n)
		}
	}
}
