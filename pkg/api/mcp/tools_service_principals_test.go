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
	"encoding/json"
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
	if code := ServiceErrorCode(dekCall(t, ctx, handleServicePrincipalGet(store), id, &got)); code != wire.CodeNotFound {
		t.Fatalf("get after delete: code %v, want NotFound", code)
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
// argument to the InvalidArgument code of the envelope the caller reads.
func TestServicePrincipalToolsRequireTheirArguments(t *testing.T) {
	store, err := serviceprincipal.NewStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServicePrincipals(store))
	for _, verb := range []string{"create", "get", "disable", "delete"} {
		res := callToolThroughServer(t, s, "qrdb_service_principal_"+verb)
		raw, err := json.Marshal(res.StructuredContent)
		if err != nil {
			t.Fatal(err)
		}
		var envelope struct {
			Error struct {
				Code wire.Code `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(raw, &envelope); err != nil {
			t.Fatalf("%s: envelope %s: %v", verb, raw, err)
		}
		if !res.IsError || envelope.Error.Code != wire.CodeInvalidArgument {
			t.Errorf("%s: envelope %s, want the InvalidArgument code", verb, raw)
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
