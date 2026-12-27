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
	"reflect"
	"strings"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func newTestPrincipalStore(t *testing.T) serviceprincipal.Store {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(mcpPolicyStores{
		"acme":   kvstore.NewMemoryKVStore(),
		"globex": kvstore.NewMemoryKVStore(),
	}, serviceprincipal.WithSecretStore(principaltest.NewSecrets()))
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
	if err := dekCall(t, ctx, handleServicePrincipalGet(store), id, &got); err != nil || !reflect.DeepEqual(got, created) {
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

// TestServicePrincipalCredentialTools binds a certificate, creates a client
// credential, and removes both. The record never carries the secret.
func TestServicePrincipalCredentialTools(t *testing.T) {
	store := newTestPrincipalStore(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	created, err := store.Create(ctx, &serviceprincipal.CreateRequest{Name: "billing"})
	if err != nil {
		t.Fatal(err)
	}
	id := map[string]any{"id": created.ID}
	var bound serviceprincipal.ServicePrincipal
	if err := dekCall(t, ctx, handleServicePrincipalBindCertificate(store),
		map[string]any{"id": created.ID, "name": "billing-1", "issuer": principaltest.Issuer}, &bound); err != nil ||
		len(bound.Credentials) != 1 || bound.Credentials[0].Name != "billing-1" || bound.Credentials[0].Issuer != principaltest.Issuer {
		t.Fatalf("bind = %+v, %v", bound, err)
	}
	var made serviceprincipal.ClientCredential
	if err := dekCall(t, ctx, handleServicePrincipalCreateClientCredential(store), id, &made); err != nil || made.Secret == "" || made.ClientID == "" {
		t.Fatalf("create client credential: %v, want a client id and a secret", err)
	}
	var record json.RawMessage
	if err := dekCall(t, ctx, handleServicePrincipalGet(store), id, &record); err != nil || strings.Contains(string(record), made.Secret) {
		t.Fatalf("get: %v, carries the secret: %t", err, strings.Contains(string(record), made.Secret))
	}
	for _, credential := range []string{bound.Credentials[0].ID, made.CredentialID} {
		var out map[string]bool
		if err := dekCall(t, ctx, handleServicePrincipalUnbindCredential(store),
			map[string]any{"id": created.ID, "credential_id": credential}, &out); err != nil || !out["unbound"] {
			t.Fatalf("unbind = %v, %v", out, err)
		}
	}
	if got, err := store.Get(ctx, created.ID); err != nil || len(got.Credentials) != 0 {
		t.Fatalf("after the unbinds = %+v, %v", got, err)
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
	bound, err := store.BindCertificate(ctx, &serviceprincipal.BindCertificateRequest{ID: created.ID, Name: "billing-1", Issuer: principaltest.Issuer})
	if err != nil {
		t.Fatal(err)
	}
	mine := map[string]any{"id": created.ID}
	bindArgs := func(id, name string) map[string]any {
		return map[string]any{"id": id, "name": name, "issuer": principaltest.Issuer}
	}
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
		{"bind taken", ctx, handleServicePrincipalBindCertificate(store), bindArgs(created.ID, "billing-1"), wire.CodeAlreadyExists},
		{"client credential missing", ctx, handleServicePrincipalCreateClientCredential(store), missing, wire.CodeNotFound},
		{"unbind missing", ctx, handleServicePrincipalUnbindCredential(store), map[string]any{"id": created.ID, "credential_id": "none"}, wire.CodeNotFound},
		{"bind from another tenant", other, handleServicePrincipalBindCertificate(store), bindArgs(created.ID, "x"), wire.CodeNotFound},
		{"client credential from another tenant", other, handleServicePrincipalCreateClientCredential(store), mine, wire.CodeNotFound},
		{"unbind from another tenant", other, handleServicePrincipalUnbindCredential(store), map[string]any{"id": created.ID, "credential_id": bound.Credentials[0].ID}, wire.CodeNotFound},
	} {
		var out any
		err := dekCall(t, tc.ctx, tc.h, tc.args, &out)
		if code := ServiceErrorCode(err); err == nil || code != tc.want {
			t.Errorf("%s: code %v (err %v), want %v", tc.name, code, err, tc.want)
		}
	}
	if got, err := store.Get(ctx, created.ID); err != nil || !reflect.DeepEqual(got, bound) {
		t.Fatalf("after the refusals = %+v, %v, want %+v", got, err, bound)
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
		"bind":    handleServicePrincipalBindCertificate(store),
		"secret":  handleServicePrincipalCreateClientCredential(store),
		"unbind":  handleServicePrincipalUnbindCredential(store),
	} {
		res, err := h(context.Background(), mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: map[string]any{}}})
		if err != nil || !res.IsError {
			t.Errorf("%s: %+v, %v, want a tool-result error", name, res, err)
		}
	}
}

// TestServicePrincipalToolsRegisteredOnlyWithTheStore holds
// WithServicePrincipals to its tools.
func TestServicePrincipalToolsRegisteredOnlyWithTheStore(t *testing.T) {
	bare := NewServer(newMockKVService(), newMockAdminService(), ":0")
	with := NewServer(newMockKVService(), newMockAdminService(), ":0", WithServicePrincipals(newTestPrincipalStore(t)))
	for _, verb := range []string{
		"create", "get", "list", "disable", "delete", "bind_certificate", "create_client_credential", "unbind_credential",
	} {
		n := "qrdb_service_principal_" + verb
		if bare.mcpSrv.GetTool(n) != nil {
			t.Errorf("%s registered without WithServicePrincipals", n)
		}
		if with.mcpSrv.GetTool(n) == nil {
			t.Errorf("%s not registered with WithServicePrincipals", n)
		}
	}
}

// TestManagedServicePrincipalTools runs the contract of a managed principal
// over the tools.
func TestManagedServicePrincipalTools(t *testing.T) {
	store, roles := newTestPrincipalStore(t), authtest.BuiltInRoles(t, "acme")
	call := func(ctx context.Context, h func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error), args map[string]any) (*serviceprincipal.ServicePrincipal, error) {
		var p serviceprincipal.ServicePrincipal
		if err := dekCall(t, ctx, h, args, &p); err != nil {
			return nil, err
		}
		return &p, nil
	}
	code := func(want wire.Code) func(error) bool {
		return func(err error) bool { return ServiceErrorCode(err) == want }
	}
	principaltest.CheckManaged(t, principaltest.ManagedVerbs{
		Create: func(ctx context.Context, req *serviceprincipal.CreateRequest) (*serviceprincipal.ServicePrincipal, error) {
			transports, err := json.Marshal(req.Transports)
			if err != nil {
				t.Fatal(err)
			}
			return call(ctx, handleServicePrincipalCreate(store), map[string]any{
				"name": req.Name, "tenant_id": req.TenantID, "managed": req.Managed, "transports": string(transports),
			})
		},
		Bind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, handleServicePrincipalBindRole(store, roles, nil), map[string]any{"id": id, "role_id": roleID})
		},
		Unbind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, handleServicePrincipalUnbindRole(store, nil), map[string]any{"id": id, "role_id": roleID})
		},
		Denied: code(wire.CodePermissionDenied), NotFound: code(wire.CodeNotFound), Invalid: code(wire.CodeInvalidArgument),
	}, "acme", "globex", role.SystemRoleID("acme", role.RoleNameUser))
}

// TestServicePrincipalToolsRefuseBadArguments answers a tool error for a list
// that is none and for a role id left out.
func TestServicePrincipalToolsRefuseBadArguments(t *testing.T) {
	store := newTestPrincipalStore(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	for name, tc := range map[string]struct {
		h    func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args map[string]any
		want string
	}{
		"transports": {handleServicePrincipalCreate(store), map[string]any{"name": "billing", "managed": true, "transports": "grpc"}, "transports"},
		"bind":       {handleServicePrincipalBindRole(store, nil, nil), map[string]any{"id": "x"}, "role_id"},
		"unbind":     {handleServicePrincipalUnbindRole(store, nil), map[string]any{"id": "x"}, "role_id"},
	} {
		res, err := tc.h(ctx, mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: tc.args}})
		if err != nil || !res.IsError || !strings.Contains(res.Content[0].(mcp.TextContent).Text, tc.want) {
			t.Errorf("%s = %+v, %v; want a tool error naming %s", name, res, err, tc.want)
		}
	}
}
