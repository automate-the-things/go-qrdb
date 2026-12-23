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

package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// dekTestStores resolves one in-memory store per tenant.
type dekTestStores map[string]*kvstore.MemoryKVStore

func (d dekTestStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	s, ok := d[tenantID]
	if !ok {
		s = kvstore.NewMemoryKVStore()
		d[tenantID] = s
	}
	return s, nil
}

// newTestDEKService is the production DEK service over in-memory stores.
// fakeDEKKeyWrapProvider is a same-shaped keywrap.Provider test double --
// it "wraps" by copying bytes verbatim, the identical shape
// pkg/keywrap's own fakeHardwareProvider test double uses.
type fakeDEKKeyWrapProvider struct{}

func (fakeDEKKeyWrapProvider) ProviderID() string { return keywrap.SoftwareProviderID }

func (fakeDEKKeyWrapProvider) Wrap(_ context.Context, _ string, dek []byte) ([]byte, error) {
	out := make([]byte, len(dek))
	copy(out, dek)
	return out, nil
}

func (fakeDEKKeyWrapProvider) Unwrap(_ context.Context, _ string, wrapped []byte) ([]byte, error) {
	out := make([]byte, len(wrapped))
	copy(out, wrapped)
	return out, nil
}

// testDEKKeyWrapRegistry returns a Registry whose "software" entry is
// fakeDEKKeyWrapProvider, so a test gets a fully working DEK keyring with
// no filesystem key directory.
func testDEKKeyWrapRegistry() keywrap.Registry {
	r := keywrap.NewRegistry()
	_ = r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) {
		return fakeDEKKeyWrapProvider{}, nil
	})
	return r
}

func newTestDEKService(t *testing.T) service.DEKServicer {
	t.Helper()
	keyring, err := dek.NewKeyring(dekTestStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func dekCall(t *testing.T, ctx context.Context, h func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error), args map[string]any, out any) error {
	t.Helper()
	res, err := h(ctx, mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: args}})
	if err != nil {
		return err
	}
	if res.IsError {
		t.Fatalf("tool error result: %+v", res.Content)
	}
	text := res.Content[0].(mcp.TextContent).Text
	if err := json.Unmarshal([]byte(text), out); err != nil {
		t.Fatalf("decode %q: %v", text, err)
	}
	return nil
}

func TestDEKToolsRoundTripRotateRewrapRetire(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	b64 := base64.StdEncoding.EncodeToString

	var enc transport.TenantDEKEncryptResponse
	if err := dekCall(t, ctx, handleDEKEncrypt(svc), map[string]any{"plaintext": b64([]byte("s3cret")), "aad": b64([]byte("p"))}, &enc); err != nil {
		t.Fatal(err)
	}
	var st transport.TenantDEKStatusResponse
	if err := dekCall(t, ctx, handleDEKRotate(svc), map[string]any{}, &st); err != nil || st.CurrentVersion != 2 {
		t.Fatalf("rotate: %+v, %v", st, err)
	}
	var rw transport.TenantDEKRewrapResponse
	if err := dekCall(t, ctx, handleDEKRewrap(svc), map[string]any{"ciphertext": b64(enc.Ciphertext), "aad": b64([]byte("p"))}, &rw); err != nil || rw.ToVersion != 2 {
		t.Fatalf("rewrap: %+v, %v", rw, err)
	}
	if err := dekCall(t, ctx, handleDEKRetire(svc), map[string]any{"version": float64(1)}, &st); err != nil || st.Versions[0].RetiredAt == nil {
		t.Fatalf("retire: %+v, %v", st, err)
	}
	var dec transport.TenantDEKDecryptResponse
	if err := dekCall(t, ctx, handleDEKDecrypt(svc), map[string]any{"ciphertext": b64(rw.Ciphertext), "aad": b64([]byte("p"))}, &dec); err != nil || string(dec.Plaintext) != "s3cret" {
		t.Fatalf("decrypt: %+v, %v", dec, err)
	}
	if err := dekCall(t, ctx, handleDEKStatus(svc), map[string]any{}, &st); err != nil || st.TenantID != "acme" {
		t.Fatalf("status: %+v, %v", st, err)
	}
}

// TestDEKToolErrorsCarryTheSharedClassification: a cross-tenant call is
// PermissionDenied and a retire of the current version FailedPrecondition on
// MCP exactly as on gRPC.
func TestDEKToolErrorsCarryTheSharedClassification(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	var st transport.TenantDEKStatusResponse
	err := dekCall(t, ctx, handleDEKStatus(svc), map[string]any{"tenant_id": "globex"}, &st)
	if code := ServiceErrorCode(err); code != wire.CodePermissionDenied {
		t.Fatalf("cross-tenant: code %v (err %v), want PermissionDenied", code, err)
	}
	if err := dekCall(t, ctx, handleDEKRotate(svc), map[string]any{}, &st); err != nil {
		t.Fatal(err)
	}
	err = dekCall(t, ctx, handleDEKRetire(svc), map[string]any{"version": float64(1)}, &st)
	if code := ServiceErrorCode(err); code != wire.CodeFailedPrecondition {
		t.Fatalf("retire current: code %v (err %v), want FailedPrecondition", code, err)
	}
}

func TestDEKToolsEncryptAnEmptyValue(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	var enc transport.TenantDEKEncryptResponse
	if err := dekCall(t, ctx, handleDEKEncrypt(svc), map[string]any{"plaintext": ""}, &enc); err != nil {
		t.Fatal(err)
	}
	var dec transport.TenantDEKDecryptResponse
	ct := base64.StdEncoding.EncodeToString(enc.Ciphertext)
	if err := dekCall(t, ctx, handleDEKDecrypt(svc), map[string]any{"ciphertext": ct}, &dec); err != nil || len(dec.Plaintext) != 0 {
		t.Fatalf("decrypt empty: %+v, %v", dec, err)
	}
}

func TestDEKToolsRejectBadArguments(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := context.Background()
	for name, c := range map[string]struct {
		h    func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args map[string]any
	}{
		"missing plaintext": {handleDEKEncrypt(svc), map[string]any{}},
		"bad plaintext":     {handleDEKEncrypt(svc), map[string]any{"plaintext": "!!"}},
		"bad aad":           {handleDEKDecrypt(svc), map[string]any{"ciphertext": "AA==", "aad": "!!"}},
		"missing cipher":    {handleDEKRewrap(svc), map[string]any{}},
	} {
		res, err := c.h(ctx, mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: c.args}})
		if err != nil || res == nil || !res.IsError {
			t.Errorf("%s: res=%+v err=%v, want a tool error result", name, res, err)
		}
	}
}

func TestMCPDEKCreateKeyAndListKeys(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")

	var raw map[string]json.RawMessage
	if err := dekCall(t, ctx, handleDEKCreateKey(svc), map[string]any{"key_name": "payments"}, &raw); err != nil {
		t.Fatal(err)
	}
	// The result carries names and metadata only: no field can hold a key.
	allowed := map[string]bool{"tenant_id": true, "name": true, "algorithm": true, "current_version": true,
		"created_at": true, "disabled_at": true, "destroyed_at": true, "provider_id": true, "key_ref": true}
	for f := range raw {
		if !allowed[f] {
			t.Errorf("qrdb_dek_create_key result field %q is not a name or metadata field", f)
		}
	}
	var key transport.TenantDEKKey
	if err := dekCall(t, ctx, handleDEKCreateKey(svc), map[string]any{"tenant_id": "acme", "key_name": "audit"}, &key); err != nil {
		t.Fatal(err)
	}
	if key.Name != "audit" || key.TenantID != "acme" || key.CurrentVersion != 1 || key.ProviderID != keywrap.SoftwareProviderID {
		t.Fatalf("qrdb_dek_create_key = %+v", key)
	}
	var list transport.TenantDEKListKeysResponse
	if err := dekCall(t, ctx, handleDEKListKeys(svc), map[string]any{}, &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Keys) != 2 || list.Keys[0].Name != "audit" || list.Keys[1].Name != "payments" {
		t.Fatalf("qrdb_dek_list_keys = %+v, want [audit payments]", list)
	}

	keyring, err := dek.NewKeyring(dekTestStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		svc  service.DEKServicer
		h    func(service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args map[string]any
		want wire.Code
	}{
		"taken name":          {svc, dekCreateKeyHandler, map[string]any{"key_name": "payments"}, wire.CodeAlreadyExists},
		"missing name":        {svc, dekCreateKeyHandler, map[string]any{}, wire.CodeInvalidArgument},
		"invalid name":        {svc, dekCreateKeyHandler, map[string]any{"key_name": "../x"}, wire.CodeInvalidArgument},
		"cross tenant create": {svc, dekCreateKeyHandler, map[string]any{"tenant_id": "globex", "key_name": "x"}, wire.CodePermissionDenied},
		"cross tenant list":   {svc, dekListKeysHandler, map[string]any{"tenant_id": "globex"}, wire.CodePermissionDenied},
		"unsupported create":  {plain, dekCreateKeyHandler, map[string]any{"key_name": "x"}, wire.CodeUnimplemented},
		"unsupported list":    {plain, dekListKeysHandler, map[string]any{}, wire.CodeUnimplemented},
	} {
		var out transport.TenantDEKKey
		err := dekCall(t, ctx, c.h(c.svc), c.args, &out)
		if code := ServiceErrorCode(err); code != c.want {
			t.Errorf("%s: code %v (err %v), want %v", name, code, err, c.want)
		}
	}

	// Each tool declares its own permission; Operator lacks dek:create.
	perms := map[string]permission.Permission{}
	for _, st := range dekTools(svc) {
		perms[st.Tool.Name] = st.Perm
	}
	if perms["qrdb_dek_create_key"] != permission.DEKCreate || perms["qrdb_dek_list_keys"] != permission.DEKList {
		t.Errorf("tool permissions = %v, want dek:create and dek:list", perms)
	}
	if permission.HasRoleGrant(permission.RoleOperator, permission.DEKCreate) {
		t.Error("Operator holds dek:create")
	}
}

func dekCreateKeyHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKCreateKey(svc)
}

func dekListKeysHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKListKeys(svc)
}
