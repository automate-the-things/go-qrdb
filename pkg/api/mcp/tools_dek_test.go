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
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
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

// TestMCPDEKDisableKeyAndDestroyKey disables and destroys a named key through
// the tools: encrypt and decrypt under it are refused as FailedPrecondition,
// the destroyed key's status names no provider or key reference, the refusals
// keep their codes, and each tool carries its own Admin-only permission.
func TestMCPDEKDisableKeyAndDestroyKey(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	b64 := base64.StdEncoding.EncodeToString
	name := map[string]any{"key_name": "payments"}
	if err := dekCall(t, ctx, handleDEKCreateKey(svc), name, &transport.TenantDEKKey{}); err != nil {
		t.Fatal(err)
	}
	var enc transport.TenantDEKEncryptResponse
	if err := dekCall(t, ctx, handleDEKEncrypt(svc), map[string]any{"key_name": "payments", "plaintext": b64([]byte("card"))}, &enc); err != nil {
		t.Fatal(err)
	}

	keyring, err := dek.NewKeyring(dekTestStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	perms := map[string]permission.Permission{}
	for _, st := range dekTools(svc) {
		perms[st.Tool.Name] = st.Perm
	}
	for tool, c := range map[string]struct {
		h    func(service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		perm permission.Permission
	}{
		"qrdb_dek_disable_key": {dekDisableKeyHandler, permission.DEKDisable},
		"qrdb_dek_destroy_key": {dekDestroyKeyHandler, permission.DEKDestroy},
	} {
		for refusal, r := range map[string]struct {
			svc  service.DEKServicer
			args map[string]any
			want wire.Code
		}{
			"unknown name": {svc, map[string]any{"key_name": "nope"}, wire.CodeNotFound},
			"missing name": {svc, map[string]any{}, wire.CodeInvalidArgument},
			"invalid name": {svc, map[string]any{"key_name": "../x"}, wire.CodeInvalidArgument},
			"cross tenant": {svc, map[string]any{"tenant_id": "globex", "key_name": "payments"}, wire.CodePermissionDenied},
			"unsupported":  {plain, map[string]any{"key_name": "x"}, wire.CodeUnimplemented},
		} {
			err := dekCall(t, ctx, c.h(r.svc), r.args, &transport.TenantDEKStatusResponse{})
			if code := ServiceErrorCode(err); code != r.want {
				t.Errorf("%s %s: code %v (err %v), want %v", tool, refusal, code, err, r.want)
			}
		}
		if perms[tool] != c.perm {
			t.Errorf("%s permission = %q, want %q", tool, perms[tool], c.perm)
		}
		if permission.HasRoleGrant(permission.RoleOperator, c.perm) || !permission.HasRoleGrant(permission.RoleAdmin, c.perm) {
			t.Errorf("%s must be held by Admin and not Operator", c.perm)
		}
	}

	// refused asserts a tool call under the key answers FailedPrecondition.
	refused := func(what string, h func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error), args map[string]any) {
		t.Helper()
		err := dekCall(t, ctx, h, args, &transport.TenantDEKStatusResponse{})
		if code := ServiceErrorCode(err); code != wire.CodeFailedPrecondition {
			t.Errorf("%s: code %v (err %v), want FailedPrecondition", what, code, err)
		}
	}
	decrypt := map[string]any{"key_name": "payments", "ciphertext": b64(enc.Ciphertext)}

	// The refused calls above changed nothing: the key is first disabled here.
	var before, disabled, reply, read transport.TenantDEKStatusResponse
	if err := dekCall(t, ctx, handleDEKStatus(svc), name, &before); err != nil || before.DisabledAt != nil ||
		len(before.Versions) != 1 || before.Versions[0].ProviderID == "" || before.Versions[0].KeyRef == "" {
		t.Fatalf("status before disable = %+v, %v; want an enabled key naming its provider and key ref", before, err)
	}
	if err := dekCall(t, ctx, handleDEKDisableKey(svc), name, &disabled); err != nil {
		t.Fatal(err)
	}
	if disabled.TenantID != "acme" || disabled.KeyName != "payments" || disabled.DisabledAt == nil || disabled.DestroyedAt != nil {
		t.Fatalf("qrdb_dek_disable_key = %+v, want acme/payments disabled and not destroyed", disabled)
	}
	refused("encrypt under a disabled key", handleDEKEncrypt(svc), map[string]any{"key_name": "payments", "plaintext": b64([]byte("x"))})
	refused("decrypt under a disabled key", handleDEKDecrypt(svc), decrypt)

	if err := dekCall(t, ctx, handleDEKDestroyKey(svc), name, &reply); err != nil {
		t.Fatal(err)
	}
	if err := dekCall(t, ctx, handleDEKStatus(svc), name, &read); err != nil {
		t.Fatal(err)
	}
	for from, st := range map[string]transport.TenantDEKStatusResponse{"destroy": reply, "status": read} {
		if st.KeyName != "payments" || st.DestroyedAt == nil || len(st.Versions) != 1 {
			t.Fatalf("%s result = %+v, want the payments tombstone", from, st)
		}
		for _, v := range st.Versions {
			if v.ProviderID != "" || v.KeyRef != "" {
				t.Errorf("%s result: destroyed version %d names provider %q, key ref %q", from, v.Version, v.ProviderID, v.KeyRef)
			}
		}
	}
	refused("decrypt under a destroyed key", handleDEKDecrypt(svc), decrypt)
	refused("disable of a destroyed key", handleDEKDisableKey(svc), name)
}

// TestMCPDEKRewrapKey replaces the wrapping of a key version through the
// tool: the key's ciphertexts still decrypt, the refusals keep their codes
// and the tool has its own Admin-only permission.
func TestMCPDEKRewrapKey(t *testing.T) {
	const tool = "qrdb_dek_rewrap_key"
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	if err := dekCall(t, ctx, handleDEKCreateKey(svc), map[string]any{"key_name": "payments"}, &transport.TenantDEKKey{}); err != nil {
		t.Fatal(err)
	}
	card := base64.StdEncoding.EncodeToString([]byte("card"))
	for _, name := range []string{"", "payments"} {
		var enc transport.TenantDEKEncryptResponse
		if err := dekCall(t, ctx, handleDEKEncrypt(svc), map[string]any{"key_name": name, "plaintext": card}, &enc); err != nil {
			t.Fatal(err)
		}
		var st transport.TenantDEKStatusResponse
		if err := dekCall(t, ctx, handleDEKRewrapKey(svc), map[string]any{"key_name": name, "version": 1}, &st); err != nil ||
			st.TenantID != "acme" || st.KeyName != name || st.CurrentVersion != 1 {
			t.Fatalf("%s(%q) = %+v, %v; want acme's key at version 1", tool, name, st, err)
		}
		var dec transport.TenantDEKDecryptResponse
		sealed := base64.StdEncoding.EncodeToString(enc.Ciphertext)
		if err := dekCall(t, ctx, handleDEKDecrypt(svc), map[string]any{"key_name": name, "ciphertext": sealed}, &dec); err != nil || string(dec.Plaintext) != "card" {
			t.Fatalf("decrypt under %q after the rewrap = %q, %v; want the sealed value", name, dec.Plaintext, err)
		}
	}

	keyring, err := dek.NewKeyring(dekTestStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plain, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	for refusal, r := range map[string]struct {
		svc  service.DEKServicer
		args map[string]any
		want wire.Code
	}{
		"unknown name":    {svc, map[string]any{"key_name": "nope", "version": 1}, wire.CodeNotFound},
		"unknown version": {svc, map[string]any{"key_name": "payments", "version": 9}, wire.CodeNotFound},
		"missing version": {svc, map[string]any{"key_name": "payments"}, wire.CodeInvalidArgument},
		"cross tenant":    {svc, map[string]any{"tenant_id": "globex", "version": 1}, wire.CodePermissionDenied},
		"unsupported":     {plain, map[string]any{"version": 1}, wire.CodeUnimplemented},
	} {
		err := dekCall(t, ctx, handleDEKRewrapKey(r.svc), r.args, &transport.TenantDEKStatusResponse{})
		if code := ServiceErrorCode(err); code != r.want {
			t.Errorf("%s: code %v (err %v), want %v", refusal, code, err, r.want)
		}
	}
	found := false
	for _, st := range dekTools(svc) {
		if st.Tool.Name == tool {
			found = true
			if st.Perm != permission.DEKRewrapKey {
				t.Errorf("%s permission = %q, want %q", tool, st.Perm, permission.DEKRewrapKey)
			}
		}
	}
	if !found {
		t.Errorf("%s is not registered", tool)
	}
}

// rewrapCountingDEK counts the RewrapKey calls that reach the service.
type rewrapCountingDEK struct {
	service.DEKServicer
	calls int
}

func (c *rewrapCountingDEK) RewrapKey(ctx context.Context, tenantID, keyName string, version uint64) (*dek.Status, error) {
	c.calls++
	return c.DEKServicer.RewrapKey(ctx, tenantID, keyName, version)
}

// TestMCPDEKRewrapKey_RefusesAnInexactVersion: a version that is not a
// positive, exactly representable whole number is refused before the service
// is called, and the stored record keeps its bytes.
func TestMCPDEKRewrapKey_RefusesAnInexactVersion(t *testing.T) {
	stores := dekTestStores{}
	keyring, err := dek.NewKeyring(stores, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	inner, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	svc := &rewrapCountingDEK{DEKServicer: inner}
	ctx := tenant.WithTenantID(context.Background(), "acme")
	if err := dekCall(t, ctx, handleDEKRotate(svc), map[string]any{}, &transport.TenantDEKStatusResponse{}); err != nil {
		t.Fatal(err)
	}
	stored := func() []byte {
		raw, err := stores["acme"].Get(ctx, "__sys:dek/keyring")
		if err != nil || len(raw) == 0 {
			t.Fatalf("stored record = %q, %v", raw, err)
		}
		return bytes.Clone(raw)
	}
	before := stored()

	// The request is decoded from JSON, as on the wire.
	call := func(args string) error {
		var params mcp.CallToolParams
		if err := json.Unmarshal([]byte(`{"name":"qrdb_dek_rewrap_key","arguments":`+args+`}`), &params); err != nil {
			t.Fatal(err)
		}
		res, err := handleDEKRewrapKey(svc)(ctx, mcp.CallToolRequest{Params: params})
		if err == nil && (res == nil || res.IsError) {
			t.Fatalf("%s: tool error result %+v without an error", args, res)
		}
		return err
	}
	for name, args := range map[string]string{
		"fraction":                         `{"version": 1.5}`,
		"fraction, rounds to 1 as float64": `{"version": 1.0000000000000001}`,
		"fraction, rounds to 2 as float64": `{"version": 1.9999999999999999}`,
		"fraction by exponent":             `{"version": 15e-1}`,
		"tiny exponent":                    `{"version": 1e-999999999}`,
		"zero":                             `{"version": 0}`,
		"negative":                         `{"version": -1}`,
		"text":                             `{"version": "1"}`,
		"true":                             `{"version": true}`,
		"null":                             `{"version": null}`,
		"missing":                          `{}`,
		"2^53+1, rounded":                  `{"version": 9007199254740993}`,
		"beyond every uint64":              `{"version": 1e300}`,
	} {
		err := call(args)
		if code := ServiceErrorCode(err); code != wire.CodeInvalidArgument {
			t.Errorf("%s: code %v (err %v), want InvalidArgument", name, code, err)
		}
	}
	if svc.calls != 0 {
		t.Errorf("the service was called %d times, want 0", svc.calls)
	}
	if !bytes.Equal(before, stored()) {
		t.Error("a refused version changed the stored record")
	}

	if err := call(`{"version": 1}`); err != nil || svc.calls != 1 {
		t.Fatalf("version 1: %v after %d service calls, want success after 1", err, svc.calls)
	}
	// A whole number written with a fraction or an exponent is that number.
	if err := call(`{"version": 1.0}`); err != nil || svc.calls != 2 {
		t.Fatalf("version 1.0: %v after %d service calls, want success after 2", err, svc.calls)
	}
	if err := call(`{"version": 0.1e1}`); err != nil || svc.calls != 3 {
		t.Fatalf("version 0.1e1: %v after %d service calls, want success after 3", err, svc.calls)
	}
	// In process, without the wire form, the float64 is read at its exact value.
	if err := dekCall(t, ctx, handleDEKRewrapKey(svc), map[string]any{"version": float64(1)}, &transport.TenantDEKStatusResponse{}); err != nil || svc.calls != 4 {
		t.Fatalf("in-process version 1: %v after %d service calls, want success after 4", err, svc.calls)
	}
	if _, err := handleDEKRewrapKey(svc)(ctx, mcp.CallToolRequest{Params: mcp.CallToolParams{Arguments: map[string]any{"version": 1.5}}}); ServiceErrorCode(err) != wire.CodeInvalidArgument || svc.calls != 4 {
		t.Fatalf("in-process version 1.5: %v after %d service calls, want InvalidArgument and no call", err, svc.calls)
	}
}

// leakingDEKKeyWrapProvider fails every Wrap after the first with an error
// that quotes the key it was handed: a plain error, or with typed set a
// *service.CommandConflictError, which a refusal encoder would carry.
type leakingDEKKeyWrapProvider struct {
	fakeDEKKeyWrapProvider
	typed  bool
	wraps  int
	leaked string
}

func (p *leakingDEKKeyWrapProvider) Wrap(ctx context.Context, keyRef string, key []byte) ([]byte, error) {
	if p.wraps++; p.wraps == 1 {
		return p.fakeDEKKeyWrapProvider.Wrap(ctx, keyRef, key)
	}
	p.leaked = base64.StdEncoding.EncodeToString(key)
	if p.typed {
		return nil, &service.CommandConflictError{Message: "rejected input " + p.leaked}
	}
	return nil, errors.New("rejected input " + p.leaked)
}

// TestMCPDEKRewrapKey_ErrorTextCarriesNoKeyMaterial: what a key-wrap provider
// says about a failed wrap does not reach the caller.
func TestMCPDEKRewrapKey_ErrorTextCarriesNoKeyMaterial(t *testing.T) {
	for name, typed := range map[string]bool{"plain error": false, "typed refusal": true} {
		t.Run(name, func(t *testing.T) {
			provider := &leakingDEKKeyWrapProvider{typed: typed}
			r := keywrap.NewRegistry()
			if err := r.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return provider, nil }); err != nil {
				t.Fatal(err)
			}
			keyring, err := dek.NewKeyring(dekTestStores{}, dek.WithKeyWrapRegistry(r))
			if err != nil {
				t.Fatal(err)
			}
			svc, err := service.NewDEKService(keyring)
			if err != nil {
				t.Fatal(err)
			}
			ctx := tenant.WithTenantID(context.Background(), "acme")
			if err := dekCall(t, ctx, handleDEKRotate(svc), map[string]any{}, &transport.TenantDEKStatusResponse{}); err != nil {
				t.Fatal(err)
			}
			err = dekCall(t, ctx, handleDEKRewrapKey(svc), map[string]any{"version": float64(1)}, &transport.TenantDEKStatusResponse{})
			if !errors.Is(err, dek.ErrKeyWrapFailed) || provider.leaked == "" {
				t.Fatalf("rewrap with a failing provider: %T, want ErrKeyWrapFailed from a provider that quoted the key", err)
			}
			// The whole response the error middleware builds: text, code,
			// reason, metadata and retry delay.
			wireForm, mErr := json.Marshal(classifiedToolError("qrdb_dek_rewrap_key", err))
			if mErr != nil {
				t.Fatal(mErr)
			}
			if strings.Contains(string(wireForm), provider.leaked) || strings.Contains(string(wireForm), "rejected input") {
				t.Errorf("the tool's error response carries the provider's error: %s", wireForm)
			}
			if code := ServiceErrorCode(err); code != wire.CodeInvalidArgument {
				t.Errorf("code %v, want InvalidArgument, the key-wrap failure's own", code)
			}
		})
	}
}

// TestMCPDEK_StatusRotateEncryptDecryptByKeyName drives the four existing
// keyring tools with key_name set: each acts on that named key and leaves the
// default keyring alone, the status result names the key, the refusals keep
// their codes, and each tool declares the optional key_name argument.
func TestMCPDEK_StatusRotateEncryptDecryptByKeyName(t *testing.T) {
	svc := newTestDEKService(t)
	ctx := tenant.WithTenantID(context.Background(), "acme")
	b64 := base64.StdEncoding.EncodeToString
	if err := dekCall(t, ctx, handleDEKCreateKey(svc), map[string]any{"key_name": "payments"}, &transport.TenantDEKKey{}); err != nil {
		t.Fatal(err)
	}

	var st transport.TenantDEKStatusResponse
	if err := dekCall(t, ctx, handleDEKStatus(svc), map[string]any{"key_name": "payments"}, &st); err != nil {
		t.Fatal(err)
	}
	if st.KeyName != "payments" || st.TenantID != "acme" || st.CurrentVersion != 1 || st.DisabledAt != nil || st.DestroyedAt != nil {
		t.Fatalf("qrdb_dek_status(payments) = %+v, want acme/payments at version 1", st)
	}
	if err := dekCall(t, ctx, handleDEKRotate(svc), map[string]any{"key_name": "payments"}, &st); err != nil || st.KeyName != "payments" || st.CurrentVersion != 2 {
		t.Fatalf("qrdb_dek_rotate(payments) = %+v, %v; want payments at version 2", st, err)
	}
	var def transport.TenantDEKStatusResponse
	if err := dekCall(t, ctx, handleDEKStatus(svc), map[string]any{}, &def); err != nil || def.KeyName != "" || def.CurrentVersion != 0 {
		t.Fatalf("default qrdb_dek_status after a named rotate = %+v, %v; want the unmade default keyring", def, err)
	}

	var enc transport.TenantDEKEncryptResponse
	if err := dekCall(t, ctx, handleDEKEncrypt(svc), map[string]any{"key_name": "payments", "plaintext": b64([]byte("card")), "aad": b64([]byte("a"))}, &enc); err != nil || enc.Version != 2 {
		t.Fatalf("named qrdb_dek_encrypt = %+v, %v; want version 2", enc, err)
	}
	var dec transport.TenantDEKDecryptResponse
	if err := dekCall(t, ctx, handleDEKDecrypt(svc), map[string]any{"key_name": "payments", "ciphertext": b64(enc.Ciphertext), "aad": b64([]byte("a"))}, &dec); err != nil ||
		string(dec.Plaintext) != "card" || dec.Version != 2 {
		t.Fatalf("named qrdb_dek_decrypt = %+v, %v; want card at version 2", dec, err)
	}

	for name, c := range map[string]struct {
		h    func(service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error)
		args map[string]any
		want wire.Code
	}{
		"default decrypt of a named ciphertext": {dekDecryptHandler, map[string]any{"ciphertext": b64(enc.Ciphertext), "aad": b64([]byte("a"))}, wire.CodeInvalidArgument},
		"unknown status":                        {dekStatusHandler, map[string]any{"key_name": "nope"}, wire.CodeNotFound},
		"unknown rotate":                        {dekRotateHandler, map[string]any{"key_name": "nope"}, wire.CodeNotFound},
		"unknown encrypt":                       {dekEncryptHandler, map[string]any{"key_name": "nope", "plaintext": b64([]byte("x"))}, wire.CodeNotFound},
		"unknown decrypt":                       {dekDecryptHandler, map[string]any{"key_name": "nope", "ciphertext": b64(enc.Ciphertext)}, wire.CodeNotFound},
		"invalid name":                          {dekStatusHandler, map[string]any{"key_name": "a/b"}, wire.CodeInvalidArgument},
		"cross tenant status":                   {dekStatusHandler, map[string]any{"tenant_id": "globex", "key_name": "payments"}, wire.CodePermissionDenied},
		"cross tenant encrypt":                  {dekEncryptHandler, map[string]any{"tenant_id": "globex", "key_name": "payments", "plaintext": b64([]byte("x"))}, wire.CodePermissionDenied},
	} {
		err := dekCall(t, ctx, c.h(svc), c.args, &transport.TenantDEKStatusResponse{})
		if code := ServiceErrorCode(err); code != c.want {
			t.Errorf("%s: code %v (err %v), want %v", name, code, err, c.want)
		}
	}

	// Each tool takes the optional key_name and keeps its permission.
	tools := map[string]bool{"qrdb_dek_status": true, "qrdb_dek_rotate": true, "qrdb_dek_encrypt": true, "qrdb_dek_decrypt": true}
	want := map[string]permission.Permission{
		"qrdb_dek_status": permission.DEKStatus, "qrdb_dek_rotate": permission.DEKRotate,
		"qrdb_dek_encrypt": permission.DEKEncrypt, "qrdb_dek_decrypt": permission.DEKDecrypt,
	}
	seen := 0
	for _, st := range dekTools(svc) {
		if !tools[st.Tool.Name] {
			continue
		}
		seen++
		if _, ok := st.Tool.InputSchema.Properties["key_name"]; !ok {
			t.Errorf("%s does not declare key_name", st.Tool.Name)
		}
		for _, r := range st.Tool.InputSchema.Required {
			if r == "key_name" {
				t.Errorf("%s requires key_name; it must stay optional", st.Tool.Name)
			}
		}
		if st.Perm != want[st.Tool.Name] {
			t.Errorf("%s permission = %q, want %q", st.Tool.Name, st.Perm, want[st.Tool.Name])
		}
	}
	if seen != len(tools) {
		t.Errorf("found %d of the %d keyring tools", seen, len(tools))
	}
}

func dekStatusHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKStatus(svc)
}

func dekRotateHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKRotate(svc)
}

func dekEncryptHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKEncrypt(svc)
}

func dekDecryptHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKDecrypt(svc)
}

func dekCreateKeyHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKCreateKey(svc)
}

func dekDisableKeyHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKDisableKey(svc)
}

func dekDestroyKeyHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKDestroyKey(svc)
}

func dekListKeysHandler(svc service.DEKServicer) func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return handleDEKListKeys(svc)
}
