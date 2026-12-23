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

package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// dekStores resolves one in-memory store per tenant.
type dekStores map[string]*kvstore.MemoryKVStore

func (d dekStores) Resolve(_ context.Context, tenantID string) (kvstore.KVStore, error) {
	s, ok := d[tenantID]
	if !ok {
		s = kvstore.NewMemoryKVStore()
		d[tenantID] = s
	}
	return s, nil
}

// newDEKServer is a REST server over the production keyring service.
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

func newDEKServer(t *testing.T) *Server {
	t.Helper()
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithDEKService(svc))
}

// dekDo serves one request as tenant acme through the router.
func dekDo(t *testing.T, s *Server, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req = req.WithContext(tenant.WithTenantID(req.Context(), "acme"))
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	return rec
}

func dekDecode(t *testing.T, rec *httptest.ResponseRecorder, out any) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	if err := json.NewDecoder(rec.Body).Decode(out); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

func TestHandleDEK_LifecycleThroughTheRouter(t *testing.T) {
	s := newDEKServer(t)
	aad := []byte("acme/db/password/v1")

	var enc transport.TenantDEKEncryptResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{Plaintext: []byte("s3cret"), AAD: aad}), &enc)
	if enc.Version != 1 {
		t.Fatalf("encrypt version = %d", enc.Version)
	}
	var st transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/rotate", transport.TenantDEKRequest{}), &st)
	if st.CurrentVersion != 2 || st.TenantID != "acme" {
		t.Fatalf("rotate = %+v", st)
	}
	var rw transport.TenantDEKRewrapResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/rewrap", transport.TenantDEKRewrapRequest{Ciphertext: enc.Ciphertext, AAD: aad}), &rw)
	if rw.FromVersion != 1 || rw.ToVersion != 2 {
		t.Fatalf("rewrap = %+v", rw)
	}
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/retire", transport.TenantDEKRetireRequest{Version: 1}), &st)
	if st.Versions[0].RetiredAt == nil {
		t.Fatalf("retire = %+v", st)
	}
	var dec transport.TenantDEKDecryptResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/decrypt", transport.TenantDEKDecryptRequest{Ciphertext: rw.Ciphertext, AAD: aad}), &dec)
	if !bytes.Equal(dec.Plaintext, []byte("s3cret")) {
		t.Fatalf("decrypt = %+v", dec)
	}
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?tenant_id=acme", nil), &st)
	if st.CurrentVersion != 2 || len(st.Versions) != 2 {
		t.Fatalf("status = %+v", st)
	}
}

// TestHandleDEK_RefusalsCarryTheirStatus pins the HTTP rendering of the
// shared classification.
func TestHandleDEK_RefusalsCarryTheirStatus(t *testing.T) {
	s := newDEKServer(t)
	var enc transport.TenantDEKEncryptResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{Plaintext: []byte("x"), AAD: []byte("a")}), &enc)

	cases := []struct {
		name, method, path string
		body               any
		want               int
	}{
		{"cross tenant", http.MethodGet, "/v1/dek/status?tenant_id=globex", nil, http.StatusForbidden},
		{"aad mismatch", http.MethodPost, "/v1/dek/decrypt", transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext, AAD: []byte("b")}, http.StatusBadRequest},
		{"retire current", http.MethodPost, "/v1/dek/retire", transport.TenantDEKRetireRequest{Version: 1}, http.StatusConflict},
		{"unknown version", http.MethodPost, "/v1/dek/retire", transport.TenantDEKRetireRequest{Version: 9}, http.StatusNotFound},
		{"malformed", http.MethodPost, "/v1/dek/rewrap", transport.TenantDEKRewrapRequest{Ciphertext: []byte("junk")}, http.StatusBadRequest},
	}
	for _, c := range cases {
		if rec := dekDo(t, s, c.method, c.path, c.body); rec.Code != c.want {
			t.Errorf("%s: status %d (%s), want %d", c.name, rec.Code, rec.Body.String(), c.want)
		}
	}
}

func TestHandleDEK_BadBodiesAre400(t *testing.T) {
	s := newDEKServer(t)
	for _, path := range []string{"/v1/dek/rotate", "/v1/dek/retire", "/v1/dek/encrypt", "/v1/dek/decrypt", "/v1/dek/rewrap"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{not json"))
		rec := httptest.NewRecorder()
		s.dispatch(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status %d, want 400", path, rec.Code)
		}
	}
}

// TestHandleDEK_RoutesAbsentWithoutTheService: a server built without the
// keyring does not serve the routes at all.
func TestHandleDEK_RoutesAbsentWithoutTheService(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	req := httptest.NewRequest(http.MethodGet, "/v1/dek/status", nil)
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	if rec.Code == http.StatusOK {
		t.Fatalf("status %d, want the route to be absent", rec.Code)
	}
}

func TestWriteDEKErrorFallsBackForForeignErrors(t *testing.T) {
	rec := httptest.NewRecorder()
	writeDEKError(rec, &dek.StoreError{TenantID: "acme", Op: "read", Err: context.DeadlineExceeded})
	if rec.Code < 500 {
		t.Fatalf("status %d, want a server error for an unclassified failure", rec.Code)
	}
}

// dekKeyFields are the only JSON fields a named-key response may carry:
// names, versions, times and the KEK reference -- none can carry a key.
var dekKeyFields = map[string]bool{
	"tenant_id": true, "name": true, "algorithm": true, "current_version": true, "created_at": true,
	"disabled_at": true, "destroyed_at": true, "provider_id": true, "key_ref": true,
}

// assertDEKKeyJSONFields fails when the raw JSON object has a field outside
// dekKeyFields.
func assertDEKKeyJSONFields(t *testing.T, raw json.RawMessage) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode key object: %v", err)
	}
	for f := range fields {
		if !dekKeyFields[f] {
			t.Errorf("named-key response field %q is not a name or metadata field", f)
		}
	}
}

func TestHandleDEKCreateKeyAndListKeys(t *testing.T) {
	s := newDEKServer(t)

	rec := dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"})
	raw := json.RawMessage(rec.Body.Bytes())
	var key transport.TenantDEKKey
	dekDecode(t, rec, &key)
	if key.Name != "payments" || key.TenantID != "acme" || key.CurrentVersion != 1 || key.CreatedAt.IsZero() ||
		key.ProviderID != keywrap.SoftwareProviderID || key.KeyRef == "" || key.DisabledAt != nil || key.DestroyedAt != nil {
		t.Fatalf("create = %+v, want acme/payments at version 1", key)
	}
	assertDEKKeyJSONFields(t, raw)
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{TenantID: "acme", KeyName: "audit"}), &key)

	rec = dekDo(t, s, http.MethodGet, "/v1/dek/keys?tenant_id=acme", nil)
	var envelope struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatal(err)
	}
	var list transport.TenantDEKListKeysResponse
	dekDecode(t, rec, &list)
	if len(list.Keys) != 2 || list.Keys[0].Name != "audit" || list.Keys[1].Name != "payments" {
		t.Fatalf("list = %+v, want [audit payments]", list)
	}
	for _, k := range envelope.Keys {
		assertDEKKeyJSONFields(t, k)
	}

	// Without a tenant_id the caller's own tenant is listed; a tenant with
	// no named key gets an empty list, not null.
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/keys", nil), &list)
	if len(list.Keys) != 2 {
		t.Fatalf("list of the caller's tenant = %+v", list)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/dek/keys", nil)
	req = req.WithContext(tenant.WithTenantID(req.Context(), "globex"))
	rec = httptest.NewRecorder()
	s.dispatch(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"keys":[]`) {
		t.Fatalf("globex list = %d %s, want an empty keys array", rec.Code, rec.Body.String())
	}

	// Each route declares its own permission, and Operator does not hold
	// dek:create (management, Admin only) but holds dek:list.
	for _, c := range []struct {
		method, path string
		want         permission.Permission
	}{
		{http.MethodPost, "/v1/dek/keys/create", permission.DEKCreate},
		{http.MethodGet, "/v1/dek/keys", permission.DEKList},
	} {
		if got, _, ok := s.routePerms.Lookup(c.method, c.path); !ok || got != c.want {
			t.Errorf("%s %s permission = %q (found %v), want %q", c.method, c.path, got, ok, c.want)
		}
	}
	if permission.HasRoleGrant(permission.RoleOperator, permission.DEKCreate) || !permission.HasRoleGrant(permission.RoleOperator, permission.DEKList) {
		t.Error("Operator must hold dek:list and not dek:create")
	}
}

func TestHandleDEKCreateKey_ErrorClasses(t *testing.T) {
	s := newDEKServer(t)
	var key transport.TenantDEKKey
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"}), &key)

	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithDEKService(plainSvc))

	cases := []struct {
		name   string
		srv    *Server
		method string
		path   string
		body   any
		want   int
	}{
		{"taken name", s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"}, http.StatusConflict},
		{"empty name", s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{}, http.StatusBadRequest},
		{"invalid name", s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "../x"}, http.StatusBadRequest},
		{"cross tenant create", s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{TenantID: "globex", KeyName: "x"}, http.StatusForbidden},
		{"cross tenant list", s, http.MethodGet, "/v1/dek/keys?tenant_id=globex", nil, http.StatusForbidden},
		{"unsupported create", plain, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "x"}, http.StatusNotImplemented},
		{"unsupported list", plain, http.MethodGet, "/v1/dek/keys", nil, http.StatusNotImplemented},
	}
	for _, c := range cases {
		if rec := dekDo(t, c.srv, c.method, c.path, c.body); rec.Code != c.want {
			t.Errorf("%s: status %d (%s), want %d", c.name, rec.Code, rec.Body.String(), c.want)
		}
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/dek/keys/create", strings.NewReader("{not json"))
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("malformed body: status %d, want 400", rec.Code)
	}
}
