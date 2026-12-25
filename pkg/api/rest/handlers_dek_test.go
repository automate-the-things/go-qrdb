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
	"sort"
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

// disabledDEKKey creates "payments" for acme, seals under it and disables it
// through the route, returning a ciphertext sealed before.
func disabledDEKKey(t *testing.T, s *Server) []byte {
	t.Helper()
	name := transport.TenantDEKKeyRequest{KeyName: "payments"}
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", name), &transport.TenantDEKKey{})
	var enc transport.TenantDEKEncryptResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card")}), &enc)
	var st transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/disable", name), &st)
	if st.TenantID != "acme" || st.KeyName != "payments" || st.DisabledAt == nil || st.DestroyedAt != nil {
		t.Fatalf("disable = %+v, want acme/payments disabled and not destroyed", st)
	}
	return enc.Ciphertext
}

func TestHandleDEKDisableKey_EncryptAndDecryptAre409(t *testing.T) {
	s := newDEKServer(t)
	ct := disabledDEKKey(t, s)
	for path, body := range map[string]any{
		"/v1/dek/encrypt": transport.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("x")},
		"/v1/dek/decrypt": transport.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: ct},
	} {
		if rec := dekDo(t, s, http.MethodPost, path, body); rec.Code != http.StatusConflict {
			t.Errorf("%s under a disabled key: status %d (%s), want 409", path, rec.Code, rec.Body.String())
		}
	}
	// The default keyring is not the named key.
	if rec := dekDo(t, s, http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{Plaintext: []byte("x")}); rec.Code != http.StatusOK {
		t.Errorf("default encrypt after disabling payments: status %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestHandleDEKDestroyKey_StatusShowsTheTombstone(t *testing.T) {
	s := newDEKServer(t)
	ct := disabledDEKKey(t, s)
	var before, reply, read transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?key_name=payments", nil), &before)
	if len(before.Versions) != 1 || before.Versions[0].ProviderID == "" || before.Versions[0].KeyRef == "" {
		t.Fatalf("status before destroy = %+v, want one version naming its provider and key ref", before)
	}

	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/destroy", transport.TenantDEKKeyRequest{KeyName: "payments"}), &reply)
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?key_name=payments", nil), &read)
	for from, st := range map[string]transport.TenantDEKStatusResponse{"destroy": reply, "status": read} {
		if st.KeyName != "payments" || st.DestroyedAt == nil || len(st.Versions) != 1 {
			t.Fatalf("%s reply = %+v, want the payments tombstone", from, st)
		}
		for _, v := range st.Versions {
			if v.ProviderID != "" || v.KeyRef != "" {
				t.Errorf("%s reply: destroyed version %d names provider %q, key ref %q", from, v.Version, v.ProviderID, v.KeyRef)
			}
		}
	}
	for path, body := range map[string]any{
		"/v1/dek/decrypt":      transport.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: ct},
		"/v1/dek/keys/disable": transport.TenantDEKKeyRequest{KeyName: "payments"},
	} {
		if rec := dekDo(t, s, http.MethodPost, path, body); rec.Code != http.StatusConflict {
			t.Errorf("%s of a destroyed key: status %d (%s), want 409", path, rec.Code, rec.Body.String())
		}
	}
}

// TestHandleDEKDisableKeyAndDestroyKey_ErrorClasses checks the refusals of
// both routes, that they change nothing, and that each route carries its own
// Admin-only permission.
func TestHandleDEKDisableKeyAndDestroyKey_ErrorClasses(t *testing.T) {
	s := newDEKServer(t)
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"}), &transport.TenantDEKKey{})
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithDEKService(plainSvc))

	for path, perm := range map[string]permission.Permission{
		"/v1/dek/keys/disable": permission.DEKDisable,
		"/v1/dek/keys/destroy": permission.DEKDestroy,
	} {
		for name, c := range map[string]struct {
			srv  *Server
			body transport.TenantDEKKeyRequest
			want int
		}{
			"unknown name": {s, transport.TenantDEKKeyRequest{KeyName: "nope"}, http.StatusNotFound},
			"empty name":   {s, transport.TenantDEKKeyRequest{}, http.StatusBadRequest},
			"invalid name": {s, transport.TenantDEKKeyRequest{KeyName: "../x"}, http.StatusBadRequest},
			"cross tenant": {s, transport.TenantDEKKeyRequest{TenantID: "globex", KeyName: "payments"}, http.StatusForbidden},
			"unsupported":  {plain, transport.TenantDEKKeyRequest{KeyName: "x"}, http.StatusNotImplemented},
		} {
			if rec := dekDo(t, c.srv, http.MethodPost, path, c.body); rec.Code != c.want {
				t.Errorf("%s %s: status %d (%s), want %d", path, name, rec.Code, rec.Body.String(), c.want)
			}
		}
		// Another tenant's caller cannot reach acme's key, by naming acme or not.
		for body, want := range map[string]int{
			`{"tenant_id":"acme","key_name":"payments"}`: http.StatusForbidden,
			`{"key_name":"payments"}`:                    http.StatusNotFound,
			"{not json":                                  http.StatusBadRequest,
		} {
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			req = req.WithContext(tenant.WithTenantID(req.Context(), "globex"))
			rec := httptest.NewRecorder()
			s.dispatch(rec, req)
			if rec.Code != want {
				t.Errorf("%s as globex with %s: status %d (%s), want %d", path, body, rec.Code, rec.Body.String(), want)
			}
		}
		if got, _, ok := s.routePerms.Lookup(http.MethodPost, path); !ok || got != perm {
			t.Errorf("%s permission = %q (found %v), want %q", path, got, ok, perm)
		}
		if permission.HasRoleGrant(permission.RoleOperator, perm) || !permission.HasRoleGrant(permission.RoleAdmin, perm) {
			t.Errorf("%s must be held by Admin and not Operator", perm)
		}
	}
	var st transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?key_name=payments", nil), &st)
	if st.DisabledAt != nil || st.DestroyedAt != nil {
		t.Fatalf("status after refused calls = %+v, want an enabled key", st)
	}
}

// racingKeyWrapProvider runs race once, inside the next Wrap: between the
// keyring's read of the record and its write.
type racingKeyWrapProvider struct {
	fakeDEKKeyWrapProvider
	race func()
}

func (p *racingKeyWrapProvider) Wrap(ctx context.Context, keyRef string, key []byte) ([]byte, error) {
	if race := p.race; race != nil {
		p.race = nil
		race()
	}
	return p.fakeDEKKeyWrapProvider.Wrap(ctx, keyRef, key)
}

// TestHandleDEKRewrapKey_LostGuardIs409 changes the record while a rewrap is
// under way: the route answers 409 and leaves the other change in place, and
// the same call then succeeds.
func TestHandleDEKRewrapKey_LostGuardIs409(t *testing.T) {
	kek := &racingKeyWrapProvider{}
	reg := keywrap.NewRegistry()
	if err := reg.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return kek, nil }); err != nil {
		t.Fatal(err)
	}
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(reg))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := service.NewDEKService(keyring)
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithDEKService(svc))
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"}), &transport.TenantDEKKey{})

	kek.race = func() {
		if _, err := keyring.RotateKey(context.Background(), "acme", "payments"); err != nil {
			t.Errorf("racing rotate: %v", err)
		}
	}
	body := transport.TenantDEKRewrapKeyRequest{KeyName: "payments", Version: 1}
	if rec := dekDo(t, s, http.MethodPost, "/v1/dek/rewrap-key", body); rec.Code != http.StatusConflict {
		t.Fatalf("rewrap of a record that changed: status %d (%s), want 409", rec.Code, rec.Body.String())
	}
	var st transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?key_name=payments", nil), &st)
	if st.CurrentVersion != 2 || len(st.Versions) != 2 {
		t.Fatalf("status after the lost rewrap = %+v, want the racing rotate's two versions", st)
	}
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/rewrap-key", body), &st)
	if st.TenantID != "acme" || st.KeyName != "payments" || st.CurrentVersion != 2 {
		t.Fatalf("second rewrap = %+v, want acme/payments still at version 2", st)
	}
}

// TestHandleDEKRewrapKey_ErrorClasses checks the route's other refusals and
// that it carries its own Admin-only permission.
func TestHandleDEKRewrapKey_ErrorClasses(t *testing.T) {
	s := newDEKServer(t)
	for _, name := range []string{"payments", "gone"} {
		dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: name}), &transport.TenantDEKKey{})
	}
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/destroy", transport.TenantDEKKeyRequest{KeyName: "gone"}), &transport.TenantDEKStatusResponse{})
	keyring, err := dek.NewKeyring(dekStores{}, dek.WithKeyWrapRegistry(testDEKKeyWrapRegistry()))
	if err != nil {
		t.Fatal(err)
	}
	plainSvc, err := service.NewDEKService(struct{ dek.Provider }{keyring})
	if err != nil {
		t.Fatal(err)
	}
	plain := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithDEKService(plainSvc))
	const path = "/v1/dek/rewrap-key"
	for name, c := range map[string]struct {
		srv  *Server
		body any
		want int
	}{
		"unknown name":    {s, transport.TenantDEKRewrapKeyRequest{KeyName: "nope", Version: 1}, http.StatusNotFound},
		"unknown version": {s, transport.TenantDEKRewrapKeyRequest{KeyName: "payments", Version: 9}, http.StatusNotFound},
		"no version":      {s, transport.TenantDEKRewrapKeyRequest{KeyName: "payments"}, http.StatusBadRequest},
		"not an object":   {s, "payments", http.StatusBadRequest},
		"cross tenant":    {s, transport.TenantDEKRewrapKeyRequest{TenantID: "globex", Version: 1}, http.StatusForbidden},
		"destroyed key":   {s, transport.TenantDEKRewrapKeyRequest{KeyName: "gone", Version: 1}, http.StatusConflict},
		"unsupported":     {plain, transport.TenantDEKRewrapKeyRequest{Version: 1}, http.StatusNotImplemented},
	} {
		if rec := dekDo(t, c.srv, http.MethodPost, path, c.body); rec.Code != c.want {
			t.Errorf("%s: status %d (%s), want %d", name, rec.Code, rec.Body.String(), c.want)
		}
	}
	if got, _, ok := s.routePerms.Lookup(http.MethodPost, path); !ok || got != permission.DEKRewrapKey {
		t.Errorf("%s permission = %q (found %v), want %q", path, got, ok, permission.DEKRewrapKey)
	}
}

// TestHandleDEK_StatusRotateEncryptDecryptByKeyName drives the four existing
// keyring routes with key_name set -- the status route as a query parameter,
// the others in the body -- and checks each acts on that named key only, and
// that the refusals keep their statuses.
func TestHandleDEK_StatusRotateEncryptDecryptByKeyName(t *testing.T) {
	s := newDEKServer(t)
	var key transport.TenantDEKKey
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"}), &key)

	var st transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?key_name=payments", nil), &st)
	if st.KeyName != "payments" || st.TenantID != "acme" || st.CurrentVersion != 1 || len(st.Versions) != 1 ||
		st.DisabledAt != nil || st.DestroyedAt != nil {
		t.Fatalf("status(payments) = %+v, want acme/payments at version 1", st)
	}
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/rotate", transport.TenantDEKRequest{KeyName: "payments"}), &st)
	if st.KeyName != "payments" || st.CurrentVersion != 2 {
		t.Fatalf("rotate(payments) = %+v, want payments at version 2", st)
	}
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status?tenant_id=acme&key_name=payments", nil), &st)
	if st.KeyName != "payments" || st.CurrentVersion != 2 {
		t.Fatalf("status(acme, payments) = %+v, want payments at version 2", st)
	}
	var def transport.TenantDEKStatusResponse
	dekDecode(t, dekDo(t, s, http.MethodGet, "/v1/dek/status", nil), &def)
	if def.KeyName != "" || def.CurrentVersion != 0 {
		t.Fatalf("default status after a named rotate = %+v, want the unmade default keyring", def)
	}

	var enc transport.TenantDEKEncryptResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{KeyName: "payments", Plaintext: []byte("card"), AAD: []byte("a")}), &enc)
	if enc.Version != 2 {
		t.Fatalf("named encrypt version = %d, want 2", enc.Version)
	}
	var dec transport.TenantDEKDecryptResponse
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/decrypt", transport.TenantDEKDecryptRequest{KeyName: "payments", Ciphertext: enc.Ciphertext, AAD: []byte("a")}), &dec)
	if !bytes.Equal(dec.Plaintext, []byte("card")) || dec.Version != 2 {
		t.Fatalf("named decrypt = %+v, want card at version 2", dec)
	}

	cases := []struct {
		name, method, path string
		body               any
		want               int
	}{
		{"default decrypt of a named ciphertext", http.MethodPost, "/v1/dek/decrypt", transport.TenantDEKDecryptRequest{Ciphertext: enc.Ciphertext, AAD: []byte("a")}, http.StatusBadRequest},
		{"unknown status", http.MethodGet, "/v1/dek/status?key_name=nope", nil, http.StatusNotFound},
		{"unknown rotate", http.MethodPost, "/v1/dek/rotate", transport.TenantDEKRequest{KeyName: "nope"}, http.StatusNotFound},
		{"unknown encrypt", http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{KeyName: "nope", Plaintext: []byte("x")}, http.StatusNotFound},
		{"unknown decrypt", http.MethodPost, "/v1/dek/decrypt", transport.TenantDEKDecryptRequest{KeyName: "nope", Ciphertext: enc.Ciphertext}, http.StatusNotFound},
		{"invalid name", http.MethodGet, "/v1/dek/status?key_name=a%2Fb", nil, http.StatusBadRequest},
		{"cross tenant status", http.MethodGet, "/v1/dek/status?tenant_id=globex&key_name=payments", nil, http.StatusForbidden},
		{"cross tenant encrypt", http.MethodPost, "/v1/dek/encrypt", transport.TenantDEKEncryptRequest{TenantID: "globex", KeyName: "payments", Plaintext: []byte("x")}, http.StatusForbidden},
	}
	for _, c := range cases {
		if rec := dekDo(t, s, c.method, c.path, c.body); rec.Code != c.want {
			t.Errorf("%s: status %d (%s), want %d", c.name, rec.Code, rec.Body.String(), c.want)
		}
	}

	// Another tenant's name is not the caller's: globex holds no payments.
	req := httptest.NewRequest(http.MethodGet, "/v1/dek/status?key_name=payments", nil)
	req = req.WithContext(tenant.WithTenantID(req.Context(), "globex"))
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("globex status(payments) = %d %s, want 404", rec.Code, rec.Body.String())
	}

	// A key name does not change which permission a route needs.
	for _, c := range []struct {
		method, path string
		want         permission.Permission
	}{
		{http.MethodGet, "/v1/dek/status", permission.DEKStatus},
		{http.MethodPost, "/v1/dek/rotate", permission.DEKRotate},
		{http.MethodPost, "/v1/dek/encrypt", permission.DEKEncrypt},
		{http.MethodPost, "/v1/dek/decrypt", permission.DEKDecrypt},
	} {
		if got, _, ok := s.routePerms.Lookup(c.method, c.path); !ok || got != c.want {
			t.Errorf("%s %s permission = %q (found %v), want %q", c.method, c.path, got, ok, c.want)
		}
	}
}

// TestHandleDEKStatus_DefaultKeyringResponseIsUnchanged pins the JSON the
// status and rotate routes return for the default keyring, the shape the
// qrdb-console Tenant keys page (#1899) reads: exactly tenant_id, algorithm,
// current_version and versions, with no key_name, disabled_at or
// destroyed_at, before the keyring exists and after, and while named keys
// exist beside it. A named key's status carries key_name.
func TestHandleDEKStatus_DefaultKeyringResponseIsUnchanged(t *testing.T) {
	s := newDEKServer(t)
	want := []string{"algorithm", "current_version", "tenant_id", "versions"}
	assertFields := func(label string, rec *httptest.ResponseRecorder, want []string) {
		t.Helper()
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d (%s)", label, rec.Code, rec.Body.String())
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &fields); err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(fields))
		for f := range fields {
			got = append(got, f)
		}
		sort.Strings(got)
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("%s JSON fields = %v, want %v (%s)", label, got, want, rec.Body.String())
		}
	}

	assertFields("status before the keyring exists", dekDo(t, s, http.MethodGet, "/v1/dek/status", nil), want)
	assertFields("rotate", dekDo(t, s, http.MethodPost, "/v1/dek/rotate", transport.TenantDEKRequest{}), want)
	dekDecode(t, dekDo(t, s, http.MethodPost, "/v1/dek/keys/create", transport.TenantDEKKeyRequest{KeyName: "payments"}), &transport.TenantDEKKey{})
	assertFields("status with a named key beside it", dekDo(t, s, http.MethodGet, "/v1/dek/status", nil), want)
	assertFields("status naming the tenant", dekDo(t, s, http.MethodGet, "/v1/dek/status?tenant_id=acme", nil), want)

	assertFields("named status", dekDo(t, s, http.MethodGet, "/v1/dek/status?key_name=payments", nil),
		[]string{"algorithm", "current_version", "key_name", "tenant_id", "versions"})
}
