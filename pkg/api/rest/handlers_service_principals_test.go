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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal/principaltest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// stubServicePrincipals is a store that is present but never called; it lets a
// server register the /service-principals routes.
type stubServicePrincipals struct{ serviceprincipal.Store }

func newPrincipalServer(t *testing.T) *Server {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(restPolicyStores{
		"acme":   kvstore.NewMemoryKVStore(),
		"globex": kvstore.NewMemoryKVStore(),
	}, serviceprincipal.WithSecretStore(principaltest.NewSecrets()))
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithServicePrincipals(store))
}

// principalDo sends a request as tenantID through the router.
func principalDo(t *testing.T, s *Server, tenantID, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req = req.WithContext(tenant.WithTenantID(req.Context(), tenantID))
	rec := httptest.NewRecorder()
	s.dispatch(rec, req)
	return rec
}

func decodePrincipal(t *testing.T, rec *httptest.ResponseRecorder, want int) serviceprincipal.ServicePrincipal {
	t.Helper()
	var p serviceprincipal.ServicePrincipal
	if rec.Code != want {
		t.Fatalf("status %d %s, want %d", rec.Code, rec.Body, want)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("decode %s: %v", rec.Body, err)
	}
	return p
}

// TestServicePrincipalRoutes_Lifecycle drives the five verbs through the
// router.
func TestServicePrincipalRoutes_Lifecycle(t *testing.T) {
	s := newPrincipalServer(t)
	created := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, "/service-principals", `{"name":"billing"}`), http.StatusCreated)
	if created.ID == "" || created.TenantID != "acme" || created.Kind != "svc" || created.Name != "billing" || !created.Active() {
		t.Fatalf("created = %+v", created)
	}
	path := "/service-principals/" + created.ID
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, path, ""), http.StatusOK); !reflect.DeepEqual(got, created) {
		t.Fatalf("get = %+v, want %+v", got, created)
	}
	rec := principalDo(t, s, "acme", http.MethodGet, "/service-principals/list?page=1&pageSize=10", "")
	var list serviceprincipal.ListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil || rec.Code != http.StatusOK || len(list.ServicePrincipals) != 1 || list.Total != 1 {
		t.Fatalf("list: %d %s (%v)", rec.Code, rec.Body, err)
	}
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, path+"/disable", ""), http.StatusOK); got.State != serviceprincipal.StateDisabled {
		t.Fatalf("disabled = %+v", got)
	}
	if rec := principalDo(t, s, "acme", http.MethodDelete, path, ""); rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body)
	}
	if rec := principalDo(t, s, "acme", http.MethodGet, path, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get after delete: %d %s", rec.Code, rec.Body)
	}
}

const principalCertificateBody = `{"name":"billing-1","issuer":"` + principaltest.Issuer + `"}`

// TestServicePrincipalRoutes_Credentials binds a certificate, creates a client
// credential, and removes both. The secret is in the answer that made it, which
// no cache may keep, and in no other.
func TestServicePrincipalRoutes_Credentials(t *testing.T) {
	s := newPrincipalServer(t)
	created := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, "/service-principals", `{"name":"billing"}`), http.StatusCreated)
	other := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, "/service-principals", `{"name":"audit"}`), http.StatusCreated)
	path := "/service-principals/" + created.ID
	// The path names the record, whatever the body says.
	body := strings.Replace(principalCertificateBody, "{", `{"id":"`+other.ID+`",`, 1)
	bound := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, path+"/certificates", body), http.StatusCreated)
	if bound.ID != created.ID || len(bound.Credentials) != 1 || bound.Credentials[0].Name != "billing-1" || bound.Credentials[0].Issuer != principaltest.Issuer {
		t.Fatalf("bound = %+v", bound)
	}
	rec := principalDo(t, s, "acme", http.MethodPost, path+"/client-credentials", "")
	var made serviceprincipal.ClientCredential
	if err := json.Unmarshal(rec.Body.Bytes(), &made); err != nil || rec.Code != http.StatusCreated || made.Secret == "" || made.ClientID == "" {
		t.Fatalf("client credential: status %d, %v, want a client id and a secret", rec.Code, err)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	for _, p := range []string{path, "/service-principals/list"} {
		if rec := principalDo(t, s, "acme", http.MethodGet, p, ""); rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), made.Secret) {
			t.Errorf("GET %s: %d, carries the secret: %t", p, rec.Code, strings.Contains(rec.Body.String(), made.Secret))
		}
	}
	got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, path, ""), http.StatusOK)
	if len(got.Credentials) != 2 {
		t.Fatalf("record = %+v, want two credentials", got)
	}
	for _, c := range got.Credentials {
		if rec := principalDo(t, s, "acme", http.MethodDelete, path+"/credentials/"+c.ID, ""); rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
			t.Fatalf("unbind %s: %d %s", c.Kind, rec.Code, rec.Body)
		}
	}
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, path, ""), http.StatusOK); len(got.Credentials) != 0 {
		t.Fatalf("after the unbinds = %+v", got)
	}
}

// TestServicePrincipalRoutes_CredentialRefusals pins the status of each refused
// credential route, another tenant's caller included.
func TestServicePrincipalRoutes_CredentialRefusals(t *testing.T) {
	s := newPrincipalServer(t)
	created := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, "/service-principals", `{"name":"billing"}`), http.StatusCreated)
	second := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, "/service-principals", `{"name":"audit"}`), http.StatusCreated)
	mine := "/service-principals/" + created.ID
	bound := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, mine+"/certificates", principalCertificateBody), http.StatusCreated)
	const missing = "00000000-0000-4000-8000-000000000000"
	for _, tc := range []struct {
		name, tenant, method, path, body string
		want                             int
	}{
		{"bind taken", "acme", http.MethodPost, "/service-principals/" + second.ID + "/certificates", principalCertificateBody, http.StatusConflict},
		{"bind undecodable", "acme", http.MethodPost, mine + "/certificates", `{`, http.StatusBadRequest},
		{"bind unnamed", "acme", http.MethodPost, mine + "/certificates", `{}`, http.StatusBadRequest},
		{"bind missing", "acme", http.MethodPost, "/service-principals/" + missing + "/certificates", principalCertificateBody, http.StatusNotFound},
		{"client credential missing", "acme", http.MethodPost, "/service-principals/" + missing + "/client-credentials", "", http.StatusNotFound},
		{"unbind missing", "acme", http.MethodDelete, mine + "/credentials/" + missing, "", http.StatusNotFound},
		{"bind from another tenant", "globex", http.MethodPost, mine + "/certificates", principalCertificateBody, http.StatusNotFound},
		{"client credential from another tenant", "globex", http.MethodPost, mine + "/client-credentials", "", http.StatusNotFound},
		{"unbind from another tenant", "globex", http.MethodDelete, mine + "/credentials/" + bound.Credentials[0].ID, "", http.StatusNotFound},
	} {
		if rec := principalDo(t, s, tc.tenant, tc.method, tc.path, tc.body); rec.Code != tc.want {
			t.Errorf("%s: %d %s, want %d", tc.name, rec.Code, rec.Body, tc.want)
		}
	}
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, mine, ""), http.StatusOK); !reflect.DeepEqual(got, bound) {
		t.Fatalf("after the refusals = %+v, want %+v", got, bound)
	}
}

// TestServicePrincipalRoutes_Refusals pins the status of every refusal,
// another tenant's caller included, and that none of them changes the record.
func TestServicePrincipalRoutes_Refusals(t *testing.T) {
	s := newPrincipalServer(t)
	created := decodePrincipal(t, principalDo(t, s, "acme", http.MethodPost, "/service-principals", `{"name":"billing"}`), http.StatusCreated)
	mine := "/service-principals/" + created.ID
	const missing = "/service-principals/00000000-0000-4000-8000-000000000000"
	for _, tc := range []struct {
		name, tenant, method, path, body string
		want                             int
	}{
		{"create taken", "acme", http.MethodPost, "/service-principals", `{"name":"billing"}`, http.StatusConflict},
		{"create undecodable", "acme", http.MethodPost, "/service-principals", `{`, http.StatusBadRequest},
		{"create unnamed", "acme", http.MethodPost, "/service-principals", `{}`, http.StatusBadRequest},
		{"list bad page", "acme", http.MethodGet, "/service-principals/list?page=x", "", http.StatusBadRequest},
		{"list bad page size", "acme", http.MethodGet, "/service-principals/list?pageSize=x", "", http.StatusBadRequest},
		{"get missing", "acme", http.MethodGet, missing, "", http.StatusNotFound},
		{"disable missing", "acme", http.MethodPost, missing + "/disable", "", http.StatusNotFound},
		{"delete missing", "acme", http.MethodDelete, missing, "", http.StatusNotFound},
		{"create in another tenant", "globex", http.MethodPost, "/service-principals", `{"tenantId":"acme","name":"x"}`, http.StatusForbidden},
		{"list another tenant", "globex", http.MethodGet, "/service-principals/list?tenantID=acme", "", http.StatusForbidden},
		{"get from another tenant", "globex", http.MethodGet, mine, "", http.StatusNotFound},
		{"disable from another tenant", "globex", http.MethodPost, mine + "/disable", "", http.StatusNotFound},
		{"delete from another tenant", "globex", http.MethodDelete, mine, "", http.StatusNotFound},
	} {
		if rec := principalDo(t, s, tc.tenant, tc.method, tc.path, tc.body); rec.Code != tc.want {
			t.Errorf("%s: %d %s, want %d", tc.name, rec.Code, rec.Body, tc.want)
		}
	}
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, mine, ""), http.StatusOK); !reflect.DeepEqual(got, created) {
		t.Fatalf("after the refusals = %+v, want %+v", got, created)
	}
}

// TestServicePrincipalRoutes_AbsentWithoutTheStore pins that a server built
// without the store registers no service principal route.
func TestServicePrincipalRoutes_AbsentWithoutTheStore(t *testing.T) {
	s := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0")
	for _, r := range [][2]string{
		{http.MethodPost, "/service-principals"}, {http.MethodGet, "/service-principals/list"},
		{http.MethodGet, "/service-principals/x"}, {http.MethodPost, "/service-principals/x/disable"},
		{http.MethodDelete, "/service-principals/x"}, {http.MethodPost, "/service-principals/x/certificates"},
		{http.MethodPost, "/service-principals/x/client-credentials"}, {http.MethodDelete, "/service-principals/x/credentials/y"},
	} {
		if rec := principalDo(t, s, "acme", r[0], r[1], "{}"); rec.Code != http.StatusNotFound {
			t.Errorf("%s %s without a store: %d, want 404", r[0], r[1], rec.Code)
		}
	}
}

// statusError is a refused request.
type statusError int

func (e statusError) Error() string { return http.StatusText(int(e)) }

// TestManagedServicePrincipalRoutes runs the contract of a managed principal
// through the router.
func TestManagedServicePrincipalRoutes(t *testing.T) {
	s := newPrincipalServer(t)
	s.roleSvc = authtest.BuiltInRoles(t, "acme")
	call := func(ctx context.Context, method, path string, body any) (*serviceprincipal.ServicePrincipal, error) {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		s.dispatch(rec, httptest.NewRequest(method, path, strings.NewReader(string(raw))).WithContext(ctx))
		if rec.Code >= http.StatusBadRequest {
			return nil, statusError(rec.Code)
		}
		var p serviceprincipal.ServicePrincipal
		if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
			t.Fatalf("decode %s: %v", rec.Body, err)
		}
		return &p, nil
	}
	is := func(want int) func(error) bool {
		return func(err error) bool { return errors.Is(err, statusError(want)) }
	}
	principaltest.CheckManaged(t, principaltest.ManagedVerbs{
		Create: func(ctx context.Context, req *serviceprincipal.CreateRequest) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, http.MethodPost, "/service-principals", req)
		},
		Bind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, http.MethodPut, "/service-principals/"+id+"/roles/"+roleID, nil)
		},
		Unbind: func(ctx context.Context, id, roleID string) (*serviceprincipal.ServicePrincipal, error) {
			return call(ctx, http.MethodDelete, "/service-principals/"+id+"/roles/"+roleID, nil)
		},
		Denied: is(http.StatusForbidden), NotFound: is(http.StatusNotFound), Invalid: is(http.StatusBadRequest),
	}, "acme", "globex", role.SystemRoleID("acme", role.RoleNameUser))
}
