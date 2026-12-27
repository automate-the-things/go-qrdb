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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// stubServicePrincipals is a store that is present but never called; it lets a
// server register the /service-principals routes.
type stubServicePrincipals struct{ serviceprincipal.Store }

func newPrincipalServer(t *testing.T) *Server {
	t.Helper()
	store, err := serviceprincipal.NewRoutingStore(restPolicyStores{
		"acme":   kvstoretest.NewGuardedMemoryStore(),
		"globex": kvstoretest.NewGuardedMemoryStore(),
	})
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
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, path, ""), http.StatusOK); got != created {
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
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, path, ""), http.StatusOK); !got.Deleted() || got.Name != "billing" {
		t.Fatalf("get after delete = %+v, want the deleted one's name", got)
	}
	if rec := principalDo(t, s, "globex", http.MethodGet, path, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get of another tenant's deleted one: %d %s", rec.Code, rec.Body)
	}
	if rec := principalDo(t, s, "acme", http.MethodDelete, path, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("second delete: %d %s", rec.Code, rec.Body)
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
	if got := decodePrincipal(t, principalDo(t, s, "acme", http.MethodGet, mine, ""), http.StatusOK); got != created {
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
		{http.MethodDelete, "/service-principals/x"},
	} {
		if rec := principalDo(t, s, "acme", r[0], r[1], "{}"); rec.Code != http.StatusNotFound {
			t.Errorf("%s %s without a store: %d, want 404", r[0], r[1], rec.Code)
		}
	}
}
