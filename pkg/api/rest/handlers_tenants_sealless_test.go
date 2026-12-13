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
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// seallessTenantServer is the REST surface of a node with the seal subsystem
// off: the seal-off tenant service, holding only the system tenant, and no
// tenant onboarding (a seal-less node has no cluster CA to enrol a first
// admin, so lifecycle builds none).
func seallessTenantServer(t *testing.T) (*Server, tenant.TenantServicer) {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	// The system tenant every node has; only an internal call may create it.
	if _, err := svc.CreateTenant(tenant.WithInternalCall(context.Background()), tenantid.System, "System", "", tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTenantService(svc)), svc
}

func seallessCall(srv *Server, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec
}

// TestHandleCreateTenant_SeallessNodeAnswers501 pins what the real-backend
// e2e specs assert on their seal-less daemon (go-qrdb#2108): every create
// answers 501, before any isolation or first-admin check, and creates
// nothing.
func TestHandleCreateTenant_SeallessNodeAnswers501(t *testing.T) {
	srv, svc := seallessTenantServer(t)
	for name, body := range map[string]string{
		"prefix, no admin":   `{"id":"acme","name":"Acme","isolation_type":"prefix"}`,
		"barrier, no admin":  `{"id":"acme","name":"Acme","isolation_type":"barrier"}`,
		"prefix, with admin": `{"id":"acme","name":"Acme","isolation_type":"prefix","admin_username":"acme-admin","admin_csr_pem":"x"}`,
	} {
		t.Run(name, func(t *testing.T) {
			assertStatus(t, seallessCall(srv, http.MethodPost, "/v1/tenants", body), http.StatusNotImplemented)
			assertStatus(t, seallessCall(srv, http.MethodGet, "/v1/tenants/acme", ""), http.StatusNotFound)
			if _, err := svc.GetTenant(context.Background(), "acme"); err == nil {
				t.Fatal("a refused create left tenant acme behind")
			}
		})
	}
}

// TestHandleUpdateTenant_SeallessBarrierChangeAnswers422 pins the seal-less
// node's isolation refusal the e2e specs assert on the one tenant such a node
// has: a change to barrier isolation is 422
// (tenant.ErrBarrierIsolationUnavailable) and the tenant stays prefix.
func TestHandleUpdateTenant_SeallessBarrierChangeAnswers422(t *testing.T) {
	srv, _ := seallessTenantServer(t)
	path := "/v1/tenants/" + tenantid.System

	assertStatus(t, seallessCall(srv, http.MethodPut, path, `{"isolation_type":"barrier"}`), http.StatusUnprocessableEntity)

	rec := seallessCall(srv, http.MethodGet, path, "")
	assertStatus(t, rec, http.StatusOK)
	var got tenantResponse
	decodeJSON(t, rec, &got)
	if got.IsolationType != tenant.IsolationPrefix {
		t.Fatalf("isolation_type = %q after a refused change; want %q", got.IsolationType, tenant.IsolationPrefix)
	}
}
