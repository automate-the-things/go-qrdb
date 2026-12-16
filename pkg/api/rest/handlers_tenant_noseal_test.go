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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// noSealRESTServer is the REST surface of a node with the seal subsystem off
// (qrdbd --auth-enabled=false, no config): the seal-disabled tenant service
// and NO tenant onboarding, because such a node has no cluster CA to sign a
// first admin's certificate. It holds one tenant, "acme", created directly
// through pkg/tenant with a first admin bound.
func noSealRESTServer(t *testing.T) *Server {
	t.Helper()
	srv, _ := noSealRESTServerWith(t)
	return srv
}

// noSealRESTServerWith is noSealRESTServer with extra server options, and
// returns the tenant service too so a test reads its state directly.
func noSealRESTServerWith(t *testing.T, opts ...ServerOption) (*Server, tenant.TenantServicer) {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	opts = append([]ServerOption{WithTenantService(svc)}, opts...)
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", opts...), svc
}

func noSealCall(srv *Server, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.dispatch(rec, req)
	return rec
}

// A seal-off node serves no tenant create: every create path binds its first
// admin or creates nothing (row tenant-first-admin), and binding one needs
// the onboarding a seal-off node lacks. The answer is 501 for every
// isolation type, before the isolation type, the entitlements or the admin
// credential are read: an unknown isolation type, one no tenant is entitled
// to by default (volume, raft) and a create with no admin all answer 501, and
// no tenant comes to exist.
func TestNoSealNode_CreateTenant_NotImplementedNothingCreated(t *testing.T) {
	withAdmin := func(id, iso string) string {
		return `{"id":"` + id + `","name":"New","isolation_type":"` + iso +
			`","admin_username":"` + id + `-admin","admin_csr_pem":"-----BEGIN CERTIFICATE REQUEST-----"}`
	}
	cases := []struct{ name, id, body string }{
		{"prefix", "new-prefix", withAdmin("new-prefix", "prefix")},
		{"barrier", "new-barrier", withAdmin("new-barrier", "barrier")},
		{"volume unentitled", "new-volume", withAdmin("new-volume", "volume")},
		{"raft unentitled", "new-raft", withAdmin("new-raft", "raft")},
		{"unknown isolation", "new-unknown", withAdmin("new-unknown", "not-an-isolation")},
		{"no admin", "new-noadmin", `{"id":"new-noadmin","name":"New","isolation_type":"prefix"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := noSealRESTServer(t)

			rec := noSealCall(srv, http.MethodPost, "/v1/tenants", tc.body)
			assertStatus(t, rec, http.StatusNotImplemented)
			if !strings.Contains(rec.Body.String(), "tenant onboarding") {
				t.Fatalf("body = %s, want the tenant onboarding service named", rec.Body.String())
			}

			assertStatus(t, noSealCall(srv, http.MethodGet, "/v1/tenants/"+tc.id, ""), http.StatusNotFound)
		})
	}
}

// A seal-off node refuses an isolation change to barrier with 422 whether or
// not the tenant exists, and the refusal changes and creates nothing.
func TestNoSealNode_UpdateToBarrier_Unprocessable(t *testing.T) {
	srv := noSealRESTServer(t)

	rec := noSealCall(srv, http.MethodPut, "/v1/tenants/acme", `{"isolation_type":"barrier"}`)
	assertStatus(t, rec, http.StatusUnprocessableEntity)

	get := noSealCall(srv, http.MethodGet, "/v1/tenants/acme", "")
	assertStatus(t, get, http.StatusOK)
	var resp tenantResponse
	decodeJSON(t, get, &resp)
	if resp.IsolationType != "prefix" {
		t.Fatalf("isolation_type = %q after refused update, want prefix", resp.IsolationType)
	}

	rec = noSealCall(srv, http.MethodPut, "/v1/tenants/never-created", `{"isolation_type":"barrier"}`)
	assertStatus(t, rec, http.StatusUnprocessableEntity)
	assertStatus(t, noSealCall(srv, http.MethodGet, "/v1/tenants/never-created", ""), http.StatusNotFound)
}

// The 501 comes after the route's tenants:create authorization: on a seal-off
// node serving through its full middleware chain, a caller with no
// credential is refused with 401 and a caller the authorizer denies with 403;
// neither learns from a 501 that the node has no tenant onboarding, and no
// tenant is created. Only an authorized caller reaches the 501.
func TestNoSealNode_CreateTenant_AuthorizationBefore501(t *testing.T) {
	body := `{"id":"new-prefix","name":"New","isolation_type":"prefix","admin_username":"new-admin","admin_csr_pem":"-----BEGIN CERTIFICATE REQUEST-----"}`
	ops := &auth.Identity{Subject: "ops", TenantID: "acme"}
	cases := []struct {
		name       string
		authorizer auth.Authorizer
		caller     *auth.Identity
		want       int
	}{
		{"no credential", grantingAuthorizer{}, nil, http.StatusUnauthorized},
		{"denied", denyingAuthorizer{}, ops, http.StatusForbidden},
		{"authorized", grantingAuthorizer{}, ops, http.StatusNotImplemented},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := []authmw.Option{authmw.WithRoleResolver(authtest.BuiltInRoles(t))}
			if tc.caller != nil {
				opts = append(opts, authmw.WithAuthenticator(authtest.NewFixedAuthenticator(tc.caller)))
			}
			srv, svc := noSealRESTServerWith(t, WithAuthMiddleware(authmw.New(tc.authorizer, opts...)))

			rec := serve(srv, http.MethodPost, "/v1/tenants", body)
			assertStatus(t, rec, tc.want)
			if tc.want != http.StatusNotImplemented && strings.Contains(rec.Body.String(), "onboarding") {
				t.Fatalf("body = %s: a refused caller must not learn the node has no tenant onboarding", rec.Body.String())
			}
			if _, err := svc.GetTenant(context.Background(), "new-prefix"); err == nil {
				t.Fatal("tenant new-prefix exists after a refused create")
			}
		})
	}
}
