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
)

// noSealRESTServer is the REST surface of a node with the seal subsystem off
// (qrdbd --auth-enabled=false, no config): the seal-disabled tenant service
// and NO tenant onboarding, because such a node has no cluster CA to sign a
// first admin's certificate. It holds one tenant, "acme", created directly
// through pkg/tenant with a first admin bound.
func noSealRESTServer(t *testing.T) *Server {
	t.Helper()
	svc, err := tenant.NewKVTenantService(kvstore.NewMemoryKVStore(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", tenant.IsolationPrefix, tenanttest.FirstAdmin()); err != nil {
		t.Fatal(err)
	}
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", WithTenantService(svc))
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
// isolation type, known or not, with or without an admin, before the
// isolation, admin or entitlement checks onboarding runs, and no tenant
// comes to exist.
func TestNoSealNode_CreateTenant_NotImplementedNothingCreated(t *testing.T) {
	withAdmin := func(id, iso string) string {
		return `{"id":"` + id + `","name":"New","isolation_type":"` + iso +
			`","admin_username":"` + id + `-admin","admin_csr_pem":"-----BEGIN CERTIFICATE REQUEST-----"}`
	}
	cases := []struct {
		name, id, body string
	}{
		{"prefix", "new-prefix", withAdmin("new-prefix", "prefix")},
		{"barrier", "new-barrier", withAdmin("new-barrier", "barrier")},
		// volume and raft need a tier entitlement and a volume pool, which
		// onboarding checks; the 501 comes before either is looked at.
		{"volume", "new-volume", withAdmin("new-volume", "volume")},
		{"raft", "new-raft", withAdmin("new-raft", "raft")},
		// An isolation type no node accepts: still 501, not 400, because
		// the request is never validated.
		{"unknown isolation", "new-bogus", withAdmin("new-bogus", "bogus")},
		// No first admin at all: onboarding would refuse it with 400; this
		// node refuses it with the same 501 as any other create.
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
