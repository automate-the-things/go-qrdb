// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/publicverbs"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// newRegistrationServer is the full REST chain -- real RBAC, an
// authenticator that refuses everyone -- with reg as its registration
// service (none when reg is nil).
func newRegistrationServer(reg service.RegistrationServicer) *Server {
	roles := &mockRoleService{}
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(refusingAuthenticator{}))
	opts := []ServerOption{WithRoleService(roles), WithAuthMiddleware(mw)}
	if reg != nil {
		opts = append(opts, WithRegistration(reg))
	}
	return NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), "127.0.0.1:0", opts...)
}

// registerOverREST posts a Register for username in tenantID with a fresh
// CSR and returns the recorded response.
func registerOverREST(t *testing.T, srv *Server, tenantID, username string) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(registerRequest{TenantID: tenantID, Username: username, CSRPEM: servicetest.RegistrationCSR(t)})
	if err != nil {
		t.Fatal(err)
	}
	path := strings.TrimPrefix(publicverbs.Table[publicverbs.VerbRegister].REST, "POST ")
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, req)
	return rec
}

func TestRegister_WithoutARegistrationServiceIsClosed(t *testing.T) {
	closed := registerOverREST(t, newRegistrationServer(nil), servicetest.RegistrationOpenTenant, "alice")
	assertStatus(t, closed, http.StatusForbidden)

	// The answer is the one an invite_only tenant gets from a node that has
	// the service: a caller cannot tell the two apart.
	inviteOnly := registerOverREST(t, newRegistrationServer(servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly).Service),
		servicetest.RegistrationInviteOnlyTenant, "alice")
	if closed.Code != inviteOnly.Code || closed.Body.String() != inviteOnly.Body.String() {
		t.Fatalf("no service = %d %q, invite_only = %d %q; want the same answer",
			closed.Code, closed.Body.String(), inviteOnly.Code, inviteOnly.Body.String())
	}
}

func TestRegister_AnInviteOnlyTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	srv := newRegistrationServer(servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen).Service)
	inviteOnly := registerOverREST(t, srv, servicetest.RegistrationInviteOnlyTenant, "alice")
	unknown := registerOverREST(t, srv, servicetest.RegistrationUnknownTenant, "alice")
	assertStatus(t, inviteOnly, http.StatusForbidden)
	if inviteOnly.Code != unknown.Code || inviteOnly.Body.String() != unknown.Body.String() {
		t.Fatalf("invite_only = %d %q, unknown = %d %q; want the same answer",
			inviteOnly.Code, inviteOnly.Body.String(), unknown.Code, unknown.Body.String())
	}
}

// TestRegister_TheSystemTenantIsRefusedAsAnUnknownOne: the system tenant is
// always invite-only (ruling 1873 item 461), even with a record that says
// open and a node default of open.
func TestRegister_TheSystemTenantIsRefusedAsAnUnknownOne(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeOpen)
	srv := newRegistrationServer(reg.Service)
	system := registerOverREST(t, srv, servicetest.RegistrationSystemTenant, "alice")
	unknown := registerOverREST(t, srv, servicetest.RegistrationUnknownTenant, "alice")
	assertStatus(t, system, http.StatusForbidden)
	if system.Code != unknown.Code || system.Body.String() != unknown.Body.String() {
		t.Fatalf("system = %d %q, unknown = %d %q; want the same answer",
			system.Code, system.Body.String(), unknown.Code, unknown.Body.String())
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationSystemTenant)
	if u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationSystemTenant, "alice"); err == nil {
		t.Fatalf("system tenant has account %+v after a refused Register", u)
	}
}

func TestRegister_AnOpenTenantCreatesTheAccount(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	rec := registerOverREST(t, newRegistrationServer(reg.Service), servicetest.RegistrationOpenTenant, "alice")
	assertStatus(t, rec, http.StatusCreated)
	var resp registerResponse
	decodeJSON(t, rec, &resp)
	if resp.Username != "alice" || resp.TenantID != servicetest.RegistrationOpenTenant || resp.Pending ||
		resp.Certificate == nil || resp.Certificate.CertPEM == "" {
		t.Fatalf("response = %+v, want an active account with a certificate", resp)
	}
	ctx := tenant.WithTenantID(context.Background(), servicetest.RegistrationOpenTenant)
	u, err := reg.Users.GetUserByUsername(ctx, servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != resp.UserID || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}
}
