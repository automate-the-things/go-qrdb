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

//go:build !integration

package rest

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// reservedCredentialSvc is a real credential service whose hosting program
// keeps the names under "app-". It holds app-key and db, each with a copy from
// an earlier layout that waits for a migration decision.
func reservedCredentialSvc(t *testing.T) service.CredentialServicer {
	t.Helper()
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	var core *credentials.CredentialService
	// The second node finds the first one's records and keeps its own copies.
	for _, value := range []string{"replicated", "kept"} {
		legacy := seal.NewMemoryBackend()
		for _, name := range []string{"app-key", "db"} {
			if err := legacy.Put(ctx, "credentials/"+name, []byte(value)); err != nil {
				t.Fatal(err)
			}
		}
		var err error
		core, err = credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, nil,
			slog.New(slog.DiscardHandler), credentials.WithLegacyStore(legacy), credentials.WithReservedPrefixes("app-"))
		if err != nil {
			t.Fatal(err)
		}
		if err := core.BindStore(ctx, store); err != nil {
			t.Fatal(err)
		}
	}
	return service.NewCredentialService(core)
}

// reservedNameAuth is an auth chain over the built-in roles that authenticates
// every call as the returned caller, at first the system tenant's
// administrator, who holds every credential permission.
func reservedNameAuth(t *testing.T) (*authmw.AuthMiddleware, *authtest.FixedAuthenticator) {
	t.Helper()
	roles := authtest.BuiltInRoles(t, tenantid.System)
	caller := authtest.NewFixedAuthenticator(authtest.AdminIdentity(tenantid.System, "root"))
	return authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
		authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users())), caller
}

type reservedNameRequest struct{ method, path, body string }

// reservedNameRequests is every credential route that takes a name, in an
// order that succeeds as a whole on a credential with a migration conflict.
func reservedNameRequests(name string) []reservedNameRequest {
	path := "/v1/credentials/" + name
	return []reservedNameRequest{
		{http.MethodPost, path + "/migration-resolve", `{"resolution":"discard"}`},
		{http.MethodGet, path + "/versions/1", ""},
		{http.MethodPost, "/v1/credentials/submit", `{"name":"` + name + `","value":"dg=="}`},
		{http.MethodPost, "/v1/credentials/store", `{"name":"` + name + `","value":"dg=="}`},
		{http.MethodPost, path + "/rotate", `{"new_value":"dg=="}`},
		{http.MethodPut, path + "/rotation-policy", `{"enabled":true,"interval":"1h","retain_versions":1}`},
		{http.MethodGet, path + "/rotation-policy", ""},
		{http.MethodPost, path + "/gc", ""},
		{http.MethodGet, path + "/versions", ""},
		{http.MethodGet, path + "/value", ""},
		{http.MethodPut, path + "/metadata", `{"metadata":{"k":"v"}}`},
		{http.MethodGet, path + "/describe", ""},
		{http.MethodPost, path + "/soft-delete", ""},
		{http.MethodPost, path + "/undelete", ""},
		{http.MethodPost, path + "/destroy", ""},
		{http.MethodDelete, path, ""},
	}
}

// TestReservedCredentialNames_REST: over REST, with authorization on, every
// credential verb refuses a name the hosting program keeps to a caller who
// holds every credential permission, as a permission denial that names the
// reservation, whether or not the name exists. The same verbs serve that caller
// on an ordinary name and refuse it to a caller without a role. The list and the
// migration conflicts leave the reserved name out.
func TestReservedCredentialNames_REST(t *testing.T) {
	mw, caller := reservedNameAuth(t)
	h := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithCredentialService(reservedCredentialSvc(t)), WithAuthMiddleware(mw)).Handler()
	serve := func(r reservedNameRequest) *httptest.ResponseRecorder {
		req := httptest.NewRequest(r.method, r.path, strings.NewReader(r.body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	const reserved = "is reserved for the hosting program"
	for _, name := range []string{"app-key", "app-unknown"} {
		for _, r := range reservedNameRequests(name) {
			rec := serve(r)
			if body := rec.Body.String(); rec.Code != http.StatusForbidden || !strings.Contains(body, name) || !strings.Contains(body, reserved) {
				t.Errorf("%s %s for %q = %d %s, want 403 naming the reservation", r.method, r.path, name, rec.Code, body)
			}
		}
	}
	rec := serve(reservedNameRequest{http.MethodGet, "/v1/credentials", ""})
	if body := rec.Body.String(); rec.Code != http.StatusOK || strings.Contains(body, "app-") || !strings.Contains(body, `"db"`) {
		t.Errorf("list = %d %s, want db and no reserved name", rec.Code, body)
	}
	rec = serve(reservedNameRequest{http.MethodGet, "/v1/credentials/migration-conflicts", ""})
	var left struct {
		Conflicts []struct {
			Name string `json:"name"`
		} `json:"conflicts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &left); rec.Code != http.StatusOK || err != nil || len(left.Conflicts) != 1 || left.Conflicts[0].Name != "db" {
		t.Errorf("migration conflicts = %d %s, %v; want only db", rec.Code, rec.Body, err)
	}

	caller.Set(&auth.Identity{Subject: "nobody", TenantID: tenantid.System})
	for _, r := range reservedNameRequests("db") {
		rec := serve(r)
		if body := rec.Body.String(); rec.Code != http.StatusForbidden || strings.Contains(body, reserved) {
			t.Errorf("%s %s without a role = %d %s, want 403 for the missing permission", r.method, r.path, rec.Code, body)
		}
	}
	caller.Set(authtest.AdminIdentity(tenantid.System, "root"))
	for _, r := range reservedNameRequests("db") {
		if rec := serve(r); rec.Code < 200 || rec.Code > 299 {
			t.Errorf("%s %s on an ordinary name = %d %s, want success", r.method, r.path, rec.Code, rec.Body)
		}
	}
}
