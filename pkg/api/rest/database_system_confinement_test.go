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
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestDatabaseRoutes_SystemTenantGetsNotFoundForAnotherTenantsDatabase: over
// REST, with the real RBAC and built-in roles, a system-tenant Admin, Security
// Officer or Auditor holding every database permission is answered 404 on
// another tenant's database, on every database verb -- the data and update
// verbs, seal, unseal and the share-holder routes -- exactly as for a missing
// database; the list does not name it, a create naming it as the owner makes
// the caller's database, and the database is left as it was.
func TestDatabaseRoutes_SystemTenantGetsNotFoundForAnotherTenantsDatabase(t *testing.T) {
	routes := []struct{ method, path, body string }{
		{http.MethodGet, "/v1/databases/vault", ""},
		{http.MethodGet, "/v1/databases/vault/info", ""},
		{http.MethodDelete, "/v1/databases/vault", ""},
		{http.MethodPatch, "/v1/databases/vault/sql", `{"sql":{}}`},
		{http.MethodPatch, "/v1/databases/vault/protocol", `{"mysql":false,"postgresql":false}`},
		{http.MethodPatch, "/v1/databases/vault/etcd", `{"enabled":false}`},
		{http.MethodPatch, "/v1/databases/vault/raft", `{"clusterMode":"local"}`},
		{http.MethodPatch, "/v1/databases/vault/barrier", `{"enabled":false}`},
		{http.MethodPatch, "/v1/databases/vault/connection", `{"transport":"quic","address":"db.example.com:7000"}`},
		{http.MethodPost, "/v1/databases/vault/seal", ""},
		{http.MethodPost, "/v1/databases/vault/unseal", `{"secret":"c2VjcmV0"}`},
		{http.MethodGet, "/v1/databases/vault/barrier/status", ""},
		{http.MethodGet, "/v1/databases/vault/barrier/officers", ""},
		{http.MethodPost, "/v1/databases/vault/barrier/quorum/begin", `{"op":"unseal","username":"alice"}`},
		{http.MethodPost, "/v1/databases/vault/barrier/rekey/start", `{"threshold":2}`},
	}
	for name, id := range authtest.SystemDatabaseCallers() {
		t.Run(name, func(t *testing.T) {
			fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
			roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
			mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(authtest.NewFixedAuthenticator(id)))
			srv := NewServer(nil, nil, "127.0.0.1:0",
				WithTenantService(authtest.NewTenants(t, tenantid.System, "acme")),
				WithDatabaseService(fx.Service),
				WithAuthMiddleware(mw))
			for _, r := range routes {
				rec := httptest.NewRecorder()
				srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(r.method, r.path, strings.NewReader(r.body)))
				if rec.Code != http.StatusNotFound {
					t.Errorf("%s %s = %d %s; want 404, as for a missing database", r.method, r.path, rec.Code, rec.Body.String())
				}
			}
			if _, err := fx.Service.Create(database.DatabaseConfig{Name: "sysdb", Backend: database.BackendMemory}); err != nil {
				t.Fatalf("create the system tenant's own database: %v", err)
			}
			// The list names the caller's own databases and only those.
			rec := httptest.NewRecorder()
			srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/databases/list", nil))
			if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `"vault"`) || !strings.Contains(rec.Body.String(), `"sysdb"`) {
				t.Errorf("GET /v1/databases/list = %d %s; want the caller's sysdb and not acme's vault", rec.Code, rec.Body.String())
			}
			// The tenant a create names is discarded (the caller's tenant comes
			// from the authenticated context, never the body), so naming acme
			// here never makes the database acme's.
			rec = httptest.NewRecorder()
			srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/databases",
				strings.NewReader(`{"tenantId":"acme","name":"smuggled","backend":"memory"}`)))
			if info, err := fx.Service.Get("smuggled"); err == nil && !database.OwnedBy(info.TenantID, tenantid.System) {
				t.Errorf("create naming tenant acme made %+v, want a database the system tenant owns", info)
			}
			if name == "admin" && rec.Code != http.StatusCreated && rec.Code != http.StatusOK {
				t.Errorf("admin create = %d %s; want it created for the caller", rec.Code, rec.Body.String())
			}
			if _, err := fx.Service.Get(fx.Name); err != nil {
				t.Fatalf("acme's database was changed: %v", err)
			}
		})
	}
}

// goneLogReclaimer runs onCheck once, in the log check of the first drop:
// after the drop has resolved its database and before the database is dropped.
type goneLogReclaimer struct{ onCheck func() error }

func (r *goneLogReclaimer) CheckDropDatabaseLogs(context.Context, string, string) error {
	onCheck := r.onCheck
	r.onCheck = nil
	if onCheck == nil {
		return nil
	}
	return onCheck()
}

func (*goneLogReclaimer) CheckCreateDatabaseLogs(context.Context, string, string) error { return nil }

func (*goneLogReclaimer) DropDatabaseLogs(context.Context, string, string, string) error { return nil }

// TestDatabaseRoutes_SystemTenantDropOfASharedName: over REST, a system
// tenant's drop removes only the system tenant's database when another tenant
// has one of the same name. When the system tenant's goes away while the drop
// runs, the answer is 404 and the other tenant's database stays.
func TestDatabaseRoutes_SystemTenantDropOfASharedName(t *testing.T) {
	for _, tc := range []struct {
		name string
		gone bool
		want int
	}{
		{"both exist", false, http.StatusNoContent},
		{"the system tenant's goes away", true, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := servicetest.NewShamirDatabaseOwnedBy(t, "acme", "vault", 2, 2)
			acme := tenant.WithTenantID(t.Context(), "acme")
			system := tenant.WithTenantID(t.Context(), tenantid.System)
			for _, ctx := range []context.Context{acme, system} {
				if _, err := fx.Service.CreateForTenant(ctx, database.DatabaseConfig{Name: "shared", Backend: database.BackendMemory}); err != nil {
					t.Fatalf("create: %v", err)
				}
			}
			if tc.gone {
				svc, ok := fx.Service.(*service.DatabaseService)
				if !ok {
					t.Fatalf("the fixture's service is %T, want *service.DatabaseService", fx.Service)
				}
				svc.SetLogReclaimer(&goneLogReclaimer{onCheck: func() error { return svc.DropForTenant(system, "shared") }})
			}
			roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
			mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
				authmw.WithAuthenticator(authtest.NewFixedAuthenticator(authtest.SystemDatabaseCallers()["admin"])))
			srv := NewServer(nil, nil, "127.0.0.1:0",
				WithTenantService(authtest.NewTenants(t, tenantid.System, "acme")),
				WithDatabaseService(fx.Service),
				WithAuthMiddleware(mw))

			rec := httptest.NewRecorder()
			srv.server.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/v1/databases/shared", nil))
			if rec.Code != tc.want {
				t.Errorf("DELETE /v1/databases/shared = %d %s; want %d", rec.Code, rec.Body.String(), tc.want)
			}
			var notFound *database.NotFoundError
			if _, err := fx.Service.GetForTenant(system, "shared"); !errors.As(err, &notFound) {
				t.Errorf("the system tenant's database after the drop: %v, want *database.NotFoundError", err)
			}
			if info, err := fx.Service.GetForTenant(acme, "shared"); err != nil || info.Status != database.StatusOpen {
				t.Errorf("acme's database after the drop = %+v, %v; want it open", info, err)
			}
		})
	}
}
