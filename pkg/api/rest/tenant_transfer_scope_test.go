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

//go:build !integration

package rest

import (
	"bytes"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestTenantTransferScope_OnlyTheSystemTenantExportsOrImports pins the
// tenant scoping of tenant export and import: the routes require
// backup:create and backup:restore, which the authorizer grants only on the
// system tenant. A tenant's caller, even one granted both permissions by a
// custom role, is refused before the transfer service runs, whether the
// request names another tenant or its own; the system tenant's holder of
// those permissions is served for any tenant.
func TestTenantTransferScope_OnlyTheSystemTenantExportsOrImports(t *testing.T) {
	const other = "globex"
	roles := authtest.BuiltInRoles(t, tenantid.System, authtest.ClusterAdminTenant)
	perms := []permission.Permission{permission.BackupCreate, permission.BackupRestore}
	callers := []authtest.ClusterAdminCaller{
		{Name: "the system tenant's officer granted backup create and restore is served",
			Identity: authtest.Grant(t, roles, authtest.SOIdentity(tenantid.System, "backup-operator"), perms...), Admitted: true},
		{Name: "a tenant's officer granted backup create and restore is refused",
			Identity: authtest.Grant(t, roles, authtest.SOIdentity(authtest.ClusterAdminTenant, "acme-backup-officer"), perms...)},
		{Name: "a tenant's Admin is refused", Identity: authtest.AdminIdentity(authtest.ClusterAdminTenant, "acme-admin")},
		{Name: "a tenant's SO is refused", Identity: authtest.SOIdentity(authtest.ClusterAdminTenant, "acme-officer")},
	}
	importBody, err := json.Marshal(importTenantRequest{Bundle: []byte("sealed"), Isolation: "prefix"})
	if err != nil {
		t.Fatal(err)
	}

	for _, target := range []string{other, authtest.ClusterAdminTenant} {
		exportBody, err := json.Marshal(exportTenantRequest{TenantID: target, KeyProviderID: "software", KeyRef: "tenant.key"})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range callers {
			t.Run("export "+target+"/"+c.Name, func(t *testing.T) {
				svc, rec := serveTenantTransfer(t, roles, c.Identity, "/v1/backups/tenant-export", exportBody)
				if !c.Admitted {
					assertStatus(t, rec, http.StatusForbidden)
					if svc.exportOpts != (service.ExportTenantOptions{}) {
						t.Fatalf("refused caller reached the export: %+v", svc.exportOpts)
					}
					return
				}
				assertStatus(t, rec, http.StatusOK)
				if svc.exportOpts.TenantID != target {
					t.Fatalf("exported tenant = %q, want %q", svc.exportOpts.TenantID, target)
				}
			})
		}
	}
	for _, c := range callers {
		t.Run("import/"+c.Name, func(t *testing.T) {
			svc, rec := serveTenantTransfer(t, roles, c.Identity, "/v1/backups/tenant-import", importBody)
			if !c.Admitted {
				assertStatus(t, rec, http.StatusForbidden)
				if svc.importOpts.Bundle != nil {
					t.Fatalf("refused caller reached the import: %+v", svc.importOpts)
				}
				return
			}
			assertStatus(t, rec, http.StatusOK)
			if !bytes.Equal(svc.importOpts.Bundle, []byte("sealed")) {
				t.Fatalf("imported bundle = %q, want the request's", svc.importOpts.Bundle)
			}
		})
	}
}

func serveTenantTransfer(t *testing.T, roles role.RoleServicer, id *auth.Identity, path string, body []byte) (*stubTenantTransfer, *httptest.ResponseRecorder) {
	t.Helper()
	svc := newTenantTransferStub()
	caller := authtest.NewFixedAuthenticator(id)
	srv := NewServer(&mockKVService{}, newDefaultAdminSvc(), ":0", WithBackupService(svc),
		WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))))
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.TLS = &tls.ConnectionState{}
	rec := httptest.NewRecorder()
	srv.server.Handler.ServeHTTP(rec, req)
	return svc, rec
}
