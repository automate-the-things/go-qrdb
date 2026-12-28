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

//go:build qrdb_etcd

package server

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestEtcdRequestAuthorizer_SystemTenantIsRefused: a database's etcd
// listener serves its owning tenant and no one else. A system-tenant
// identity -- Admin, Security Officer or a read-only Auditor -- is refused
// exactly as another tenant's is: there is no cross-tenant database access.
func TestEtcdRequestAuthorizer_SystemTenantIsRefused(t *testing.T) {
	f := newEtcdScopeFixture(t, false)
	callers := map[string]*auth.Identity{
		"system admin":   authtest.AdminIdentity(tenantid.System, "root"),
		"system so":      authtest.SOIdentity(tenantid.System, "so"),
		"system auditor": {Subject: "ro", TenantID: tenantid.System, Roles: []string{role.SystemRoleID(tenantid.System, role.RoleNameAuditor)}},
		"globex admin":   authtest.AdminIdentity("globex", "g"),
	}
	for name, id := range callers {
		mw := authmw.New(allowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(authtest.NewFixedAuthenticator(id)))
		a := &etcdRequestAuthorizer{mw: mw, mgr: f.mgr, owner: "acme", db: "app"}
		if _, err := a.AuthorizeRequest(context.Background(), permission.KVGet); status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s on acme's etcd listener = %v, want PermissionDenied", name, err)
		}
	}
}
