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
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Compaction through a database's etcd listener is the owning tenant's
// alone: mvcc:compact is ScopeSelfStrict, and the listener admits no other
// tenant -- the system tenant included, which has no cross-tenant database
// access on any surface (docs/databases). The owner's identity is admitted to
// compact and to a ScopeSelf verb; the system tenant to neither.
func TestEtcdRequestAuthorizer_CompactIsTheOwningTenantsAlone(t *testing.T) {
	f := newEtcdScopeFixture(t, false)
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
	grant := []permission.Permission{permission.MVCCCompact, permission.KVRange}
	operator := authtest.Grant(t, roles, &auth.Identity{Subject: "root", TenantID: tenantid.System}, grant...)
	owner := authtest.Grant(t, roles, &auth.Identity{Subject: "alice", TenantID: "acme"}, grant...)

	authorize := func(id *auth.Identity, perm permission.Permission) error {
		t.Helper()
		fa := authtest.NewFixedAuthenticator(id)
		a := &etcdRequestAuthorizer{
			mw:    authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(fa), authmw.WithUserService(fa.Users())),
			reg:   f.srv.buildServiceRegistry(),
			mgr:   f.mgr,
			owner: "acme",
			db:    "app",
		}
		_, err := a.AuthorizeRequest(context.Background(), perm)
		return err
	}

	for _, perm := range []permission.Permission{permission.MVCCCompact, permission.KVRange} {
		if err := authorize(operator, perm); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("the system tenant's %s through acme's listener = %v, want PermissionDenied", perm, err)
		}
	}
	// The control: the owner is admitted to both, so the refusals above are
	// the tenancy rule and not a fixture that refuses everything.
	for _, perm := range []permission.Permission{permission.MVCCCompact, permission.KVRange} {
		if err := authorize(owner, perm); err != nil {
			t.Fatalf("acme's %s on its own database = %v, want admitted", perm, err)
		}
	}
}
