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

package embedded

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestEmbeddedClusterIsolationPolicyGet_TenantAdminRefused: the cluster
// floor is platform state, read under tenants:read:cross. A tenant's
// built-in Admin role (which holds tenants:read) is refused; the system
// tenant's built-in Admin reads it.
func TestEmbeddedClusterIsolationPolicyGet_TenantAdminRefused(t *testing.T) {
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
	mw := authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles))
	tr := newAuthTransport(t, WithAuthMiddleware(mw), WithTenantService(&isoPolicySvc{active: true}))

	if got, err := tr.GetClusterIsolationPolicy(ctxFor(authtest.AdminIdentity("acme", "acme-admin"))); err == nil {
		t.Fatalf("tenant Admin GetClusterIsolationPolicy = %q, want a refusal", got)
	}
	if got, err := tr.GetClusterIsolationPolicy(ctxFor(authtest.AdminIdentity(tenantid.System, "operator"))); err != nil || got != "operator-access" {
		t.Fatalf("system Admin GetClusterIsolationPolicy = %q, %v, want operator-access", got, err)
	}
}
