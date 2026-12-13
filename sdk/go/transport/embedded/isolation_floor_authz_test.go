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
