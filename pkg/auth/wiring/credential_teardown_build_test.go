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

package wiring

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// teardownTenants is a tenant status reader that also takes the credential
// revoker, as the tenant service does (go-qrdb#1788).
type teardownTenants struct{ revokerSink }

func (*teardownTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return nil, tenant.ErrTenantNotFound
}

type noGroups struct{}

func (noGroups) GetGroup(context.Context, string) (*group.Group, error) {
	return nil, nil
}

// TestBuildAuthMiddleware_WiresCredentialTeardown proves the auth chain hands
// the tenant service a revoker that invalidates the status cache it reads, and
// the RBAC decision cache when the chain built the authorizer itself.
func TestBuildAuthMiddleware_WiresCredentialTeardown(t *testing.T) {
	users := &recordUserService{rec: &user.User{ID: 7, Username: "sam", TenantID: "acme"}}

	t.Run("built RBAC authorizer", func(t *testing.T) {
		tenants := &teardownTenants{}
		mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
			Enabled:            true,
			RoleService:        adminRoleService(),
			UserService:        users,
			TenantStatusReader: tenants,
			GroupResolver:      noGroups{},
		})
		require.NoError(t, err)
		require.NotNil(t, mw)
		r, ok := tenants.got.(*credentialRevoker)
		require.True(t, ok, "revoker = %T, want *credentialRevoker", tenants.got)
		require.NotNil(t, r.status, "status cache not invalidated by the revoker")
		require.NotNil(t, r.decisions, "RBAC decision cache not invalidated by the revoker")
		require.NoError(t, r.RevokeTenantCredentials(context.Background(), "acme"))
	})

	t.Run("embedder authorizer", func(t *testing.T) {
		tenants := &teardownTenants{}
		_, err := BuildAuthMiddleware(AuthMiddlewareConfig{
			Enabled:            true,
			Authorizer:         &auth.NoopAuthorizer{},
			RoleService:        adminRoleService(),
			UserService:        users,
			TenantStatusReader: tenants,
		})
		require.NoError(t, err)
		r, ok := tenants.got.(*credentialRevoker)
		require.True(t, ok, "revoker = %T, want *credentialRevoker", tenants.got)
		require.NotNil(t, r.status)
		require.Nil(t, r.decisions, "an embedder's authorizer has no RBAC decision cache to invalidate")
	})
}
