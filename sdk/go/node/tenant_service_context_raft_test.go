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

package node

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestTenantServiceContext_Raft proves the tenant service context behaves on
// a clustered node with raft tenants as it does standalone: it reads the
// tenant's own users, is refused permissions outside the ceiling it holds,
// and is refused in another tenant.
func TestTenantServiceContext_Raft(t *testing.T) {
	ctx := context.Background()
	principal := "tsc-raft-" + strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-"))
	permission.RegisterRoleGrant(principal, permission.UsersRead, permission.UsersUpdate, permission.UsersEnable, permission.UsersDelete)

	cfg := newRaftIsolationConfig(t)
	n, err := NewClusteredNode(ctx, cfg, raftMembers(), nil,
		WithTenantIsolation(),
		WithDefaultTenantEntitlements(raftEntitlements()),
		WithNoSyncWrites(),
		WithServicePrincipal(principal),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	createDefaultPool(t, n)
	createRaftTenant(t, n, "acme", "Acme Corp")
	createRaftTenant(t, n, "globex", "Globex")

	for _, id := range []string{"acme", "globex"} {
		_, err := n.Services().User.CreateUser(tenant.WithTenantID(ctx, id), &user.CreateUserRequest{
			Username: id + "-member", WithoutEmailLoginKey: true, TenantID: id,
		})
		require.NoErrorf(t, err, "CreateUser in %s", id)
	}

	svcCtx, err := n.TenantServiceContext(ctx, "acme")
	require.NoError(t, err)
	users := n.Client().Users()

	member, err := n.Services().User.GetUserByUsername(tenant.WithTenantID(ctx, "acme"), "acme", "acme-member")
	require.NoError(t, err)
	u, err := users.GetUser(svcCtx, member.ID)
	require.NoError(t, err, "users:read in the context's own tenant")
	_, err = users.GetUserByUsername(svcCtx, "acme", "acme-member")
	require.Truef(t, errors.Is(err, ErrCeremonyOperationRefused), "GetUserByUsername = %v (%T); want ErrCeremonyOperationRefused", err, err)

	err = users.DeleteUser(svcCtx, u.ID)
	require.Truef(t, errors.Is(err, ErrCeremonyOperationRefused), "DeleteUser = %v (%T); want ErrCeremonyOperationRefused", err, err)
	err = users.EnableUser(svcCtx, u.ID)
	require.Truef(t, errors.Is(err, ErrCeremonyOperationRefused), "EnableUser = %v (%T); want ErrCeremonyOperationRefused", err, err)
	_, err = users.UpdateUser(svcCtx, &transport.UpdateUserRequest{ID: u.ID, Email: "taken@example.com"})
	require.Truef(t, errors.Is(err, ErrCeremonyOperationRefused), "UpdateUser = %v (%T); want ErrCeremonyOperationRefused", err, err)

	other, err := n.Services().User.GetUserByUsername(tenant.WithTenantID(ctx, "globex"), "globex", "globex-member")
	require.NoError(t, err)
	_, err = users.GetUser(svcCtx, other.ID)
	require.Error(t, err, "users:read of another tenant's user by id must be refused")

	_, err = users.ListUsers(svcCtx, &transport.ListUsersRequest{TenantID: "globex"})
	require.Error(t, err, "listing another tenant's users must be refused")
}
