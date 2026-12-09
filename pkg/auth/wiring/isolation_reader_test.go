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

package wiring

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/group"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// statusOnly is a tenant status reader that does not resolve the cluster
// isolation floor.
type statusOnly struct{}

func (statusOnly) GetTenant(_ context.Context, tenantID string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{ID: tenantID, Name: tenantID, Status: tenant.StatusActive}, nil
}

// statusAndPolicy is a tenant status reader that also resolves the cluster
// isolation floor, so BuildAuthMiddleware wires it as the isolation policy
// reader too.
type statusAndPolicy struct{ statusOnly }

func (statusAndPolicy) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	return tenant.ClusterIsolationPolicyOperatorAccess, nil
}

// noFirstAdmin pins no first-admin certificate for any tenant.
type noFirstAdmin struct{}

func (noFirstAdmin) TenantFirstAdmin(context.Context, string) (string, error) { return "", nil }

// noGroups resolves no IAM group.
type noGroups struct{}

func (noGroups) GetGroup(context.Context, string) (*group.Group, error) {
	return nil, errors.New("no such group")
}

var (
	_ middleware.TenantStatusReader    = statusOnly{}
	_ middleware.IsolationPolicyReader = statusAndPolicy{}
	_ middleware.FirstAdminPins        = noFirstAdmin{}
	_ middleware.GroupResolver         = noGroups{}
)

func TestBuildAuthMiddleware_TenantReadersAreWired(t *testing.T) {
	tests := []struct {
		name   string
		reader middleware.TenantStatusReader
	}{
		{name: "status only", reader: statusOnly{}},
		{name: "status and isolation policy", reader: statusAndPolicy{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mw, err := BuildAuthMiddleware(AuthMiddlewareConfig{
				Enabled:            true,
				RoleService:        adminRoleService(),
				UserService:        &fakeUserService{},
				FirstAdminPins:     noFirstAdmin{},
				TenantStatusReader: tt.reader,
				GroupResolver:      noGroups{},
			})
			require.NoError(t, err)
			require.NotNil(t, mw)

			ctx := auth.WithIdentity(context.Background(), adminIdentity())
			require.NoError(t, mw.AuthorizeTenant(ctx, tenantid.System, permission.AdminStatus))
		})
	}
}
