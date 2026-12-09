// Copyright 2026 Jeremy Hahn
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

package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// TestRefuseSharedTenantData_StrictRefusesPrefixRecord: a data directory
// holding a prefix tenant record is refused under the strict floor (FIPS
// forces it) with an error that names the wipe; the system tenant alone is
// not refused while first boot still makes it prefix (row 1729 slice 6).
func TestRefuseSharedTenantData_StrictRefusesPrefixRecord(t *testing.T) {
	ctx := tenant.WithInternalCall(context.Background())
	svc, _ := realFloorService(t)
	_, err := svc.CreateTenant(ctx, tenantid.System, "System", tenant.IsolationPrefix)
	require.NoError(t, err)

	require.NoError(t, RefuseSharedTenantData(ctx, svc, true, time.Second))

	_, err = svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, noopFirstAdmin())
	require.NoError(t, err)

	err = RefuseSharedTenantData(ctx, svc, true, time.Second)
	var refused *SharedTenantDataError
	require.True(t, errors.As(err, &refused), "got %v, want *SharedTenantDataError", err)
	require.Equal(t, "acme", refused.TenantID)
	require.Equal(t, tenant.IsolationPrefix, refused.IsolationType)
	require.True(t, strings.Contains(err.Error(), "wipe the node's data directory"), err.Error())
	require.True(t, strings.Contains(err.Error(), "ruling 1881"), err.Error())
}

// TestRefuseSharedTenantData_StoredStrictFloorCounts: a floor already
// stored strict makes the check strict even when the node wants none.
func TestRefuseSharedTenantData_StoredStrictFloorCounts(t *testing.T) {
	ctx := tenant.WithInternalCall(context.Background())
	svc, _ := realFloorService(t)
	_, err := svc.CreateTenant(ctx, tenantid.System, "System", tenant.IsolationPrefix)
	require.NoError(t, err)
	_, err = svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, noopFirstAdmin())
	require.NoError(t, err)
	setter, ok := svc.(isolationFloorSetter)
	require.True(t, ok)
	require.NoError(t, setter.SetClusterIsolationPolicy(ctx, tenant.ClusterIsolationPolicyStrict))

	var refused *SharedTenantDataError
	require.ErrorAs(t, RefuseSharedTenantData(ctx, svc, false, time.Second), &refused)
}

// TestRefuseSharedTenantData_NonStrictFollowsDefault: without a strict
// floor a prefix record is refused exactly when the default isolation type
// has an isolated store (row 1729 slice 1 makes it barrier).
func TestRefuseSharedTenantData_NonStrictFollowsDefault(t *testing.T) {
	ctx := tenant.WithInternalCall(context.Background())
	svc, _ := realFloorService(t)
	_, err := svc.CreateTenant(ctx, tenantid.System, "System", tenant.IsolationPrefix)
	require.NoError(t, err)
	_, err = svc.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, noopFirstAdmin())
	require.NoError(t, err)

	err = RefuseSharedTenantData(ctx, svc, false, time.Second)
	defaultIsolated := (&tenant.TenantInfo{}).EffectiveIsolationType().HasIsolatedStore()
	if defaultIsolated {
		var refused *SharedTenantDataError
		require.ErrorAs(t, err, &refused)
	} else {
		require.NoError(t, err)
	}
}

// noopFirstAdmin satisfies CreateTenant's first-admin requirement; these
// tests are about the tenant record, not its admin.
func noopFirstAdmin() tenant.CreateTenantOption {
	return tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error { return nil }))
}

func TestRefuseSharedTenantData_NilServiceIsNoOp(t *testing.T) {
	require.NoError(t, RefuseSharedTenantData(context.Background(), nil, true, time.Second))
}
