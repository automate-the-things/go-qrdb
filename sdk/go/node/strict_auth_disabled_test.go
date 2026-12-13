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
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
)

// A node run with authentication disabled has no authorizer and binds every
// caller to the tenant it names (AuthMiddleware.AuthorizeOperatorIdentityAccess,
// nil receiver), so it must never hold a strict tenant: an explicit strict
// policy is refused at tenant create and update, the cluster.IsolationPolicy
// verb refuses a strict floor, and a persisted strict tenant refuses the
// node's start. Each mode runs the same cases.

// strictAuthMode builds a node of one mode on cfg.
type strictAuthMode struct {
	name      string
	config    func(t *testing.T) *qrdbconfig.Config
	open      func(t *testing.T, cfg *qrdbconfig.Config) (*Node, error)
	isolation tenant.IsolationType
	pool      bool
}

func strictAuthModes() []strictAuthMode {
	return []strictAuthMode{
		{
			name:   "standalone",
			config: newTenantIsolationConfig,
			open: func(t *testing.T, cfg *qrdbconfig.Config) (*Node, error) {
				return NewStandaloneNode(context.Background(), cfg, nil,
					WithTenantIsolation(), WithDefaultTenantEntitlements(volumeEntitlements()))
			},
			isolation: tenant.IsolationBarrier,
			pool:      true,
		},
		{
			name:   "raft",
			config: newRaftIsolationConfig,
			open: func(t *testing.T, cfg *qrdbconfig.Config) (*Node, error) {
				return NewClusteredNode(context.Background(), cfg, raftMembers(), nil,
					WithTenantIsolation(), WithDefaultTenantEntitlements(raftEntitlements()), WithNoSyncWrites())
			},
			isolation: tenant.IsolationRaft,
			pool:      true,
		},
	}
}

func openStrictAuthNode(t *testing.T, mode strictAuthMode, cfg *qrdbconfig.Config) *Node {
	t.Helper()
	n, err := mode.open(t, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	if mode.pool {
		createDefaultPool(t, n)
	}
	return n
}

func requireAuthDisabledRefusal(t *testing.T, err error, op string) {
	t.Helper()
	var refused *tenant.StrictIsolationAuthDisabledError
	require.Truef(t, errors.As(err, &refused), "err = %v; want *tenant.StrictIsolationAuthDisabledError", err)
	require.Equal(t, op, refused.Op)
}

func TestNode_AuthDisabled_StrictTenantCreateRefused(t *testing.T) {
	for _, mode := range strictAuthModes() {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := mode.config(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
			n := openStrictAuthNode(t, mode, cfg)
			svc := n.Services().Tenant

			_, err := svc.CreateTenant(ctx, "strictco", "strictco", mode.isolation,
				tenant.WithBarrierAutoUnseal(true), tenant.WithIsolationPolicy(tenant.TenantIsolationPolicyStrict), tenanttest.FirstAdmin())
			requireAuthDisabledRefusal(t, err, "create")
			_, err = svc.GetTenant(ctx, "strictco")
			require.Error(t, err, "a refused create leaves no tenant")

			// The same tenant without the opt-in is created as before --
			// except on a FIPS 140-3 node, whose boot set the strict floor:
			// the tenant would inherit it, so it is refused too.
			_, err = svc.CreateTenant(ctx, "plainco", "plainco", mode.isolation, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
			if fipsEnabled() {
				requireAuthDisabledRefusal(t, err, "create")
				_, err = svc.GetTenant(ctx, "plainco")
				require.Error(t, err, "a refused create leaves no tenant")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestNode_AuthDisabled_StrictTenantTightenRefused(t *testing.T) {
	for _, mode := range strictAuthModes() {
		t.Run(mode.name, func(t *testing.T) {
			// The tightening needs a non-strict tenant first, which a FIPS
			// 140-3 node's strict boot floor refuses on an auth-disabled node
			// (TestNode_AuthDisabled_StrictTenantCreateRefused): this case
			// runs as a non-FIPS build would.
			withoutFIPSFloor(t)
			ctx := context.Background()
			cfg := mode.config(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
			n := openStrictAuthNode(t, mode, cfg)
			svc := n.Services().Tenant

			_, err := svc.CreateTenant(ctx, "acme", "acme", mode.isolation, tenant.WithBarrierAutoUnseal(true), tenanttest.FirstAdmin())
			require.NoError(t, err)
			_, err = svc.UpdateTenant(ctx, "acme", tenant.TenantPatch{IsolationPolicy: tenant.TenantIsolationPolicyStrict})
			requireAuthDisabledRefusal(t, err, "update")
			info, err := svc.GetTenant(ctx, "acme")
			require.NoError(t, err)
			require.NotEqual(t, tenant.TenantIsolationPolicyStrict, info.IsolationPolicy, "a refused tightening leaves the policy")
		})
	}
}

func TestNode_AuthDisabled_StrictFloorVerbRefused(t *testing.T) {
	for _, mode := range strictAuthModes() {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := mode.config(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
			n := openStrictAuthNode(t, mode, cfg)
			client := n.Client()
			require.NotNil(t, client)

			// A FIPS 140-3 node sets the strict floor at boot, so the floor
			// the verb must leave alone is read first. Outside FIPS nothing
			// set it, so a strict floor after the verb could only be the
			// verb's write.
			before, err := n.Services().Tenant.ClusterIsolationPolicy(ctx)
			require.NoError(t, err)
			if !fipsEnabled() {
				require.NotEqual(t, tenant.ClusterIsolationPolicyStrict, before, "outside FIPS the boot sets no strict floor")
			}

			_, err = client.Tenants().SetClusterIsolationPolicy(ctx, string(tenant.ClusterIsolationPolicyStrict))
			require.Error(t, err)
			require.Containsf(t, err.Error(), "authentication disabled", "SetClusterIsolationPolicy(strict) = %v; want the auth-disabled refusal", err)
			floor, err := n.Services().Tenant.ClusterIsolationPolicy(ctx)
			require.NoError(t, err)
			require.Equal(t, before, floor, "a refused verb leaves the floor")
		})
	}
}

func TestNode_AuthDisabled_PersistedStrictTenantRefusesStart(t *testing.T) {
	for _, mode := range strictAuthModes() {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := mode.config(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
			n, err := mode.open(t, cfg)
			require.NoError(t, err)
			if mode.pool {
				createDefaultPool(t, n)
			}
			_, err = n.Services().Tenant.CreateTenant(ctx, "strictco", "strictco", mode.isolation,
				tenant.WithBarrierAutoUnseal(true), tenant.WithIsolationPolicy(tenant.TenantIsolationPolicyStrict), tenanttest.FirstAdmin())
			require.NoError(t, err, "a node with authentication enabled creates a strict tenant")
			require.NoError(t, n.Close())

			cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
			again, err := mode.open(t, cfg)
			if again != nil {
				_ = again.Close()
			}
			requireAuthDisabledRefusal(t, err, "boot")
		})
	}
}
