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

//go:build !integration

package node

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refreshCeremonyNode boots a node with auth on, a service principal holding
// the ceremony grants, tenant acme, issuer as the session issuer and trail as
// the audit trail: standalone with a prefix tenant, or clustered with a raft
// tenant.
func refreshCeremonyNode(t *testing.T, raft bool, issuer *fakeSessionIssuer, trail *audit.RingBuffer) *Node {
	t.Helper()
	// The ceremony context acts only in a non-strict tenant (owner ruling
	// 1807 item 1), which a FIPS-140 build's strict floor never leaves.
	withoutFIPSFloor(t)
	ctx := context.Background()
	principal := "login-refresh-standalone"
	if raft {
		principal = "login-refresh-raft"
	}
	permission.RegisterRoleGrant(principal, permission.UsersRead, permission.UsersEnable, permission.UsersRecordLogin)
	serverOpts := []server.ServerOption{server.WithAuditLogger(trail)}
	if raft {
		n, err := NewClusteredNode(ctx, newRaftIsolationConfig(t), raftMembers(), serverOpts,
			WithTenantIsolation(), WithDefaultTenantEntitlements(raftEntitlements()),
			WithNoSyncWrites(), WithServicePrincipal(principal), WithSessionIssuer(issuer))
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })
		createDefaultPool(t, n)
		createRaftTenant(t, n, "acme", "Acme Corp")
		return n
	}
	cfg := newTenantIsolationConfig(t)
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
	n, err := NewStandaloneNode(ctx, cfg, serverOpts,
		WithTenantIsolation(), WithServicePrincipal(principal), WithSessionIssuer(issuer))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	_, err = n.Services().Tenant.CreateTenant(ctx, "acme", "acme", tenant.IsolationPrefix, tenanttest.FirstAdmin())
	require.NoError(t, err)
	return n
}

// TestRefresh_CeremonyContextRefused: a tenant service ceremony context is
// refused by Refresh before the session issuer is asked, and each refusal is
// audited; a context with no identity reaches the issuer.
func TestRefresh_CeremonyContextRefused(t *testing.T) {
	for name, raft := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			issuer := newFakeSessionIssuer()
			trail := audit.NewRingBuffer(256)
			n := refreshCeremonyNode(t, raft, issuer, trail)
			active := createRaftCeremonyUser(t, n, "acme", "refresh-active", user.LifecycleActive)
			requireRefusals := func(want int) {
				t.Helper()
				got, err := trail.Query(ctx, audit.Filter{TenantID: "acme", Action: "auth.ceremony"})
				require.NoError(t, err)
				require.Len(t, got.Events, want)
				for _, ev := range got.Events {
					require.Equal(t, "LoginClient.Refresh", fmt.Sprint(ev.Attributes["method"]))
					require.Equal(t, auth.TenantServiceCeremonyKind, fmt.Sprint(ev.Attributes[auth.PrincipalKindMetadataKey]))
				}
			}

			// The context is a live ceremony context: it reads its own user.
			svcCtx, err := n.TenantServiceContext(ctx, "acme")
			require.NoError(t, err)
			_, err = n.Client().Users().GetUser(svcCtx, active.ID)
			require.NoError(t, err)

			login := n.Client().Login()
			resp, err := login.Refresh(svcCtx, "any-token")
			require.Nil(t, resp)
			requireRaftCeremonyRefused(t, "LoginClient.Refresh", err)
			require.Empty(t, issuer.refreshed(), "the issuer was reached with a ceremony context")
			requireRefusals(1)

			resp, err = login.Refresh(tenant.WithTenantID(svcCtx, "globex"), "any-token")
			require.Nil(t, resp)
			require.ErrorIs(t, err, auth.ErrCeremonyTenantOverridden)
			require.Empty(t, issuer.refreshed(), "the issuer was reached with an overridden ceremony context")
			requireRefusals(2)

			// The control: no identity, so the issuer decides and nothing is
			// written about a ceremony.
			resp, err = login.Refresh(ctx, "no-such-refresh-token")
			require.Nil(t, resp)
			var invalid *transport.InvalidBearerError
			require.ErrorAs(t, err, &invalid)
			require.Equal(t, []string{"no-such-refresh-token"}, issuer.refreshed())
			requireRefusals(2)
		})
	}
}
