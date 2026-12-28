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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// loginRefreshModes are the two node modes every refresh test runs in.
var loginRefreshModes = []string{"standalone", "raft"}

// loginRefreshCredential is the PIV credential loginRefreshNode enrols.
var loginRefreshCredential = []byte("piv-credential-login-refresh")

// loginRefreshNode starts a node with auth on, in the given mode, with issuer
// as its session issuer (none when nil). One user of tenant-a holds the PIV
// factor loginRefreshCredential, enrolled through the node's own client by an
// identity that may add factors. It returns the node and that user.
func loginRefreshNode(t *testing.T, mode string, issuer *fakeSessionIssuer) (*Node, *user.User) {
	t.Helper()
	opts := []NodeOption{WithLoginFactorVerifier(fakePIVVerifier{})}
	if issuer != nil {
		opts = append(opts, WithSessionIssuer(issuer))
	}
	var n *Node
	if mode == "raft" {
		var err error
		n, err = NewClusteredNode(context.Background(), newRaftIsolationConfig(t), raftMembers(), nil,
			append(opts, WithNoSyncWrites())...)
		require.NoError(t, err)
		t.Cleanup(func() { _ = n.Close() })
	} else {
		n = newMemoryNodeWithUser(t, opts...)
	}

	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	enroll, err := n.Services().Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name:        "factor-enroller",
		TenantID:    "tenant-a",
		Permissions: []permission.Permission{permission.UserAuthFactorsAdd},
	})
	require.NoError(t, err)
	enroller, err := n.Services().User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "enroller",
		TenantID: "tenant-a",
		RoleIDs:  []string{enroll.ID},
	})
	require.NoError(t, err)
	alice, err := n.Services().User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "alice",
		TenantID: "tenant-a",
	})
	require.NoError(t, err)
	enrollerCtx := auth.WithIdentity(ctx, &auth.Identity{
		Subject:  auth.UserSubject(enroller.ID),
		TenantID: "tenant-a",
		Roles:    []string{enroll.ID},
	})
	require.NoError(t, n.Client().Factors().Enroll(enrollerCtx, alice.ID, transport.Factor{
		Type:       transport.FactorTypePIV,
		Label:      "yubikey",
		Credential: loginRefreshCredential,
	}))
	return n, alice
}

// loginForRefresh completes one login ceremony with no identity on the
// context.
func loginForRefresh(t *testing.T, n *Node) *transport.FinishLoginResponse {
	t.Helper()
	ctx := context.Background()
	begin, err := n.Client().Login().BeginLogin(ctx, transport.BeginLoginRequest{
		Type:     transport.FactorTypePIV,
		TenantID: "tenant-a",
	})
	require.NoError(t, err)
	resp, err := n.Client().Login().FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begin.SessionID,
		Type:      transport.FactorTypePIV,
		LookupKey: loginRefreshCredential,
		Signature: []byte("valid-proof"),
	})
	require.NoError(t, err)
	return resp
}

// requireSessionOf asserts resp carries the session want, field for field.
func requireSessionOf(t *testing.T, want transport.Session, resp *transport.FinishLoginResponse) {
	t.Helper()
	require.NotNil(t, resp)
	require.Equal(t, want, transport.Session{
		Bearer:           resp.Bearer,
		ExpiresAt:        resp.ExpiresAt,
		RefreshToken:     resp.RefreshToken,
		RefreshExpiresAt: resp.RefreshExpiresAt,
	})
}

// TestFinishLogin_ReturnsIssuerRefresh: a login hands the caller the whole
// session the host's issuer minted, refresh credential included.
func TestFinishLogin_ReturnsIssuerRefresh(t *testing.T) {
	for _, mode := range loginRefreshModes {
		t.Run(mode, func(t *testing.T) {
			issuer := newFakeSessionIssuer()
			n, alice := loginRefreshNode(t, mode, issuer)

			resp := loginForRefresh(t, n)
			requireSessionOf(t, issuer.lastMinted(t), resp)
			assert.NotEmpty(t, resp.RefreshToken)
			require.NotNil(t, resp.Identity)
			assert.Equal(t, auth.UserSubject(alice.ID), resp.Identity.Subject)
			assert.NotEmpty(t, resp.FactorID)
			assert.Empty(t, issuer.refreshed(), "a login refreshes nothing")
		})
	}
}

// TestRefresh_RenewsSession: Refresh exchanges the login's refresh token for
// the new session the issuer mints, with no identity on the context.
func TestRefresh_RenewsSession(t *testing.T) {
	for _, mode := range loginRefreshModes {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			issuer := newFakeSessionIssuer()
			n, alice := loginRefreshNode(t, mode, issuer)
			login := loginForRefresh(t, n)

			resp, err := n.Client().Login().Refresh(ctx, login.RefreshToken)
			require.NoError(t, err)
			requireSessionOf(t, issuer.lastMinted(t), resp)
			assert.NotEqual(t, login.Bearer, resp.Bearer)
			assert.NotEqual(t, login.RefreshToken, resp.RefreshToken)
			assert.Nil(t, resp.Identity, "no login ran")
			assert.Empty(t, resp.FactorID, "no login ran")

			identity, err := n.Client().Login().ResolveIdentity(ctx, resp.Bearer)
			require.NoError(t, err)
			assert.Equal(t, auth.UserSubject(alice.ID), identity.Subject)
			assert.Equal(t, []string{login.RefreshToken}, issuer.refreshed())
		})
	}
}

// TestRefresh_UnknownTokenRefused: the issuer decides that a token is unknown;
// an empty token is refused without asking it.
func TestRefresh_UnknownTokenRefused(t *testing.T) {
	for _, mode := range loginRefreshModes {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			issuer := newFakeSessionIssuer()
			n, _ := loginRefreshNode(t, mode, issuer)

			resp, err := n.Client().Login().Refresh(ctx, "no-such-refresh-token")
			var invalid *transport.InvalidBearerError
			require.ErrorAs(t, err, &invalid)
			assert.Nil(t, resp)
			assert.Equal(t, []string{"no-such-refresh-token"}, issuer.refreshed())

			resp, err = n.Client().Login().Refresh(ctx, "")
			invalid = nil
			require.ErrorAs(t, err, &invalid)
			assert.Nil(t, resp)
			assert.Len(t, issuer.refreshed(), 1, "the issuer is not asked for an empty token")
		})
	}
}

// TestRefresh_NoIssuerRefused: a node with no session issuer refuses Refresh.
func TestRefresh_NoIssuerRefused(t *testing.T) {
	for _, mode := range loginRefreshModes {
		t.Run(mode, func(t *testing.T) {
			n, _ := loginRefreshNode(t, mode, nil)

			resp, err := n.Client().Login().Refresh(context.Background(), "any-token")
			var missing *embedded.MissingSessionIssuerError
			require.ErrorAs(t, err, &missing)
			assert.Nil(t, resp)
		})
	}
}
