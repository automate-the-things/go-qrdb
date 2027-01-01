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

	"github.com/stretchr/testify/require"

	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// inactiveLoginCase puts a user of tenant-a, who holds an enrolled PIV
// factor, into one lifecycle state that does not permit a login.
type inactiveLoginCase struct {
	lifecycle user.Lifecycle
	pending   bool
	apply     func(ctx context.Context, svc user.UserServicer, id uint64) error
}

var inactiveLoginCases = []inactiveLoginCase{
	{lifecycle: user.LifecycleDisabled, apply: func(ctx context.Context, svc user.UserServicer, id uint64) error {
		return svc.DisableUser(ctx, id)
	}},
	{lifecycle: user.LifecycleSuspended, apply: func(ctx context.Context, svc user.UserServicer, id uint64) error {
		return svc.SuspendUser(ctx, id)
	}},
	{lifecycle: user.LifecyclePending, pending: true},
}

// requireInactiveLoginRefused runs the login ceremony through the embedded
// transport the node composes, for a user in each inactive lifecycle state
// with an enrolled factor, an accepting verifier and a signature. Each login
// is refused with *authmw.UserDisabledError naming the state, and the
// session issuer is never called (#1803).
func requireInactiveLoginRefused(t *testing.T, n *Node, svcNode *lifecycle.Node, issuer *fakeSessionIssuer) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	opts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	for _, tc := range inactiveLoginCases {
		t.Run(string(tc.lifecycle), func(t *testing.T) {
			u, err := svcNode.User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
				Username: "inactive-" + string(tc.lifecycle),
				TenantID: "tenant-a",
				RoleIDs:  []string{"admin"},
				Pending:  tc.pending,
			})
			require.NoError(t, err)
			credential := []byte("inactive-credential-" + string(tc.lifecycle))
			require.NoError(t, tp.FactorClient().Enroll(ctx, u.ID, transport.Factor{
				Type:       transport.FactorTypePIV,
				Label:      "token",
				Credential: credential,
			}))
			if tc.apply != nil {
				require.NoError(t, tc.apply(ctx, svcNode.User, u.ID))
			}
			begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{Type: transport.FactorTypePIV, TenantID: "tenant-a"})
			require.NoError(t, err)
			fin, err := tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
				SessionID: begin.SessionID,
				Type:      transport.FactorTypePIV,
				LookupKey: credential,
				Signature: []byte("valid-proof"),
			})
			require.Nil(t, fin, "an inactive principal must get no bearer")
			var disabled *authmw.UserDisabledError
			require.ErrorAs(t, err, &disabled)
			require.Equal(t, string(tc.lifecycle), disabled.Lifecycle)
		})
	}
	issuer.mu.Lock()
	defer issuer.mu.Unlock()
	require.Zero(t, issuer.seq, "the session issuer must never be asked for a bearer")
}

func TestBuildEmbeddedOpts_LoginInactivePrincipal_Refused(t *testing.T) {
	issuer := newFakeSessionIssuer()
	n := newMemoryNodeWithUser(t, WithSessionIssuer(issuer), WithLoginFactorVerifier(fakePIVVerifier{}))
	requireInactiveLoginRefused(t, n, n.Services(), issuer)
}

func TestBuildEmbeddedOpts_LoginInactivePrincipal_Refused_Raft(t *testing.T) {
	issuer := newFakeSessionIssuer()
	n, err := NewClusteredNode(context.Background(), newRaftIsolationConfig(t), raftMembers(), nil,
		WithSessionIssuer(issuer),
		WithLoginFactorVerifier(fakePIVVerifier{}),
		WithNoSyncWrites(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	svcNode := n.Services()
	require.NotNil(t, svcNode.User, "raft node must expose a User service")
	requireInactiveLoginRefused(t, n, svcNode, issuer)
}
