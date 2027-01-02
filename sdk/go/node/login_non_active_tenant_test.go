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
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// tenantLoginWait bounds how long these tests wait for a create to reach its
// binder, to return, and for a tenant's new status to reach the login.
const tenantLoginWait = 30 * time.Second

// countingPIVVerifier is fakePIVVerifier that counts the proofs it is asked
// to verify.
type countingPIVVerifier struct {
	fakePIVVerifier
	calls atomic.Int64
}

func (v *countingPIVVerifier) Verify(ctx context.Context, factor *auth.AuthFactor, ch transport.VerifyChallenge) (*transport.FactorUsage, error) {
	v.calls.Add(1)
	return v.fakePIVVerifier.Verify(ctx, factor, ch)
}

// tenantLoginNode is a node with request authentication on, whose embedding
// host counts the calls its verifier and its session issuer get.
type tenantLoginNode struct {
	node     *Node
	verifier *countingPIVVerifier
	issuer   *fakeSessionIssuer
}

// forEachTenantLoginNode runs test against a standalone memory node and
// against a cluster of one raft member.
func forEachTenantLoginNode(t *testing.T, test func(t *testing.T, h *tenantLoginNode)) {
	t.Helper()
	for _, tc := range []struct {
		name  string
		start func(t *testing.T, opts ...NodeOption) *Node
	}{
		{"standalone", newMemoryNodeWithUser},
		{"raft", func(t *testing.T, opts ...NodeOption) *Node {
			t.Helper()
			n, err := NewClusteredNode(context.Background(), newRaftIsolationConfig(t), raftMembers(), nil,
				append(opts, WithNoSyncWrites())...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = n.Close() })
			return n
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &tenantLoginNode{verifier: &countingPIVVerifier{}, issuer: newFakeSessionIssuer()}
			h.node = tc.start(t, WithSessionIssuer(h.issuer), WithLoginFactorVerifier(h.verifier))
			require.NotNil(t, h.node.AuthMiddleware(), "the node must authenticate its requests")
			test(t, h)
		})
	}
}

// calls returns how many proofs the verifier was asked for and how many
// sessions the issuer was.
func (h *tenantLoginNode) calls() (verified int64, issued int) {
	h.issuer.mu.Lock()
	defer h.issuer.mu.Unlock()
	return h.verifier.calls.Load(), h.issuer.seq
}

// tenantLoginKey is the lookup key of the factor addAccount gives a tenant's
// user.
func tenantLoginKey(tenantID string) []byte {
	key := sha256.Sum256([]byte("card of " + tenantID))
	return key[:]
}

// addAccount creates an active user with an active PIV factor in tenantID,
// through the node's user and factor services.
func (h *tenantLoginNode) addAccount(ctx context.Context, tenantID string) error {
	ctx = tenant.WithTenantID(ctx, tenantID)
	u, err := h.node.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true,
		Username:             "alice",
		TenantID:             tenantID,
	})
	if err != nil {
		return err
	}
	return h.node.UserAuthFactorService().Add(ctx, u.ID, &auth.AuthFactor{
		ID:         "card-" + tenantID,
		UserID:     u.ID,
		Type:       auth.AuthFactorPIV,
		Credential: tenantLoginKey(tenantID),
	})
}

// createTenant creates tenantID with its account bound by the create.
func (h *tenantLoginNode) createTenant(t *testing.T, tenantID string) {
	t.Helper()
	info, err := h.node.Services().Tenant.CreateTenant(context.Background(), tenantID, tenantID, tenant.IsolationPrefix,
		tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(ctx context.Context, info *tenant.TenantInfo) error {
			return h.addAccount(ctx, info.ID)
		})))
	require.NoError(t, err)
	require.Equal(t, tenant.StatusActive, info.Status)
}

// setStatus moves tenantID to status and requires that its record says so.
func (h *tenantLoginNode) setStatus(t *testing.T, tenantID string, status tenant.Status) {
	t.Helper()
	_, err := h.node.Services().Tenant.UpdateTenant(context.Background(), tenantID, tenant.TenantPatch{Status: &status})
	require.NoError(t, err)
	h.requireStatus(t, tenantID, status)
}

func (h *tenantLoginNode) requireStatus(t *testing.T, tenantID string, status tenant.Status) {
	t.Helper()
	info, err := h.node.Services().Tenant.GetTenant(context.Background(), tenantID)
	require.NoError(t, err)
	require.Equal(t, status, info.Status)
}

// login runs a whole ceremony with a valid proof for tenantID's account, as an
// unauthenticated caller of the node's client.
func (h *tenantLoginNode) login(t *testing.T, tenantID string) (*transport.FinishLoginResponse, error) {
	t.Helper()
	ctx := auth.WithRemoteAddr(context.Background(), "192.0.2.10:40000")
	client := h.node.Client().Login()
	begun, err := client.BeginLogin(ctx, transport.BeginLoginRequest{Type: transport.FactorTypePIV, TenantID: tenantID})
	require.NoError(t, err)
	return client.FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begun.SessionID,
		Type:      transport.FactorTypePIV,
		LookupKey: tenantLoginKey(tenantID),
		Signature: []byte("valid-proof"),
	})
}

// requireLoginRefused requires that a login into tenantID is refused for the
// tenant's status, and that neither the verifier nor the issuer is called.
func (h *tenantLoginNode) requireLoginRefused(t *testing.T, tenantID string, status tenant.Status) {
	t.Helper()
	verified, issued := h.calls()
	fin, err := h.login(t, tenantID)
	require.Nil(t, fin, "an account of a non-active tenant must get no bearer")
	var refused *authmw.TenantNotActiveError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, tenantID, refused.TenantID)
	require.Equal(t, string(status), refused.Status)
	verifiedAfter, issuedAfter := h.calls()
	require.Equal(t, verified, verifiedAfter, "the refused login reached the verifier")
	require.Equal(t, issued, issuedAfter, "the refused login reached the session issuer")
}

// requireLoginSucceeds requires that a login into tenantID, which is active
// again, gets one session. A node answers a tenant's status for up to
// authmw.TenantStatusTTL from its last read, so the refusal may outlast the
// change by that long.
func (h *tenantLoginNode) requireLoginSucceeds(t *testing.T, tenantID string) {
	t.Helper()
	verified, issued := h.calls()
	deadline := time.Now().Add(tenantLoginWait)
	fin, err := h.login(t, tenantID)
	for err != nil {
		var refused *authmw.TenantNotActiveError
		require.ErrorAs(t, err, &refused)
		require.True(t, time.Now().Before(deadline), "the login is still refused: %v", err)
		time.Sleep(authmw.TenantStatusTTL / 4)
		fin, err = h.login(t, tenantID)
	}
	require.NotEmpty(t, fin.Bearer)
	require.Equal(t, tenantID, fin.Identity.TenantID)
	verifiedAfter, issuedAfter := h.calls()
	require.Equal(t, verified+1, verifiedAfter)
	require.Equal(t, issued+1, issuedAfter)
}

// TestFinishLogin_NonActiveTenantRefused: an active account with an active
// factor gets no session while its tenant is in any status but active, and its
// proof is not looked at.
func TestFinishLogin_NonActiveTenantRefused(t *testing.T) {
	forEachTenantLoginNode(t, func(t *testing.T, h *tenantLoginNode) {
		t.Run("suspended", func(t *testing.T) {
			h.createTenant(t, "login-suspended")
			h.setStatus(t, "login-suspended", tenant.StatusSuspended)
			h.requireLoginRefused(t, "login-suspended", tenant.StatusSuspended)
		})
		t.Run("disabled", func(t *testing.T) {
			h.createTenant(t, "login-disabled")
			h.setStatus(t, "login-disabled", tenant.StatusDisabled)
			h.requireLoginRefused(t, "login-disabled", tenant.StatusDisabled)
			h.setStatus(t, "login-disabled", tenant.StatusActive)
			h.requireLoginSucceeds(t, "login-disabled")
		})
		t.Run("provisioning", func(t *testing.T) { requireProvisioningLoginRefused(t, h) })
	})
}

// requireProvisioningLoginRefused holds a real tenant create inside its
// first-admin binder, after the binder made the account, and logs in to the
// tenant before and after the create ends.
func requireProvisioningLoginRefused(t *testing.T, h *tenantLoginNode) {
	t.Helper()
	const tenantID = "login-provisioning"
	bound, release := make(chan struct{}), make(chan struct{})
	releaseBinder := sync.OnceFunc(func() { close(release) })
	defer releaseBinder()

	binder := tenant.FirstAdminBinderFunc(func(ctx context.Context, info *tenant.TenantInfo) error {
		if err := h.addAccount(ctx, info.ID); err != nil {
			return err
		}
		close(bound)
		<-release
		return nil
	})
	created := make(chan error, 1)
	go func() {
		_, err := h.node.Services().Tenant.CreateTenant(context.Background(), tenantID, tenantID,
			tenant.IsolationPrefix, tenant.WithFirstAdmin(binder))
		created <- err
	}()

	select {
	case <-bound:
	case err := <-created:
		require.NoError(t, errors.Join(errors.New("the create ended before its binder waited"), err))
	case <-time.After(tenantLoginWait):
		require.FailNow(t, "the create never reached its binder")
	}
	h.requireStatus(t, tenantID, tenant.StatusProvisioning)
	h.requireLoginRefused(t, tenantID, tenant.StatusProvisioning)

	releaseBinder()
	select {
	case err := <-created:
		require.NoError(t, err)
	case <-time.After(tenantLoginWait):
		require.FailNow(t, "the released create never returned")
	}
	h.requireStatus(t, tenantID, tenant.StatusActive)
	h.requireLoginSucceeds(t, tenantID)
}

// TestFinishLogin_RefusesSuspendedTenant: suspending a tenant ends its
// accounts' logins, and reactivating it brings them back.
func TestFinishLogin_RefusesSuspendedTenant(t *testing.T) {
	forEachTenantLoginNode(t, func(t *testing.T, h *tenantLoginNode) {
		const tenantID = "login-tenant"
		h.createTenant(t, tenantID)
		h.setStatus(t, tenantID, tenant.StatusSuspended)
		h.requireLoginRefused(t, tenantID, tenant.StatusSuspended)
		h.setStatus(t, tenantID, tenant.StatusActive)
		h.requireLoginSucceeds(t, tenantID)
	})
}
