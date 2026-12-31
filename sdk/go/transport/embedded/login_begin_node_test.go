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

package embedded_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// otherLoginTenant is a tenant that holds none of loginTenant's accounts.
const otherLoginTenant = "tenant-b"

// loginProof is the signature the hosted authenticators accept.
var loginProof = []byte("login-proof")

// hostedVerifier is an authenticator the embedding host registers for one
// factor type.
type hostedVerifier struct{ typ transport.FactorType }

func (v hostedVerifier) Type() transport.FactorType { return v.typ }

func (v hostedVerifier) Verify(_ context.Context, factor *auth.AuthFactor, ch transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if factor == nil || factor.RevokedAt != nil {
		return nil, &auth.InvalidFactorError{Reason: "revoked or absent factor"}
	}
	if string(ch.Signature) != string(loginProof) {
		return nil, &auth.InvalidFactorError{Reason: "unexpected signature"}
	}
	return &transport.FactorUsage{}, nil
}

// hostedChallenger is a fido2 authenticator that issues its own challenge and
// keeps every request it was handed.
type hostedChallenger struct {
	hostedVerifier
	mu       sync.Mutex
	requests []transport.LoginChallengeRequest
}

func (c *hostedChallenger) BeginChallenge(_ context.Context, req transport.LoginChallengeRequest) ([]byte, map[string]string, time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requests = append(c.requests, req)
	return []byte("hosted-challenge"), map[string]string{"rp": "example.com"}, time.Time{}, nil
}

// lastRequest returns the last request handed over and how many there were.
func (c *hostedChallenger) lastRequest(t *testing.T) (transport.LoginChallengeRequest, int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.requests, "the challenger was never asked")
	return c.requests[len(c.requests)-1], len(c.requests)
}

// hostedIssuer is the session store of the embedding host.
type hostedIssuer struct {
	mu        sync.Mutex
	issued    int
	refreshed int
	sessions  map[string]*auth.Identity
	refreshes map[string]*auth.Identity
}

func newHostedIssuer() *hostedIssuer {
	return &hostedIssuer{sessions: map[string]*auth.Identity{}, refreshes: map[string]*auth.Identity{}}
}

// mint stores a session of id with a refresh token, both named after suffix.
// The caller holds mu.
func (i *hostedIssuer) mint(id *auth.Identity, suffix string) *transport.Session {
	name := id.TenantID + "-" + id.Subject + suffix
	now := time.Now()
	session := &transport.Session{
		Bearer:           "bearer-" + name,
		ExpiresAt:        now.Add(time.Hour),
		RefreshToken:     "refresh-" + name,
		RefreshExpiresAt: now.Add(24 * time.Hour),
	}
	i.sessions[session.Bearer] = id
	i.refreshes[session.RefreshToken] = id
	return session
}

func (i *hostedIssuer) Issue(_ context.Context, id *auth.Identity) (*transport.Session, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.issued++
	return i.mint(id, ""), nil
}

// Refresh spends refreshToken on a new session of the same identity.
func (i *hostedIssuer) Refresh(_ context.Context, refreshToken string) (*transport.Session, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	id, ok := i.refreshes[refreshToken]
	if !ok {
		return nil, &transport.InvalidBearerError{Reason: "unknown refresh token"}
	}
	delete(i.refreshes, refreshToken)
	i.refreshed++
	return i.mint(id, "-r"+strconv.Itoa(i.refreshed)), nil
}

func (i *hostedIssuer) Resolve(_ context.Context, bearer string) (*auth.Identity, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	id, ok := i.sessions[bearer]
	if !ok {
		return nil, &transport.InvalidBearerError{Reason: "unknown bearer"}
	}
	return id, nil
}

func (i *hostedIssuer) Revoke(_ context.Context, bearer string) error {
	i.mu.Lock()
	defer i.mu.Unlock()
	delete(i.sessions, bearer)
	return nil
}

func (i *hostedIssuer) issuedCount() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.issued
}

// loginHost is a node with what its embedding host adds for a login: a session
// issuer, a fido2 authenticator that issues challenges and a pkcs11 one that
// does not. Its login client is driven with no identity on the context.
type loginHost struct {
	node       *node.Node
	issuer     *hostedIssuer
	challenger *hostedChallenger
}

// forEachLoginHost runs test against a login host over a standalone node and
// over a cluster of one member, each with opts.
func forEachLoginHost(t *testing.T, opts []node.NodeOption, test func(t *testing.T, h *loginHost)) {
	t.Helper()
	for _, raft := range []bool{false, true} {
		name := "standalone"
		if raft {
			name = "raft"
		}
		t.Run(name, func(t *testing.T) { test(t, startLoginHost(t, raft, opts...)) })
	}
}

func startLoginHost(t *testing.T, raft bool, opts ...node.NodeOption) *loginHost {
	t.Helper()
	h := &loginHost{
		issuer:     newHostedIssuer(),
		challenger: &hostedChallenger{hostedVerifier: hostedVerifier{typ: transport.FactorTypeFIDO2}},
	}
	opts = append([]node.NodeOption{
		node.WithNoSyncWrites(),
		node.WithSessionIssuer(h.issuer),
		node.WithLoginFactorVerifier(h.challenger),
		node.WithLoginFactorVerifier(hostedVerifier{typ: transport.FactorTypePKCS11}),
	}, opts...)

	cfg := loginNodeConfig(t, database.BackendPebble)
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Storage.VolumePools = []qrdbconfig.VolumePoolConfig{{Name: "default", Path: t.TempDir()}}
	var err error
	if raft {
		// The host config requires an address; a cluster of one member binds none.
		cfg.Raft.RaftAddress = "127.0.0.1:63921"
		cfg.Raft.ReplicaID = 1
		h.node, err = node.NewClusteredNode(context.Background(), cfg,
			map[uint64]string{cfg.Raft.ReplicaID: cfg.Raft.RaftAddress}, nil, opts...)
	} else {
		h.node, err = node.NewStandaloneNode(context.Background(), cfg, nil, opts...)
	}
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.node.Close()) })
	return h
}

// account creates an active account of tenantID and returns its id.
func (h *loginHost) account(t *testing.T, tenantID, username string, authMethods ...string) uint64 {
	t.Helper()
	u, err := h.node.Services().User.CreateUser(tenant.WithTenantID(context.Background(), tenantID), &user.CreateUserRequest{
		Username:    username,
		Email:       username + "@example.com",
		TenantID:    tenantID,
		AuthMethods: authMethods,
	})
	require.NoError(t, err)
	return u.ID
}

// enroll adds a factor of typ to the account and returns its lookup key.
func (h *loginHost) enroll(t *testing.T, tenantID string, userID uint64, typ auth.AuthFactorType, factorID string) []byte {
	t.Helper()
	credential := sha256.Sum256([]byte(tenantID + "/" + factorID))
	require.NoError(t, h.node.UserAuthFactorService().Add(tenant.WithTenantID(context.Background(), tenantID), userID, &auth.AuthFactor{
		ID:         factorID,
		UserID:     userID,
		Type:       typ,
		Credential: credential[:],
	}))
	return credential[:]
}

// begin opens a fido2 login as an unauthenticated caller and returns the
// answer with what the authenticator was handed.
func (h *loginHost) begin(t *testing.T, tenantID, hint string) (*transport.BeginLoginResponse, transport.LoginChallengeRequest) {
	t.Helper()
	resp, err := h.node.Client().Login().BeginLogin(context.Background(), transport.BeginLoginRequest{
		TenantID: tenantID, Type: transport.FactorTypeFIDO2, Hint: hint,
	})
	require.NoError(t, err)
	req, _ := h.challenger.lastRequest(t)
	return resp, req
}

// login runs a whole ceremony with a valid proof as an unauthenticated caller.
func (h *loginHost) login(t *testing.T, tenantID string, typ transport.FactorType, lookupKey []byte) (*transport.FinishLoginResponse, error) {
	t.Helper()
	client := h.node.Client().Login()
	begun, err := client.BeginLogin(context.Background(), transport.BeginLoginRequest{TenantID: tenantID, Type: typ})
	require.NoError(t, err)
	return client.FinishLogin(context.Background(), transport.FinishLoginRequest{
		SessionID: begun.SessionID, Type: typ, LookupKey: lookupKey, Signature: loginProof,
	})
}

// TestBeginLogin_HandsChallengerAccountFactors: the authenticator gets the
// active factors of its own type the account holds, whether the hint is the
// account's e-mail or its username.
func TestBeginLogin_HandsChallengerAccountFactors(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		alice := h.account(t, loginTenant, "alice")
		credential := h.enroll(t, loginTenant, alice, auth.AuthFactorFIDO2, "kept")
		h.enroll(t, loginTenant, alice, auth.AuthFactorFIDO2, "revoked")
		h.enroll(t, loginTenant, alice, auth.AuthFactorPIV, "card")
		require.NoError(t, h.node.UserAuthFactorService().Remove(
			tenant.WithTenantID(context.Background(), loginTenant), "revoked", false))

		for _, hint := range []string{"alice@example.com", "alice"} {
			_, req := h.begin(t, loginTenant, hint)
			require.Equal(t, loginTenant, req.TenantID, hint)
			require.Equal(t, transport.FactorTypeFIDO2, req.Type, hint)
			require.Equal(t, hint, req.Hint)
			require.Len(t, req.Factors, 1, hint)
			require.Equal(t, "kept", req.Factors[0].ID, hint)
			require.Equal(t, alice, req.Factors[0].UserID, hint)
			require.Equal(t, transport.FactorTypeFIDO2, req.Factors[0].Type, hint)
			require.Equal(t, credential, req.Factors[0].Credential, hint)
			require.Nil(t, req.Factors[0].RevokedAt, hint)
		}
	})
}

// TestBeginLogin_UnknownAndSuspendedGetNoFactors: a hint with nothing to log in
// with still opens a login, and the caller's answer has the shape it has for an
// account that has factors.
func TestBeginLogin_UnknownAndSuspendedGetNoFactors(t *testing.T) {
	forEachLoginHost(t, nil, func(t *testing.T, h *loginHost) {
		alice := h.account(t, loginTenant, "alice")
		h.enroll(t, loginTenant, alice, auth.AuthFactorFIDO2, "alice-key")
		suspended := h.account(t, loginTenant, "sam")
		h.enroll(t, loginTenant, suspended, auth.AuthFactorFIDO2, "sam-key")
		require.NoError(t, h.node.Services().User.SuspendUser(
			tenant.WithTenantID(context.Background(), loginTenant), suspended))
		cardOnly := h.account(t, loginTenant, "carol")
		h.enroll(t, loginTenant, cardOnly, auth.AuthFactorPIV, "carol-card")

		known, req := h.begin(t, loginTenant, "alice")
		require.Len(t, req.Factors, 1, "alice has a factor to hand over")

		for name, tc := range map[string]struct{ tenantID, hint string }{
			"no hint":                   {loginTenant, ""},
			"unknown name":              {loginTenant, "nobody"},
			"unknown e-mail":            {loginTenant, "nobody@example.com"},
			"suspended":                 {loginTenant, "sam@example.com"},
			"no factor of the type":     {loginTenant, "carol"},
			"account of another tenant": {otherLoginTenant, "alice@example.com"},
		} {
			_, before := h.challenger.lastRequest(t)
			resp, req := h.begin(t, tc.tenantID, tc.hint)
			_, after := h.challenger.lastRequest(t)
			require.Equal(t, before+1, after, "%s: the challenger is asked as for any login", name)
			require.Empty(t, req.Factors, name)
			require.Equal(t, tc.tenantID, req.TenantID, name)
			require.Equal(t, tc.hint, req.Hint, name)
			require.Equal(t, known.Nonce, resp.Nonce, name)
			require.Equal(t, known.ChallengeMetadata, resp.ChallengeMetadata, name)
			require.Len(t, resp.SessionID, len(known.SessionID), name)
			require.WithinDuration(t, known.ExpiresAt, resp.ExpiresAt, time.Minute, name)
		}
	})
}

// createStrictLoginTenant creates tenantID in the isolation the node's store
// gives it and opts it into strict isolation.
func createStrictLoginTenant(t *testing.T, n *node.Node, raft bool, tenantID string) {
	t.Helper()
	ctx := context.Background()
	isolation, opts := tenant.IsolationPrefix, []tenant.CreateTenantOption{tenanttest.FirstAdmin()}
	if raft {
		isolation, opts = tenant.IsolationRaft, append(opts, tenant.WithBarrierAutoUnseal(true))
	}
	_, err := n.Services().Tenant.CreateTenant(ctx, tenantID, tenantID, isolation, opts...)
	require.NoError(t, err)
	if raft {
		homes, ok := n.Services().StoreResolver.(tenant.HomeRouter)
		require.True(t, ok, "%T does not route tenant homes", n.Services().StoreResolver)
		require.NoError(t, homes.EnsureHome(ctx, tenantID))
	}
	updated, err := n.Services().Tenant.UpdateTenant(ctx, tenantID, tenant.TenantPatch{
		IsolationPolicy: tenant.TenantIsolationPolicyStrict,
	})
	require.NoError(t, err)
	require.Equal(t, tenant.TenantIsolationPolicyStrict, updated.IsolationPolicy)
}

// TestLogin_StrictTenantNeedsNoPrincipal: an account of a tenant under strict
// isolation logs in on a node that has no service principal, and the factors
// handed over stay inside the tenant the login names.
func TestLogin_StrictTenantNeedsNoPrincipal(t *testing.T) {
	for _, raft := range []bool{false, true} {
		name := "standalone"
		opts := []node.NodeOption{node.WithTenantIsolation()}
		if raft {
			name = "raft"
			opts = append(opts, node.WithDefaultTenantEntitlements(&quota.Entitlements{
				AllowedIsolationModes:     []string{quota.IsolationModeRaft},
				AllowDedicatedRaft:        true,
				AllowSystemManagedBarrier: true,
				AllowedVolumePools:        []string{"default"},
			}))
		}
		t.Run(name, func(t *testing.T) {
			h := startLoginHost(t, raft, opts...)
			if raft {
				pools, ok := h.node.BarrierRegistry().VolumeService()
				require.True(t, ok, "the node attached no volume catalog")
				_, err := pools.CreatePool(context.Background(), volume.CreatePoolRequest{Name: "default"})
				require.NoError(t, err)
			}
			for _, id := range []string{loginTenant, otherLoginTenant} {
				createStrictLoginTenant(t, h.node, raft, id)
			}
			alice := h.account(t, loginTenant, "alice")
			key := h.enroll(t, loginTenant, alice, auth.AuthFactorFIDO2, "alice-key")

			begun, req := h.begin(t, loginTenant, "alice@example.com")
			require.Len(t, req.Factors, 1)
			require.Equal(t, "alice-key", req.Factors[0].ID)
			finished, err := h.node.Client().Login().FinishLogin(context.Background(), transport.FinishLoginRequest{
				SessionID: begun.SessionID, Type: transport.FactorTypeFIDO2, LookupKey: key, Signature: loginProof,
			})
			require.NoError(t, err)
			require.Equal(t, loginTenant, finished.Identity.TenantID)
			require.Equal(t, auth.UserSubject(alice), finished.Identity.Subject)

			_, req = h.begin(t, otherLoginTenant, "alice@example.com")
			require.Empty(t, req.Factors, "the login of another tenant was handed this tenant's factor")
		})
	}
}

// TestLogin_AdmittedUnderRefusingBinder: a host whose binder refuses a call
// without a principal still admits the login itself, and nothing but the login.
func TestLogin_AdmittedUnderRefusingBinder(t *testing.T) {
	errNoPrincipal := errors.New("no principal on the call")
	refuse := embedded.ContextBinder(func(ctx context.Context) (context.Context, error) {
		return ctx, errNoPrincipal
	})
	forEachLoginHost(t, []node.NodeOption{node.WithContextBinder(refuse)}, func(t *testing.T, h *loginHost) {
		alice := h.account(t, loginTenant, "alice")
		key := h.enroll(t, loginTenant, alice, auth.AuthFactorFIDO2, "alice-key")
		ctx := context.Background()

		finished, err := h.login(t, loginTenant, transport.FactorTypeFIDO2, key)
		require.NoError(t, err)
		client := h.node.Client().Login()
		resolved, err := client.ResolveIdentity(ctx, finished.Bearer)
		require.NoError(t, err)
		require.Equal(t, auth.UserSubject(alice), resolved.Subject)
		renewed, err := client.Refresh(ctx, finished.RefreshToken)
		require.NoError(t, err)
		require.NotEmpty(t, renewed.Bearer)
		require.NotEqual(t, finished.Bearer, renewed.Bearer)
		require.NoError(t, client.Logout(ctx, finished.Bearer))
		_, err = client.ResolveIdentity(ctx, finished.Bearer)
		var invalid *transport.InvalidBearerError
		require.ErrorAs(t, err, &invalid)

		_, err = h.node.Client().Users().GetUser(ctx, alice)
		require.ErrorIs(t, err, errNoPrincipal, "a call that is not a login passed the refusing binder")
	})
}
