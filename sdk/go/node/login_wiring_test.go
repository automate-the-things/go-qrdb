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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// principalRoles
// ---------------------------------------------------------------------------

func TestPrincipalRoles_BindingsAppendedAndDeduped(t *testing.T) {
	u := &user.User{
		RoleIDs: []string{"admin", "ops"},
		RoleBindings: []user.RoleBinding{
			{RoleID: "ops", TenantID: "t1"},          // duplicate of RoleIDs entry
			{RoleID: "tenant-admin", TenantID: "t1"}, // new
			{RoleID: "", TenantID: "t1"},             // empty: skipped
		},
	}
	// RoleIDs first, then unique binding refs in order; empties dropped.
	assert.Equal(t, []string{"admin", "ops", "tenant-admin"}, principalRoles(u))
}

func TestPrincipalRoles_Empty(t *testing.T) {
	assert.Nil(t, principalRoles(&user.User{}))
}

// ---------------------------------------------------------------------------
// buildLoginOpts / buildEmbeddedOpts wiring
// ---------------------------------------------------------------------------

// newMemoryNodeWithUser builds an unsealed standalone memory node (which
// always carries a User service via lifecycle.BuildServices) with all
// protocol servers disabled so no ports are bound.
func newMemoryNodeWithUser(t *testing.T, nodeOpts ...NodeOption) *Node {
	t.Helper()
	cfg := qrdbconfig.DefaultConfig()
	// In-memory primary storage; vector storage still requires a disk directory
	// so use t.TempDir() to keep all artifacts inside the test sandbox.
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false

	n, err := NewStandaloneNode(context.Background(), cfg, nil, nodeOpts...)
	require.NoError(t, err)
	require.NotNil(t, n)
	require.NotNil(t, n.Services().User, "memory node must expose a User service")
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func TestBuildEmbeddedOpts_NoUser_SkipsLoginWiring(t *testing.T) {
	// A node whose User service is nil must not wire the login ceremony and
	// must not error.
	n := &Node{}
	svcNode := newMemoryNodeWithUser(t).Services()
	// The same services with no User. A lifecycle.Node is never copied (it
	// owns its closers and the client trust pool slot), so this one is
	// assembled from the running node's handles instead.
	noUser := &lifecycle.Node{
		KV:               svcNode.KV,
		Admin:            svcNode.Admin,
		MVCC:             svcNode.MVCC,
		Batch:            svcNode.Batch,
		Transaction:      svcNode.Transaction,
		Lease:            svcNode.Lease,
		Index:            svcNode.Index,
		TimeSeries:       svcNode.TimeSeries,
		Watch:            svcNode.Watch,
		Lock:             svcNode.Lock,
		Database:         svcNode.Database,
		Vector:           svcNode.Vector,
		Backup:           svcNode.Backup,
		Embedding:        svcNode.Embedding,
		RAG:              svcNode.RAG,
		Role:             svcNode.Role,
		Barrier:          svcNode.Barrier,
		Tenant:           svcNode.Tenant,
		CertProv:         svcNode.CertProv,
		ReplicatedAudit:  svcNode.ReplicatedAudit,
		CertEnrollment:   svcNode.CertEnrollment,
		TenantOnboarding: svcNode.TenantOnboarding,
		Invitations:      svcNode.Invitations,
		DEK:              svcNode.DEK,
	}

	opts, err := n.buildEmbeddedOpts(noUser, nil, false, false)
	require.NoError(t, err)
	require.NotEmpty(t, opts)

	// Constructing a transport from these opts must succeed; FinishLogin must
	// report the resolver is missing (login not wired).
	tp, err := embedded.New(noUser.KV, noUser.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	_, err = tp.LoginClient().FinishLogin(context.Background(), transport.FinishLoginRequest{
		SessionID: "missing",
		Type:      transport.FactorTypePIV,
		LookupKey: []byte("x"),
	})
	var missing *embedded.MissingLoginResolverError
	require.ErrorAs(t, err, &missing)
}

// fakeSessionIssuer is a minimal in-memory SessionIssuer for the ceremony.
type fakeSessionIssuer struct {
	mu        sync.Mutex
	byBearer  map[string]*auth.Identity
	byRefresh map[string]*auth.Identity
	// minted holds every session Issue and Refresh returned, in order.
	minted []transport.Session
	// refreshCalls holds every token Refresh was asked for, in order.
	refreshCalls []string
	seq          int
}

func newFakeSessionIssuer() *fakeSessionIssuer {
	return &fakeSessionIssuer{
		byBearer:  make(map[string]*auth.Identity),
		byRefresh: make(map[string]*auth.Identity),
	}
}

// mint records a session for id under bearer, with a refresh token unique to
// the call. The caller holds f.mu.
func (f *fakeSessionIssuer) mint(bearer string, id *auth.Identity) *transport.Session {
	now := time.Now()
	s := transport.Session{
		Bearer:           bearer,
		ExpiresAt:        now.Add(time.Hour),
		RefreshToken:     fmt.Sprintf("refresh-%d-%s", f.seq, id.Subject),
		RefreshExpiresAt: now.Add(24 * time.Hour),
	}
	f.byBearer[s.Bearer] = id
	f.byRefresh[s.RefreshToken] = id
	f.minted = append(f.minted, s)
	return &s
}

func (f *fakeSessionIssuer) Issue(_ context.Context, id *auth.Identity) (*transport.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	return f.mint("bearer-"+id.Subject, id), nil
}

func (f *fakeSessionIssuer) Refresh(_ context.Context, refreshToken string) (*transport.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshCalls = append(f.refreshCalls, refreshToken)
	id, ok := f.byRefresh[refreshToken]
	if !ok {
		return nil, &transport.InvalidBearerError{Reason: "unknown refresh token"}
	}
	f.seq++
	return f.mint(fmt.Sprintf("bearer-%d-%s", f.seq, id.Subject), id), nil
}

// lastMinted returns the newest session the issuer minted.
func (f *fakeSessionIssuer) lastMinted(t *testing.T) transport.Session {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.minted, "the issuer minted no session")
	return f.minted[len(f.minted)-1]
}

// refreshed returns the tokens Refresh was asked for so far.
func (f *fakeSessionIssuer) refreshed() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.refreshCalls)
}

func (f *fakeSessionIssuer) Resolve(_ context.Context, bearer string) (*auth.Identity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, ok := f.byBearer[bearer]
	if !ok {
		return nil, &transport.InvalidBearerError{Reason: "unknown bearer"}
	}
	return id, nil
}

func (f *fakeSessionIssuer) Revoke(_ context.Context, bearer string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.byBearer, bearer)
	return nil
}

// fakePIVVerifier accepts any non-empty signature for PIV factors.
type fakePIVVerifier struct{}

func (fakePIVVerifier) Type() transport.FactorType { return transport.FactorTypePIV }

func (fakePIVVerifier) Verify(_ context.Context, factor *auth.AuthFactor, ch transport.VerifyChallenge) (*transport.FactorUsage, error) {
	if factor == nil || factor.RevokedAt != nil {
		return nil, &auth.InvalidFactorError{Reason: "revoked or nil factor"}
	}
	if len(ch.Signature) == 0 {
		return nil, &auth.InvalidFactorError{Reason: "empty signature"}
	}
	return nil, nil
}

// TestBuildEmbeddedOpts_WiresFunctionalLoginCeremony proves the end-to-end
// ceremony works through buildEmbeddedOpts: the LoginResolver, UserAuthFactor
// service, injected SessionIssuer, and injected FactorVerifier all flow
// through, and the resolved Identity reflects the qrdb user mapping.
func TestBuildEmbeddedOpts_WiresFunctionalLoginCeremony(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	issuer := newFakeSessionIssuer()

	n := newMemoryNodeWithUser(t,
		WithSessionIssuer(issuer),
		WithLoginFactorVerifier(fakePIVVerifier{}),
	)
	svcNode := n.Services()

	// Create a user whose mapping we assert.
	u, err := svcNode.User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "alice",
		TenantID: "tenant-a",
		RoleIDs:  []string{"admin"},
	})
	require.NoError(t, err)
	require.NotZero(t, u.ID)

	// Build the transport from the node's embedded opts (the path under test).
	opts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	// Enroll a PIV factor for the user via the same transport.
	credential := []byte("piv-credential-id-1234567890")
	require.NoError(t, tp.FactorClient().Enroll(ctx, u.ID, transport.Factor{
		Type:       transport.FactorTypePIV,
		Label:      "yubikey",
		Credential: credential,
	}))

	// Begin + Finish the login ceremony.
	begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{
		Type:     transport.FactorTypePIV,
		TenantID: "tenant-a",
	})
	require.NoError(t, err)
	require.NotEmpty(t, begin.SessionID)

	fin, err := tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begin.SessionID,
		Type:      transport.FactorTypePIV,
		LookupKey: credential, // raw credential; resolver hashes it internally
		Signature: []byte("valid-proof"),
	})
	require.NoError(t, err)
	require.NotEmpty(t, fin.Bearer, "SessionIssuer must mint a bearer")
	require.NotNil(t, fin.Identity)

	// Identity reflects the qrdb user.User -> auth.Principal mapping; the
	// Subject is the immutable user id, never the username.
	assert.Equal(t, auth.UserSubject(u.ID), fin.Identity.Subject)
	assert.Equal(t, "tenant-a", fin.Identity.TenantID)
	assert.Equal(t, []string{"admin"}, fin.Identity.Roles)

	// The bearer resolves back to the same identity via the issuer.
	resolved, err := tp.LoginClient().ResolveIdentity(ctx, fin.Bearer)
	require.NoError(t, err)
	assert.Equal(t, auth.UserSubject(u.ID), resolved.Subject)
}

// recordingHydrator is an embedded.IdentityHydrator that records the
// principals it hydrates and tries to name the account itself.
type recordingHydrator struct {
	principals []auth.Principal
}

func (h *recordingHydrator) Hydrate(_ context.Context, p *auth.Principal, _ *auth.AuthFactor) (*auth.Identity, error) {
	h.principals = append(h.principals, *p)
	return &auth.Identity{Subject: p.Email, TenantID: p.TenantID, Roles: []string{"hydrated"}}, nil
}

func TestWithIdentityHydrator_SubjectIsUserIDAcrossRenameAndEmailChange(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	hyd := &recordingHydrator{}
	n := newMemoryNodeWithUser(t,
		WithSessionIssuer(newFakeSessionIssuer()),
		WithLoginFactorVerifier(fakePIVVerifier{}),
		WithIdentityHydrator(hyd),
	)
	svcNode := n.Services()
	u, err := svcNode.User.CreateUser(ctx, &user.CreateUserRequest{
		Username: "alice",
		Email:    "alice@example.com",
		TenantID: "tenant-a",
	})
	require.NoError(t, err)

	opts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })
	credential := []byte("piv-credential-id-rename")
	require.NoError(t, tp.FactorClient().Enroll(ctx, u.ID, transport.Factor{
		Type:       transport.FactorTypePIV,
		Label:      "yubikey",
		Credential: credential,
	}))

	login := func() *transport.Identity {
		t.Helper()
		begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{
			Type:     transport.FactorTypePIV,
			TenantID: "tenant-a",
		})
		require.NoError(t, err)
		fin, err := tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
			SessionID: begin.SessionID,
			Type:      transport.FactorTypePIV,
			LookupKey: credential,
			Signature: []byte("valid-proof"),
		})
		require.NoError(t, err)
		return fin.Identity
	}

	want := auth.UserSubject(u.ID)
	first := login()
	assert.Equal(t, want, first.Subject, "the Subject is the user id, not the hydrator's choice")
	assert.Equal(t, []string{"hydrated"}, first.Roles, "the injected hydrator assembles the roles")

	_, err = svcNode.User.UpdateUser(ctx, &user.UpdateUserRequest{ID: u.ID, Username: "alice2"})
	require.NoError(t, err)
	assert.Equal(t, want, login().Subject, "a rename must not change the Subject")

	_, err = svcNode.User.UpdateUser(ctx, &user.UpdateUserRequest{ID: u.ID, Email: "alice2@example.com"})
	require.NoError(t, err)
	assert.Equal(t, want, login().Subject, "an email change must not change the Subject")

	// The hydrator saw the account's current name and address each time.
	require.Len(t, hyd.principals, 3)
	assert.Equal(t, "alice", hyd.principals[0].Username)
	assert.Equal(t, "alice2", hyd.principals[1].Username)
	assert.Equal(t, "alice2@example.com", hyd.principals[2].Email)
}

// TestBuildEmbeddedOpts_LoginUnknownFactor_NotFound proves the resolver is
// wired and rejects an unknown credential (the GetUser path is never reached
// because factor lookup fails first — the inverse user-not-found path is
// covered by the resolver's own unit tests in pkg/auth).
func TestBuildEmbeddedOpts_LoginUnknownFactor_NotFound(t *testing.T) {
	ctx := context.Background()
	issuer := newFakeSessionIssuer()
	n := newMemoryNodeWithUser(t, WithSessionIssuer(issuer))
	svcNode := n.Services()

	opts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{
		Type: transport.FactorTypePIV,
	})
	require.NoError(t, err)

	_, err = tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begin.SessionID,
		Type:      transport.FactorTypePIV,
		LookupKey: []byte("no-such-credential"),
	})
	require.Error(t, err, "login against an unknown factor must fail")
}

// ---------------------------------------------------------------------------
// NodeOption accessors
// ---------------------------------------------------------------------------

func TestWithLoginFactorVerifier_Appends(t *testing.T) {
	o := &nodeOptions{}
	WithLoginFactorVerifier(fakePIVVerifier{})(o)
	WithLoginFactorVerifier(fakePIVVerifier{})(o)
	assert.Len(t, o.loginFactorVerifiers, 2)
}

func TestWithLoginFactorVerifier_NilIgnored(t *testing.T) {
	o := &nodeOptions{}
	WithLoginFactorVerifier(nil)(o)
	assert.Empty(t, o.loginFactorVerifiers)
}

// countingHydrator records how often it ran and, when err is set, refuses the
// principal. It is written against the sdk aliases only, the way a composer
// would write it without a pkg/* import, so a test can tell it was the node's
// hydrator that produced the identity and not the default.
type countingHydrator struct {
	calls atomic.Int32
	err   error
}

var _ embedded.IdentityHydrator = (*countingHydrator)(nil)

func (h *countingHydrator) Hydrate(_ context.Context, principal *sdk.Principal, _ *sdk.AuthFactor) (*sdk.Identity, error) {
	h.calls.Add(1)
	if h.err != nil {
		return nil, h.err
	}
	return &sdk.Identity{
		TenantID: principal.TenantID,
		Roles:    append([]string(nil), principal.Roles...),
	}, nil
}

// hydrationRefusedError is what a hydrator returns to abort a login.
type hydrationRefusedError struct{}

func (hydrationRefusedError) Error() string { return "hydrator refused the principal" }

func TestWithIdentityHydrator_NilIgnored(t *testing.T) {
	h := &countingHydrator{}
	o := &nodeOptions{}
	WithIdentityHydrator(h)(o)
	WithIdentityHydrator(nil)(o)
	assert.Same(t, h, o.identityHydrator, "a nil hydrator must not clear one already set")
}

// loginThroughNode enrolls a PIV factor for a fresh user of tenant-a and runs
// the login ceremony through the embedded transport the node's own
// buildEmbeddedOpts composes, which is the path WithIdentityHydrator reaches.
func loginThroughNode(t *testing.T, opts ...NodeOption) (*user.User, *embedded.Transport, *transport.FinishLoginResponse, error) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")

	n := newMemoryNodeWithUser(t, append([]NodeOption{WithSessionIssuer(newFakeSessionIssuer()), WithLoginFactorVerifier(fakePIVVerifier{})}, opts...)...)
	svcNode := n.Services()
	u, err := svcNode.User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "alice",
		TenantID: "tenant-a",
		RoleIDs:  []string{"admin"},
	})
	require.NoError(t, err)

	embOpts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, embOpts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	credential := []byte("piv-credential-hydrator-0001")
	require.NoError(t, tp.FactorClient().Enroll(ctx, u.ID, transport.Factor{
		Type:       transport.FactorTypePIV,
		Label:      "yubikey",
		Credential: credential,
	}))
	begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{
		Type:     transport.FactorTypePIV,
		TenantID: "tenant-a",
	})
	require.NoError(t, err)
	fin, err := tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
		SessionID: begin.SessionID,
		Type:      transport.FactorTypePIV,
		LookupKey: credential,
		Signature: []byte("valid-proof"),
	})
	return u, tp, fin, err
}

func TestBuildEmbeddedOpts_IdentityHydratorRunsOncePerLogin(t *testing.T) {
	h := &countingHydrator{}
	u, tp, fin, err := loginThroughNode(t, WithIdentityHydrator(h))
	require.NoError(t, err)
	require.NotNil(t, fin.Identity)

	want := auth.UserSubject(u.ID)
	assert.Equal(t, int32(1), h.calls.Load(), "the node's hydrator must run exactly once per login")
	assert.Equal(t, want, fin.Identity.Subject, "the login Subject is the user id, whatever the hydrator returns")
	assert.Equal(t, "tenant-a", fin.Identity.TenantID)

	// The bearer carries the hydrated identity, not a re-derived one.
	resolved, err := tp.LoginClient().ResolveIdentity(context.Background(), fin.Bearer)
	require.NoError(t, err)
	assert.Equal(t, want, resolved.Subject)
}

func TestBuildEmbeddedOpts_IdentityHydratorErrorAbortsLogin(t *testing.T) {
	h := &countingHydrator{err: hydrationRefusedError{}}
	_, _, fin, err := loginThroughNode(t, WithIdentityHydrator(h))
	require.ErrorIs(t, err, hydrationRefusedError{})
	assert.Nil(t, fin, "no bearer may be issued when the hydrator refuses")
	assert.Equal(t, int32(1), h.calls.Load())
}

func TestBuildEmbeddedOpts_NoIdentityHydratorSubjectIsUserID(t *testing.T) {
	u, _, fin, err := loginThroughNode(t)
	require.NoError(t, err)
	require.NotNil(t, fin.Identity)
	assert.Equal(t, auth.UserSubject(u.ID), fin.Identity.Subject)
	assert.NotEqual(t, "alice", fin.Identity.Subject, "the username is never the login Subject")
}

// TestBuildEmbeddedOpts_LoginNoVerifier_FailsClosed (#1803): a node whose
// host registered no factor verifier refuses every factor login that
// carries no verifiable proof, and issues no session.
func TestBuildEmbeddedOpts_LoginNoVerifier_FailsClosed(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	issuer := newFakeSessionIssuer()
	n := newMemoryNodeWithUser(t, WithSessionIssuer(issuer))
	svcNode := n.Services()
	u, err := svcNode.User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "alice",
		TenantID: "tenant-a",
		RoleIDs:  []string{"admin"},
	})
	require.NoError(t, err)
	opts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	for _, ft := range []transport.FactorType{transport.FactorTypeMTLS, transport.FactorTypeFIDO2, transport.FactorTypePIV, transport.FactorTypePKCS11} {
		t.Run(string(ft), func(t *testing.T) {
			credential := []byte("failclosed-credential-" + string(ft))
			require.NoError(t, tp.FactorClient().Enroll(ctx, u.ID, transport.Factor{
				Type:       ft,
				Label:      "token",
				Credential: credential,
			}))
			begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{Type: ft, TenantID: "tenant-a"})
			require.NoError(t, err)
			fin, err := tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
				SessionID: begin.SessionID,
				Type:      ft,
				LookupKey: credential,
			})
			require.Error(t, err, "a login with no verifiable proof must be refused")
			require.Nil(t, fin)
		})
	}
}

// TestBuildEmbeddedOpts_LoginNoVerifier_FailsClosed_Raft is the raft-mode
// twin of TestBuildEmbeddedOpts_LoginNoVerifier_FailsClosed (ruling 1350:
// every feature is tested standalone and raft). On a clustered node, an
// mtls, fido2, piv or pkcs11 login with no verifiable proof is refused and
// mints no bearer.
func TestBuildEmbeddedOpts_LoginNoVerifier_FailsClosed_Raft(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "tenant-a")
	issuer := newFakeSessionIssuer()
	n, err := NewClusteredNode(context.Background(), newRaftIsolationConfig(t), raftMembers(), nil,
		WithSessionIssuer(issuer),
		WithNoSyncWrites(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	svcNode := n.Services()
	require.NotNil(t, svcNode.User, "raft node must expose a User service")
	u, err := svcNode.User.CreateUser(ctx, &user.CreateUserRequest{WithoutEmailLoginKey: true,
		Username: "alice",
		TenantID: "tenant-a",
		RoleIDs:  []string{"admin"},
	})
	require.NoError(t, err)
	opts, err := n.buildEmbeddedOpts(svcNode, nil, false, false)
	require.NoError(t, err)
	tp, err := embedded.New(svcNode.KV, svcNode.Admin, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tp.Close() })

	for _, ft := range []transport.FactorType{transport.FactorTypeMTLS, transport.FactorTypeFIDO2, transport.FactorTypePIV, transport.FactorTypePKCS11} {
		t.Run(string(ft), func(t *testing.T) {
			credential := []byte("failclosed-raft-credential-" + string(ft))
			require.NoError(t, tp.FactorClient().Enroll(ctx, u.ID, transport.Factor{
				Type:       ft,
				Label:      "token",
				Credential: credential,
			}))
			begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{Type: ft, TenantID: "tenant-a"})
			require.NoError(t, err)
			fin, err := tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
				SessionID: begin.SessionID,
				Type:      ft,
				LookupKey: credential,
			})
			require.Error(t, err, "a raft-mode login with no verifiable proof must be refused")
			require.Nil(t, fin, "a refused login must mint no bearer")
		})
	}
	issuer.mu.Lock()
	defer issuer.mu.Unlock()
	require.Zero(t, issuer.seq, "the session issuer must never be asked for a bearer")
}
