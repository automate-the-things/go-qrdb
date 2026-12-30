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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const passkeyAAGUID = "2fc0579f811347eab116bb5a8db9202a"

// passkey is one authenticator's key pair.
type passkey struct {
	key *ecdsa.PrivateKey
	pub []byte
}

func newPasskey(t *testing.T) *passkey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	pub, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	require.NoError(t, err)
	return &passkey{key: key, pub: pub}
}

func (p *passkey) credential() []byte {
	sum := sha256.Sum256(p.pub)
	return sum[:]
}

// passkeyAnswer is the response passkeyEnroller verifies.
type passkeyAnswer struct {
	PublicKey []byte
	Signature []byte
}

// answer presents p's public key with a signature over challenge by signer.
func (p *passkey) answer(t *testing.T, signer *passkey, challenge []byte) []byte {
	t.Helper()
	digest := sha256.Sum256(challenge)
	sig, err := ecdsa.SignASN1(rand.Reader, signer.key, digest[:])
	require.NoError(t, err)
	out, err := json.Marshal(passkeyAnswer{PublicKey: p.pub, Signature: sig})
	require.NoError(t, err)
	return out
}

var errPasskeyRejected = errors.New("passkey answer rejected")

// passkeyEnroller is the host's enroller: it issues a random challenge with a
// ceremony id as its server state, and records a key that signed a challenge
// it issued under that state.
type passkeyEnroller struct {
	factorType transport.FactorType

	mu         sync.Mutex
	recordType auth.AuthFactorType // the type of the records it returns
	hold       func() error        // runs inside VerifyEnrollment, without mu
	ceremonies map[string]string   // hex challenge -> ceremony id
	begun      []transport.EnrollSubject
	verified   []transport.EnrollSubject
	proofs     []transport.EnrollmentProof
	challenge  []byte            // the last slice BeginEnrollment returned
	metadata   map[string]string // the last map BeginEnrollment returned
}

func newPasskeyEnroller(factorType transport.FactorType) *passkeyEnroller {
	return &passkeyEnroller{factorType: factorType, recordType: auth.AuthFactorFIDO2, ceremonies: map[string]string{}}
}

func (e *passkeyEnroller) Type() transport.FactorType { return e.factorType }

func (e *passkeyEnroller) BeginEnrollment(_ context.Context, subject transport.EnrollSubject) ([]byte, map[string]string, time.Time, error) {
	challenge := make([]byte, 32)
	if _, err := rand.Read(challenge); err != nil {
		return nil, nil, time.Time{}, err
	}
	ceremony := uuid.NewString()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ceremonies[hex.EncodeToString(challenge)] = ceremony
	e.begun = append(e.begun, subject)
	e.challenge, e.metadata = challenge, map[string]string{"ceremony": ceremony}
	return e.challenge, e.metadata, time.Time{}, nil
}

func (e *passkeyEnroller) VerifyEnrollment(_ context.Context, subject transport.EnrollSubject, proof transport.EnrollmentProof) (*auth.AuthFactor, auth.VerifiedAttestation, error) {
	e.mu.Lock()
	e.verified = append(e.verified, subject)
	e.proofs = append(e.proofs, proof)
	ceremony, issued := e.ceremonies[hex.EncodeToString(proof.Challenge)]
	recordType, hold := e.recordType, e.hold
	e.mu.Unlock()
	if hold != nil {
		if err := hold(); err != nil {
			return nil, auth.VerifiedAttestation{}, err
		}
	}
	if !issued || !maps.Equal(proof.ChallengeMetadata, map[string]string{"ceremony": ceremony}) {
		return nil, auth.VerifiedAttestation{}, errPasskeyRejected
	}
	var answer passkeyAnswer
	if err := json.Unmarshal(proof.Response, &answer); err != nil {
		return nil, auth.VerifiedAttestation{}, err
	}
	parsed, err := x509.ParsePKIXPublicKey(answer.PublicKey)
	if err != nil {
		return nil, auth.VerifiedAttestation{}, err
	}
	pub, ok := parsed.(*ecdsa.PublicKey)
	digest := sha256.Sum256(proof.Challenge)
	if !ok || !ecdsa.VerifyASN1(pub, digest[:], answer.Signature) {
		return nil, auth.VerifiedAttestation{}, errPasskeyRejected
	}
	credential := sha256.Sum256(answer.PublicKey)
	return &auth.AuthFactor{
		Type:       recordType,
		Label:      "phone",
		Credential: credential[:],
		Metadata: map[string]string{
			auth.MetadataPasskeyPublicKey: base64.RawURLEncoding.EncodeToString(answer.PublicKey),
			auth.MetadataPasskeyFlags:     "69",
			auth.MetadataPasskeySignCount: "0",
		},
	}, auth.VerifiedAttestation{Level: auth.AttestationLevelHardware, AAGUID: passkeyAAGUID}, nil
}

func (e *passkeyEnroller) set(change func(*passkeyEnroller)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	change(e)
}

// calls returns how often each half was called.
func (e *passkeyEnroller) calls() (begun, verified int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.begun), len(e.verified)
}

// switchedTrail is an audit ring that refuses events while failing is set.
type switchedTrail struct {
	*audit.RingBuffer
	failing atomic.Bool
}

var errTrailDown = errors.New("audit sink down")

func (s *switchedTrail) Emit(ctx context.Context, ev audit.AuditEvent) error {
	if s.failing.Load() {
		return errTrailDown
	}
	return s.RingBuffer.Emit(ctx, ev)
}

func (s *switchedTrail) EmitOnce(ctx context.Context, ev audit.AuditEvent, attr string) (bool, error) {
	if s.failing.Load() {
		return false, errTrailDown
	}
	return s.RingBuffer.EmitOnce(ctx, ev, attr)
}

var redeemTenants = []string{"acme", "globex"}

// redeemNode is a node whose host enrolls passkeys, with the redeemTenants.
type redeemNode struct {
	n     *Node
	trail *switchedTrail
}

// eachRedeemMode runs test on a standalone and on a raft node.
func eachRedeemMode(t *testing.T, test func(t *testing.T, build func(opts ...NodeOption) *redeemNode)) {
	t.Helper()
	limit := qrdbconfig.RatePolicyConfig{RatePerSecond: 1000, Burst: 1000}
	run := func(name string, start func(t *testing.T, serverOpts []server.ServerOption, opts []NodeOption) (*Node, error)) {
		t.Run(name, func(t *testing.T) {
			test(t, func(opts ...NodeOption) *redeemNode {
				t.Helper()
				trail := &switchedTrail{RingBuffer: audit.NewRingBuffer(4096)}
				n, err := start(t, []server.ServerOption{server.WithAuditLogger(trail)}, opts)
				require.NoError(t, err)
				t.Cleanup(func() { _ = n.Close() })
				for _, id := range redeemTenants {
					_, err := n.Services().Tenant.CreateTenant(context.Background(), id, id, tenant.IsolationPrefix, tenanttest.FirstAdmin())
					require.NoError(t, err)
				}
				return &redeemNode{n: n, trail: trail}
			})
		})
	}
	run("standalone", func(t *testing.T, serverOpts []server.ServerOption, opts []NodeOption) (*Node, error) {
		cfg := qrdbconfig.DefaultConfig()
		cfg.Raft.DataDir = t.TempDir()
		cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
		cfg.Protocols.REST = false
		cfg.Protocols.GRPC = false
		cfg.Protocols.QUIC = false
		cfg.Protocols.Unix = false
		cfg.Protocols.MCP = false
		cfg.Auth.InvitationRedeemLimit = qrdbconfig.InvitationRedeemLimitConfig{PerSource: limit, PerTenant: limit}
		return NewStandaloneNode(context.Background(), cfg, serverOpts, opts...)
	})
	run("raft", func(t *testing.T, serverOpts []server.ServerOption, opts []NodeOption) (*Node, error) {
		cfg := newRaftIsolationConfig(t)
		cfg.Auth.InvitationRedeemLimit = qrdbconfig.InvitationRedeemLimitConfig{PerSource: limit, PerTenant: limit}
		return NewClusteredNode(context.Background(), cfg, raftMembers(), serverOpts, append([]NodeOption{
			WithTenantIsolation(),
			WithDefaultTenantEntitlements(raftEntitlements()),
			WithNoSyncWrites(),
		}, opts...)...)
	})
}

func tenantAdmin(tenantID string) context.Context {
	return auth.WithIdentity(tenant.WithTenantID(context.Background(), tenantID), &auth.Identity{Subject: "admin", TenantID: tenantID})
}

func (r *redeemNode) invite(t *testing.T, tenantID, username string) *service.Invitation {
	t.Helper()
	inv, err := r.n.Services().Invitations.InviteUser(tenantAdmin(tenantID), &service.InviteUserRequest{
		TenantID: tenantID, Username: username, Email: username + "@example.com",
	})
	require.NoError(t, err)
	return inv
}

func (r *redeemNode) begin(tenantID, token string) (*transport.EnrollmentChallenge, error) {
	return r.n.Client().Invitations().BeginRedeemInvitationWithFactor(context.Background(), &transport.BeginRedeemInvitationFactorRequest{
		TenantID: tenantID, Token: token, Type: transport.FactorTypeFIDO2,
	})
}

func (r *redeemNode) mustBegin(t *testing.T, inv *service.Invitation) *transport.EnrollmentChallenge {
	t.Helper()
	challenge, err := r.begin(inv.TenantID, inv.Token)
	require.NoError(t, err)
	return challenge
}

func (r *redeemNode) redeem(tenantID, token string, answer transport.EnrollmentResponse) (*transport.AuthFactorAddResponse, error) {
	return r.n.Client().Invitations().RedeemInvitationWithFactor(context.Background(), &transport.RedeemInvitationFactorRequest{
		TenantID: tenantID, Token: token, Factor: answer,
	})
}

// valid is p's valid answer to challenge.
func (p *passkey) valid(t *testing.T, challenge *transport.EnrollmentChallenge) transport.EnrollmentResponse {
	t.Helper()
	return transport.EnrollmentResponse{SessionID: challenge.SessionID, Response: p.answer(t, p, challenge.Challenge)}
}

func (r *redeemNode) account(t *testing.T, inv *service.Invitation) *user.User {
	t.Helper()
	u, err := r.n.Services().User.GetUser(tenantAdmin(inv.TenantID), inv.UserID)
	require.NoError(t, err)
	return u
}

func (r *redeemNode) factors(t *testing.T, inv *service.Invitation) []*auth.AuthFactor {
	t.Helper()
	factors, err := r.n.Services().UserAuthFactor.List(tenantAdmin(inv.TenantID), inv.UserID)
	require.NoError(t, err)
	return factors
}

// factorStore is the prefix of tenantID's factor store.
func factorStore(tenantID string) string { return tenant.IdentityNamespace(tenantID) + "__sys:auth/" }

// factorKeys returns every key of both tenants' factor stores: records,
// indexes and lookups.
func (r *redeemNode) factorKeys(t *testing.T) []string {
	t.Helper()
	var all []string
	for _, tenantID := range redeemTenants {
		keys, err := r.n.Services().KV.ListAll(context.Background(), factorStore(tenantID))
		require.NoError(t, err)
		all = append(all, keys...)
	}
	slices.Sort(all)
	return all
}

// requireUntouched fails unless inv's account is pending without a factor and
// the factor store holds exactly the keys before.
func (r *redeemNode) requireUntouched(t *testing.T, inv *service.Invitation, before []string) {
	t.Helper()
	require.Equal(t, user.LifecyclePending, r.account(t, inv).Lifecycle)
	require.Empty(t, r.factors(t, inv))
	require.Equal(t, before, r.factorKeys(t))
}

// requireRedeems redeems inv with a fresh session and a new passkey, and
// returns the answer.
func (r *redeemNode) requireRedeems(t *testing.T, inv *service.Invitation) *transport.AuthFactorAddResponse {
	t.Helper()
	key := newPasskey(t)
	out, err := r.redeem(inv.TenantID, inv.Token, key.valid(t, r.mustBegin(t, inv)))
	require.NoError(t, err)
	require.Equal(t, user.LifecycleActive, r.account(t, inv).Lifecycle)
	factors := r.factors(t, inv)
	require.Len(t, factors, 1)
	require.Equal(t, key.credential(), factors[0].Credential)
	require.Equal(t, factors[0].ID, out.Factor.ID)
	require.Contains(t, r.factorKeys(t), factorStore(inv.TenantID)+"factors/"+out.Factor.ID, "the scan does not see the factor store")
	return out
}

func requireOpaque(t *testing.T, err error) {
	t.Helper()
	var invalid *service.InvitationInvalidError
	require.ErrorAs(t, err, &invalid)
}

func requireUnsupported(t *testing.T, err error, factorType transport.FactorType) {
	t.Helper()
	var unsupported *transport.FactorTypeUnsupportedError
	require.ErrorAs(t, err, &unsupported)
	require.Equal(t, string(factorType), unsupported.Type)
}

func TestRedeemWithFactor_ActivatesPendingOnce(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		r := build(WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2)))
		inv := r.invite(t, "acme", "bob")
		require.Equal(t, user.LifecyclePending, r.account(t, inv).Lifecycle)

		key := newPasskey(t)
		answer := key.valid(t, r.mustBegin(t, inv))
		out, err := r.redeem("acme", inv.Token, answer)
		require.NoError(t, err)

		require.Equal(t, user.LifecycleActive, r.account(t, inv).Lifecycle)
		factors := r.factors(t, inv)
		require.Len(t, factors, 1)
		assert.Equal(t, auth.AuthFactorFIDO2, factors[0].Type)
		assert.Equal(t, key.credential(), factors[0].Credential)
		assert.Equal(t, "self", factors[0].CreatedBy)
		assert.Equal(t, string(auth.AttestationLevelHardware), factors[0].Metadata[auth.MetadataAttestLevel])
		assert.Equal(t, factors[0].ID, out.Factor.ID)
		assert.Equal(t, "self", out.Factor.CreatedBy)
		version, err := r.n.Services().UserAuthFactor.FactorSetVersion(tenantAdmin("acme"), inv.UserID)
		require.NoError(t, err)
		assert.NotZero(t, version)
		assert.Equal(t, version, out.FactorSetVersion)

		enrolled := slices.DeleteFunc(r.trail.Snapshot(), func(ev audit.AuditEvent) bool { return ev.Action != service.ActionFactorEnroll })
		require.NotEmpty(t, enrolled, "the trail holds no %s", service.ActionFactorEnroll)
		for _, ev := range enrolled {
			assert.Equal(t, "acme", ev.TenantID)
		}

		before := r.factorKeys(t)
		_, err = r.begin("acme", inv.Token)
		requireOpaque(t, err)
		_, err = r.redeem("acme", inv.Token, answer)
		requireOpaque(t, err)
		require.Equal(t, before, r.factorKeys(t))
		require.Len(t, r.factors(t, inv), 1)
	})
}

func TestRedeemWithFactor_ActiveAccountRefused(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		enroller := newPasskeyEnroller(transport.FactorTypeFIDO2)
		r := build(WithFactorEnroller(enroller))
		inv := r.invite(t, "acme", "bob")
		open := r.mustBegin(t, inv)
		_, err := user.ActivatePendingOn(tenantAdmin("acme"), r.n.Services().User, inv.UserID)
		require.NoError(t, err)
		record, keys := r.account(t, inv), r.factorKeys(t)
		require.Equal(t, user.LifecycleActive, record.Lifecycle)

		_, err = r.begin("acme", inv.Token)
		requireOpaque(t, err)
		_, err = r.redeem("acme", inv.Token, newPasskey(t).valid(t, open))
		requireOpaque(t, err)

		begun, verified := enroller.calls()
		assert.Equal(t, 1, begun, "only the begin before the activation reaches the enroller")
		assert.Zero(t, verified)
		assert.Equal(t, record, r.account(t, inv))
		assert.Empty(t, r.factors(t, inv))
		assert.Equal(t, keys, r.factorKeys(t))
	})
}

func TestRedeemWithFactor_AccountWithFactorRefused(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		r := build(WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2)))
		inv := r.invite(t, "acme", "bob")
		require.NoError(t, r.n.Services().UserAuthFactor.Add(tenantAdmin("acme"), inv.UserID, &auth.AuthFactor{
			Type: auth.AuthFactorFIDO2, Credential: newPasskey(t).credential(), CreatedBy: "admin",
		}))
		held, keys := r.factors(t, inv), r.factorKeys(t)
		require.Len(t, held, 1)

		_, err := r.redeem("acme", inv.Token, newPasskey(t).valid(t, r.mustBegin(t, inv)))
		requireOpaque(t, err)

		assert.Equal(t, user.LifecyclePending, r.account(t, inv).Lifecycle)
		assert.Equal(t, held, r.factors(t, inv))
		assert.Equal(t, keys, r.factorKeys(t))
		r.mustBegin(t, inv)
	})
}

func TestRedeemWithFactor_OtherTenantRefused(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		r := build(WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2)))
		bob, gus := r.invite(t, "acme", "bob"), r.invite(t, "globex", "gus")
		keys := r.factorKeys(t)

		_, crossed := r.begin("globex", bob.Token)
		requireOpaque(t, crossed)
		_, unknown := r.begin("globex", "no-such-token")
		requireOpaque(t, unknown)
		assert.Equal(t, unknown.Error(), crossed.Error())

		_, err := r.redeem("globex", bob.Token, newPasskey(t).valid(t, r.mustBegin(t, gus)))
		requireOpaque(t, err)
		r.requireUntouched(t, bob, keys)
		r.requireUntouched(t, gus, keys)
		r.requireRedeems(t, bob)
	})
}

func TestRedeemWithFactor_TwoAtOnceOneWins(t *testing.T) {
	const contenders = 6
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		enroller := newPasskeyEnroller(transport.FactorTypeFIDO2)
		r := build(WithFactorEnroller(enroller))
		inv := r.invite(t, "acme", "bob")
		before := r.factorKeys(t)

		answers := make([]transport.EnrollmentResponse, contenders)
		for i := range answers {
			answers[i] = newPasskey(t).valid(t, r.mustBegin(t, inv))
		}

		// Every contender passes each check before any of them writes.
		var arrived atomic.Int32
		all := make(chan struct{})
		enroller.set(func(e *passkeyEnroller) {
			e.hold = func() error {
				if arrived.Add(1) == contenders {
					close(all)
				}
				select {
				case <-all:
					return nil
				case <-time.After(10 * time.Second):
					t.Errorf("only %d of %d contenders reached the enroller", arrived.Load(), contenders)
					return errPasskeyRejected
				}
			}
		})
		results, errs := make([]*transport.AuthFactorAddResponse, contenders), make([]error, contenders)
		var wg sync.WaitGroup
		for i := range answers {
			wg.Go(func() { results[i], errs[i] = r.redeem("acme", inv.Token, answers[i]) })
		}
		wg.Wait()

		_, verified := enroller.calls()
		require.Equal(t, contenders, verified)
		var winner *transport.AuthFactorAddResponse
		for i, err := range errs {
			if err == nil {
				require.Nil(t, winner, "two redemptions of one token succeeded")
				winner = results[i]
				continue
			}
			requireOpaque(t, err)
		}
		require.NotNil(t, winner, "no redemption succeeded: %v", errs)
		require.Equal(t, user.LifecycleActive, r.account(t, inv).Lifecycle)
		factors := r.factors(t, inv)
		require.Len(t, factors, 1)
		require.Equal(t, winner.Factor.ID, factors[0].ID)
		r.requireOnlyFactorOf(t, before, inv.UserID, winner.Factor.ID)
	})
}

// requireOnlyFactorOf fails unless each key the factor store gained since
// before belongs to factorID or is the user's factor-set version.
func (r *redeemNode) requireOnlyFactorOf(t *testing.T, before []string, userID uint64, factorID string) {
	t.Helper()
	gained := slices.DeleteFunc(r.factorKeys(t), func(key string) bool { return slices.Contains(before, key) })
	require.Contains(t, gained, factorStore("acme")+"factors/"+factorID, "the scan does not see the factor store")
	for _, key := range gained {
		value, err := r.n.Services().KV.Get(context.Background(), key)
		require.NoError(t, err)
		if strings.Contains(key, factorID) || strings.Contains(string(value), factorID) {
			continue
		}
		require.True(t, strings.Contains(key, strconv.FormatUint(userID, 10)) && !strings.Contains(key, "/factors/"),
			"the factor store holds %s of another redemption", key)
	}
}

func TestRedeemWithFactor_AuditFailureWritesNothing(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		r := build(WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2)))
		inv := r.invite(t, "acme", "bob")
		keys := r.factorKeys(t)
		answer := newPasskey(t).valid(t, r.mustBegin(t, inv))

		r.trail.failing.Store(true)
		_, err := r.redeem("acme", inv.Token, answer)
		r.trail.failing.Store(false)
		var refused *audit.GateError
		require.ErrorAs(t, err, &refused)
		r.requireUntouched(t, inv, keys)
		r.requireRedeems(t, inv)
	})
}

func TestRedeemWithFactor_ProofOfPossessionRequired(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		r := build(WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2)))
		other := r.invite(t, "acme", "other")

		for i, tc := range []struct {
			name   string
			answer func(t *testing.T, inv *service.Invitation, key *passkey) transport.EnrollmentResponse
		}{
			{"signed by another key", func(t *testing.T, inv *service.Invitation, key *passkey) transport.EnrollmentResponse {
				c := r.mustBegin(t, inv)
				return transport.EnrollmentResponse{SessionID: c.SessionID, Response: key.answer(t, newPasskey(t), c.Challenge)}
			}},
			{"another session's challenge", func(t *testing.T, inv *service.Invitation, key *passkey) transport.EnrollmentResponse {
				a, b := r.mustBegin(t, inv), r.mustBegin(t, inv)
				return transport.EnrollmentResponse{SessionID: b.SessionID, Response: key.answer(t, key, a.Challenge)}
			}},
			{"another invitee's session", func(t *testing.T, _ *service.Invitation, key *passkey) transport.EnrollmentResponse {
				return key.valid(t, r.mustBegin(t, other))
			}},
			{"a used session", func(t *testing.T, inv *service.Invitation, key *passkey) transport.EnrollmentResponse {
				c := r.mustBegin(t, inv)
				_, err := r.redeem("acme", inv.Token, transport.EnrollmentResponse{SessionID: c.SessionID, Response: key.answer(t, newPasskey(t), c.Challenge)})
				requireOpaque(t, err)
				return key.valid(t, c)
			}},
			{"an unknown session", func(t *testing.T, inv *service.Invitation, key *passkey) transport.EnrollmentResponse {
				answer := key.valid(t, r.mustBegin(t, inv))
				answer.SessionID = uuid.NewString()
				return answer
			}},
			{"another session's challenge and ceremony", func(t *testing.T, inv *service.Invitation, key *passkey) transport.EnrollmentResponse {
				a, b := r.mustBegin(t, inv), r.mustBegin(t, inv)
				answer := key.valid(t, a)
				answer.SessionID, answer.MethodMetadata = b.SessionID, maps.Clone(a.ChallengeMetadata)
				return answer
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				inv := r.invite(t, "acme", "invitee-"+strconv.Itoa(i))
				keys := r.factorKeys(t)
				_, err := r.redeem("acme", inv.Token, tc.answer(t, inv, newPasskey(t)))
				requireOpaque(t, err)
				r.requireUntouched(t, inv, keys)
				r.requireRedeems(t, inv)
			})
		}

		t.Run("an empty response or session", func(t *testing.T) {
			keys := r.factorKeys(t)
			answer := newPasskey(t).valid(t, r.mustBegin(t, other))
			for _, incomplete := range []transport.EnrollmentResponse{{SessionID: answer.SessionID}, {Response: answer.Response}} {
				_, err := r.redeem("acme", other.Token, incomplete)
				var refused *transport.FactorVerificationError
				require.ErrorAs(t, err, &refused)
			}
			r.requireUntouched(t, other, keys)
			r.requireRedeems(t, other)
		})
	})
}

func TestRedeemWithFactor_Fido2Only(t *testing.T) {
	others := []transport.FactorType{transport.FactorTypeMTLS, transport.FactorTypePIV, transport.FactorTypePKCS11}
	refuseOthers := func(t *testing.T, r *redeemNode) {
		t.Helper()
		inv := r.invite(t, "acme", "bob")
		keys := r.factorKeys(t)
		for _, factorType := range others {
			_, err := r.n.Client().Invitations().BeginRedeemInvitationWithFactor(context.Background(), &transport.BeginRedeemInvitationFactorRequest{
				TenantID: "acme", Token: inv.Token, Type: factorType,
			})
			requireUnsupported(t, err, factorType)
		}
		r.requireUntouched(t, inv, keys)
		r.requireRedeems(t, inv)
	}
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		enroller := newPasskeyEnroller(transport.FactorTypeFIDO2)
		r := build(WithFactorEnroller(enroller))
		refuseOthers(t, r)

		// A fido2 enroller cannot record another type either.
		inv := r.invite(t, "acme", "carol")
		keys := r.factorKeys(t)
		enroller.set(func(e *passkeyEnroller) { e.recordType = auth.AuthFactorMTLS })
		_, err := r.redeem("acme", inv.Token, newPasskey(t).valid(t, r.mustBegin(t, inv)))
		requireOpaque(t, err)
		r.requireUntouched(t, inv, keys)
		enroller.set(func(e *passkeyEnroller) { e.recordType = auth.AuthFactorFIDO2 })
		r.requireRedeems(t, inv)
	})
	t.Run("with enrollers of the other types", func(t *testing.T) {
		eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
			opts := []NodeOption{WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2))}
			enrollers := make([]*passkeyEnroller, 0, len(others))
			for _, factorType := range others {
				enrollers = append(enrollers, newPasskeyEnroller(factorType))
				opts = append(opts, WithFactorEnroller(enrollers[len(enrollers)-1]))
			}
			refuseOthers(t, build(opts...))
			for _, e := range enrollers {
				begun, verified := e.calls()
				assert.Zero(t, begun+verified, "the %s enroller was called", e.factorType)
			}
		})
	})
}

func TestRedeemWithFactor_EnrollerVerifiesFactor(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		enroller := newPasskeyEnroller(transport.FactorTypeFIDO2)
		r := build(WithFactorEnroller(enroller), WithFactorEnroller(nil))
		inv := r.invite(t, "acme", "bob")

		_, err := r.begin("acme", "no-such-token")
		requireOpaque(t, err)
		_, err = r.redeem("acme", "no-such-token", transport.EnrollmentResponse{SessionID: "s", Response: []byte("r")})
		requireOpaque(t, err)
		begun, verified := enroller.calls()
		require.Zero(t, begun+verified, "an unknown token reached the enroller")

		challenge := r.mustBegin(t, inv)
		issued, metadata := slices.Clone(challenge.Challenge), maps.Clone(challenge.ChallengeMetadata)
		key := newPasskey(t)
		answer := key.valid(t, challenge)
		answer.MethodMetadata = map[string]string{"ceremony": "forged", "origin": "app"}
		sent := maps.Clone(answer.MethodMetadata)
		clear(challenge.Challenge)
		challenge.ChallengeMetadata["ceremony"] = "changed by the caller"
		enroller.set(func(e *passkeyEnroller) {
			clear(e.challenge)
			e.metadata["ceremony"] = "changed by the enroller"
		})
		out, err := r.redeem("acme", inv.Token, answer)
		require.NoError(t, err)

		subject := transport.EnrollSubject{TenantID: "acme", UserID: inv.UserID, Username: "bob"}
		require.Equal(t, []transport.EnrollSubject{subject}, enroller.begun)
		require.Equal(t, []transport.EnrollSubject{subject}, enroller.verified)
		require.Equal(t, []transport.EnrollmentProof{{
			Type: transport.FactorTypeFIDO2, Challenge: issued, ChallengeMetadata: metadata,
			Response: answer.Response, MethodMetadata: sent,
		}}, enroller.proofs)

		factors := r.factors(t, inv)
		require.Len(t, factors, 1)
		stored := factors[0]
		assert.Equal(t, out.Factor.ID, stored.ID)
		assert.Equal(t, inv.UserID, stored.UserID)
		assert.Equal(t, "self", stored.CreatedBy)
		assert.Equal(t, "phone", stored.Label)
		assert.Equal(t, key.credential(), stored.Credential)
		assert.Equal(t, map[string]string{
			auth.MetadataPasskeyPublicKey: base64.RawURLEncoding.EncodeToString(key.pub),
			auth.MetadataPasskeyFlags:     "69",
			auth.MetadataPasskeySignCount: "0",
			auth.MetadataAttestLevel:      string(auth.AttestationLevelHardware),
			auth.MetadataAttestAAGUID:     passkeyAAGUID,
		}, stored.Metadata)

		// An answer the enroller rejects writes nothing.
		carol := r.invite(t, "acme", "carol")
		keys := r.factorKeys(t)
		_, err = r.redeem("acme", carol.Token, transport.EnrollmentResponse{SessionID: r.mustBegin(t, carol).SessionID, Response: []byte("{}")})
		requireOpaque(t, err)
		r.requireUntouched(t, carol, keys)
		r.requireRedeems(t, carol)
	})
	t.Run("without an enroller", func(t *testing.T) {
		eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
			r := build()
			inv := r.invite(t, "acme", "bob")
			keys := r.factorKeys(t)
			_, err := r.begin("acme", inv.Token)
			requireUnsupported(t, err, transport.FactorTypeFIDO2)
			_, err = r.redeem("acme", inv.Token, transport.EnrollmentResponse{SessionID: "s", Response: []byte("r")})
			requireUnsupported(t, err, transport.FactorTypeFIDO2)
			r.requireUntouched(t, inv, keys)
		})
	})
}

func TestRedeemWithFactor_AdmittedUnderRefusingBinder(t *testing.T) {
	eachRedeemMode(t, func(t *testing.T, build func(...NodeOption) *redeemNode) {
		var bound atomic.Int32
		r := build(
			WithFactorEnroller(newPasskeyEnroller(transport.FactorTypeFIDO2)),
			WithContextBinder(func(ctx context.Context) (context.Context, error) {
				bound.Add(1)
				return ctx, errNodeBinderRefused
			}),
		)
		inv := r.invite(t, "acme", "bob")
		before := bound.Load()
		r.requireRedeems(t, inv)
		require.Equal(t, before, bound.Load(), "a redemption asked the binder for a caller")

		_, err := r.n.Client().Users().GetUser(context.Background(), inv.UserID)
		require.ErrorIs(t, err, errNodeBinderRefused)
	})
}
