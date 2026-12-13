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

package cluster

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// A replica joins a Raft group only with a fresh attestation (row
// ephemeral-replica-join). The leader issues a one-shot nonce bound to the
// group and the joining replica ID; the joiner returns a JoinAttestation that
// names the replica ID, node identity and Raft address it joins as, and whose
// evidence covers that nonce, those names, the group and the time it was
// produced. The leader admits the join only when the nonce is the one it
// issued, unused and unexpired, the attestation names the replica, identity
// and address being admitted, the evidence is no older than the configured
// age, and the JoinAttestationVerifier proves at least the configured level.
// Anything else is refused with a *JoinAttestationError.
//
// Nonces live in the leader's memory. A leadership change forgets them, and
// the joiner asks the new leader for a fresh one: a nonce is a freshness
// proof, never a credential that outlives the leader that issued it.
//
// The gate is library-only for now: no server wires a JoinAttestationGate
// into its AdminService, and no RPC route carries a JoinAttestation or a
// nonce request. An embedder sets it with service.WithJoinAttestation.

const (
	// DefaultJoinNonceTTL bounds how long an issued nonce can be redeemed.
	DefaultJoinNonceTTL = 2 * time.Minute
	// DefaultJoinAttestationMaxAge bounds how old the evidence may be.
	DefaultJoinAttestationMaxAge = 5 * time.Minute
	// joinNonceBytes is the nonce length.
	joinNonceBytes = 32
	// maxOutstandingJoinNonces bounds the leader's nonce table, so a caller
	// minting nonces in a loop cannot grow it without limit.
	maxOutstandingJoinNonces = 1024
	// maxOutstandingJoinNoncesPerShard bounds one group's share of the
	// table, so a caller minting nonces for one group cannot starve the
	// joins of every other.
	maxOutstandingJoinNoncesPerShard = 64
)

var (
	// ErrJoinAttestationRefused is the sentinel every *JoinAttestationError
	// matches with errors.Is.
	ErrJoinAttestationRefused = errors.New("cluster: replica join refused: attestation")
	// ErrJoinNonceOutstanding refuses a nonce for a group and replica that
	// still hold an unexpired one: the earlier nonce stays the one to
	// redeem, so a second request cannot invalidate a join in flight.
	ErrJoinNonceOutstanding = errors.New("cluster: join nonce: an unexpired nonce is outstanding for this replica")
	// ErrJoinNonceLimit refuses a nonce while the group, or the leader as a
	// whole, holds as many outstanding nonces as it allows.
	ErrJoinNonceLimit = errors.New("cluster: join nonce: too many nonces outstanding")
	// ErrJoinLeadershipSuperseded refuses a nonce requested under an older
	// Raft term of the group than one the gate has already issued under: the
	// request read its leadership before a newer term's issuance, and
	// honouring it would discard that term's valid nonces.
	ErrJoinLeadershipSuperseded = errors.New("cluster: join nonce: leadership superseded by a newer term")
)

// JoinAttestationReason names why a join was refused.
type JoinAttestationReason string

const (
	// JoinAttestationMissing: the join carried no attestation.
	JoinAttestationMissing JoinAttestationReason = "missing"
	// JoinAttestationUnknownNonce: the nonce was not issued by this leader
	// for this group and replica, or was already redeemed.
	JoinAttestationUnknownNonce JoinAttestationReason = "unknown-nonce"
	// JoinAttestationNonceExpired: the nonce outlived its TTL.
	JoinAttestationNonceExpired JoinAttestationReason = "nonce-expired"
	// JoinAttestationStale: the evidence is older than the maximum age, or
	// dated in the future.
	JoinAttestationStale JoinAttestationReason = "stale"
	// JoinAttestationUnverified: the verifier rejected the evidence, or it
	// proved less than the required level.
	JoinAttestationUnverified JoinAttestationReason = "unverified"
	// JoinAttestationUnavailable: no verifier is configured, so no
	// attestation can be checked.
	JoinAttestationUnavailable JoinAttestationReason = "unavailable"
	// JoinAttestationIdentityMismatch: the attestation names another
	// replica ID, node identity or Raft address than the join admits, or the
	// join names no identity to bind it to.
	JoinAttestationIdentityMismatch JoinAttestationReason = "identity-mismatch"
	// JoinAttestationLeadershipChanged: the nonce was issued under another
	// leader or Raft term than the one admitting the join.
	JoinAttestationLeadershipChanged JoinAttestationReason = "leadership-changed"
)

// JoinLeadership is the leadership a nonce is issued under: the replica that
// leads the group and its Raft term. A nonce issued under one leadership is
// refused under any other (JoinAttestationLeadershipChanged), so a nonce
// outlives neither a leader change nor a new term, even on a leader that
// keeps its gate across them.
type JoinLeadership struct {
	LeaderReplicaID uint64
	Term            uint64
}

// JoinAdmission is what an admitted join carries into its membership
// proposal: Deadline is the earlier of the nonce's expiry and the evidence's
// age bound. A proposal at or past Deadline must be refused (Expired), so an
// admission that waited out an election is not acted on stale.
type JoinAdmission struct {
	Deadline time.Time
}

// JoinAttestationError is the typed refusal of a replica join.
type JoinAttestationError struct {
	ShardID   uint64
	ReplicaID uint64
	Reason    JoinAttestationReason
	// Err is the verifier's error, when the verifier refused.
	Err error
}

func (e *JoinAttestationError) Error() string {
	msg := fmt.Sprintf("cluster: replica %d join to group %d refused: attestation %s", e.ReplicaID, e.ShardID, e.Reason)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is matches ErrJoinAttestationRefused.
func (e *JoinAttestationError) Is(target error) bool { return target == ErrJoinAttestationRefused }

// Unwrap returns the verifier's error.
func (e *JoinAttestationError) Unwrap() error { return e.Err }

// JoinAttestation is what a joining replica presents to the leader.
type JoinAttestation struct {
	// ReplicaID is the replica ID the joiner asks to join as.
	ReplicaID uint64
	// Identity is the node identity the joiner asks to join under (the
	// member identity of its Raft certificate).
	Identity string
	// RaftAddr is the Raft address the joiner asks to join at.
	RaftAddr string
	// Nonce is the leader-issued nonce the evidence covers.
	Nonce []byte
	// IssuedAt is when the evidence was produced. The gate's age check
	// trusts it only because the verifier proves the evidence covers it.
	IssuedAt time.Time
	// Evidence is the attestation statement, opaque to the gate and checked
	// by the JoinAttestationVerifier.
	Evidence []byte
}

// JoinAttestationVerifier checks a join attestation's evidence and reports
// what it proved.
//
// The gate compares att.ReplicaID, att.Identity, att.RaftAddr and
// att.IssuedAt with the join it admits and with its clock, but those fields
// are only as trustworthy as the evidence: a verifier must refuse evidence
// that does not cover shardID, att.Nonce, att.ReplicaID, att.Identity,
// att.RaftAddr and att.IssuedAt together, in one signed statement. Evidence
// that covers the nonce alone could be replayed to admit another identity,
// and evidence that does not cover IssuedAt leaves the gate's age check
// trusting a time the joiner chose.
type JoinAttestationVerifier interface {
	VerifyJoinAttestation(ctx context.Context, shardID uint64, att JoinAttestation) (auth.VerifiedAttestation, error)
}

// JoinAttestationVerifierFunc adapts a function to JoinAttestationVerifier.
type JoinAttestationVerifierFunc func(ctx context.Context, shardID uint64, att JoinAttestation) (auth.VerifiedAttestation, error)

// VerifyJoinAttestation calls f.
func (f JoinAttestationVerifierFunc) VerifyJoinAttestation(ctx context.Context, shardID uint64, att JoinAttestation) (auth.VerifiedAttestation, error) {
	return f(ctx, shardID, att)
}

// JoinAttestationConfig configures a JoinAttestationGate.
type JoinAttestationConfig struct {
	// Verifier checks the evidence. Nil refuses every join (unavailable).
	Verifier JoinAttestationVerifier
	// MinLevel is the least level a join must prove. Empty means software.
	MinLevel auth.AttestationLevel
	// NonceTTL bounds redemption of an issued nonce. Zero means
	// DefaultJoinNonceTTL.
	NonceTTL time.Duration
	// MaxAge bounds the evidence's age, as JoinAttestation.IssuedAt states
	// it; the Verifier must refuse evidence that does not cover IssuedAt.
	// Zero means DefaultJoinAttestationMaxAge.
	MaxAge time.Duration
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

type joinNonceKey struct{ shardID, replicaID uint64 }

type joinNonce struct {
	value   []byte
	expires time.Time
	lead    JoinLeadership
}

// JoinAttestationGate is the leader's join admission: it issues nonces and
// admits attested joins. It is safe for concurrent use.
type JoinAttestationGate struct {
	cfg JoinAttestationConfig

	mu     sync.Mutex
	nonces map[joinNonceKey]joinNonce
	// leads holds, per group, the newest leadership a bound nonce was issued
	// under, so a delayed request from an older term is refused rather than
	// deleting the newer term's nonces.
	leads map[uint64]JoinLeadership
}

// NewJoinAttestationGate returns a gate for cfg, filling its defaults. It
// refuses a MinLevel that is not a known attestation level, rather than
// letting a misspelt level decide what a join must prove, and a MinLevel of
// none, which would admit evidence that proves nothing.
func NewJoinAttestationGate(cfg JoinAttestationConfig) (*JoinAttestationGate, error) {
	if cfg.MinLevel == "" {
		cfg.MinLevel = auth.AttestationLevelSoftware
	}
	if !cfg.MinLevel.Valid() {
		return nil, fmt.Errorf("cluster: join attestation: unknown minimum level %q", cfg.MinLevel)
	}
	if !levelAtLeast(cfg.MinLevel, auth.AttestationLevelSoftware) {
		// A minimum of none would admit evidence that proves nothing.
		return nil, fmt.Errorf("cluster: join attestation: minimum level %q proves nothing; need %q or %q",
			cfg.MinLevel, auth.AttestationLevelSoftware, auth.AttestationLevelHardware)
	}
	if cfg.NonceTTL <= 0 {
		cfg.NonceTTL = DefaultJoinNonceTTL
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = DefaultJoinAttestationMaxAge
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &JoinAttestationGate{cfg: cfg, nonces: map[joinNonceKey]joinNonce{}, leads: map[uint64]JoinLeadership{}}, nil
}

// IssueNonce mints the one nonce replicaID may redeem to join shardID. While
// an earlier nonce for that pair is unexpired and unredeemed it is refused
// with ErrJoinNonceOutstanding; past the per-group or leader-wide bound on
// outstanding nonces it is refused with ErrJoinNonceLimit. The nonce is
// bound to no leadership; IssueNonceFor binds one.
func (g *JoinAttestationGate) IssueNonce(shardID, replicaID uint64) ([]byte, error) {
	return g.IssueNonceFor(shardID, replicaID, JoinLeadership{})
}

// IssueNonceFor mints a nonce as IssueNonce does, bound to lead: AdmitFor
// redeems it only under the same leader and Raft term. A lead whose term is
// older than one the gate has already issued under for shardID is refused
// with ErrJoinLeadershipSuperseded: a caller reads its leadership before it
// calls, so a delayed call may arrive after a newer term's issuance, and it
// must not discard that term's nonces.
func (g *JoinAttestationGate) IssueNonceFor(shardID, replicaID uint64, lead JoinLeadership) ([]byte, error) {
	b := make([]byte, joinNonceBytes)
	if _, err := rand.Read(b); err != nil {
		return nil, fmt.Errorf("cluster: join nonce: %w", err)
	}
	now := g.cfg.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.sweepLocked(now)
	if lead != (JoinLeadership{}) {
		if latest, ok := g.leads[shardID]; ok && lead.Term < latest.Term {
			return nil, fmt.Errorf("%w: group %d term %d, issued under term %d",
				ErrJoinLeadershipSuperseded, shardID, lead.Term, latest.Term)
		}
		g.leads[shardID] = lead
	}
	// A nonce issued under another leadership of this group can no longer be
	// redeemed (AdmitFor refuses it), so it neither blocks a replacement nor
	// counts toward the group's quota.
	for k, n := range g.nonces {
		if k.shardID == shardID && n.lead != lead {
			delete(g.nonces, k)
		}
	}
	key := joinNonceKey{shardID, replicaID}
	if _, ok := g.nonces[key]; ok {
		return nil, fmt.Errorf("%w: group %d replica %d", ErrJoinNonceOutstanding, shardID, replicaID)
	}
	if len(g.nonces) >= maxOutstandingJoinNonces {
		return nil, fmt.Errorf("%w: %d across all groups", ErrJoinNonceLimit, len(g.nonces))
	}
	perShard := 0
	for k := range g.nonces {
		if k.shardID == shardID {
			perShard++
		}
	}
	if perShard >= maxOutstandingJoinNoncesPerShard {
		return nil, fmt.Errorf("%w: %d for group %d", ErrJoinNonceLimit, perShard, shardID)
	}
	g.nonces[key] = joinNonce{value: b, expires: now.Add(g.cfg.NonceTTL), lead: lead}
	return append([]byte(nil), b...), nil
}

// sweepLocked drops expired nonces, and the newest leadership of each group
// that holds no nonce: with none left, a call under an older term has no
// newer nonce to discard, and AdmitFor refuses the nonce it gets.
func (g *JoinAttestationGate) sweepLocked(now time.Time) {
	held := make(map[uint64]struct{}, len(g.leads))
	for k, n := range g.nonces {
		if now.After(n.expires) {
			delete(g.nonces, k)
			continue
		}
		held[k.shardID] = struct{}{}
	}
	for shardID := range g.leads {
		if _, ok := held[shardID]; !ok {
			delete(g.leads, shardID)
		}
	}
}

// Admit decides replicaID's join to shardID as the node identity at
// raftAddr. att nil is a missing attestation. The issued nonce is consumed
// by any attempt that presents it, whatever the outcome, so one nonce backs
// at most one attempt; an attempt that presents another nonce leaves the
// issued one in place. It redeems only a nonce bound to no leadership;
// AdmitFor redeems a bound one.
func (g *JoinAttestationGate) Admit(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, att *JoinAttestation) error {
	_, err := g.AdmitFor(ctx, shardID, replicaID, raftAddr, identity, JoinLeadership{}, att)
	return err
}

// AdmitFor decides a join as Admit does, under lead: a nonce issued under
// another leader or Raft term is refused (JoinAttestationLeadershipChanged).
// An admitted join returns the JoinAdmission its proposal must honour.
func (g *JoinAttestationGate) AdmitFor(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, lead JoinLeadership, att *JoinAttestation) (JoinAdmission, error) {
	refuse := func(r JoinAttestationReason, err error) (JoinAdmission, error) {
		return JoinAdmission{}, &JoinAttestationError{ShardID: shardID, ReplicaID: replicaID, Reason: r, Err: err}
	}
	if att == nil {
		return refuse(JoinAttestationMissing, nil)
	}
	if g.cfg.Verifier == nil {
		return refuse(JoinAttestationUnavailable, nil)
	}
	now := g.cfg.Now()
	g.mu.Lock()
	key := joinNonceKey{shardID, replicaID}
	issued, ok := g.nonces[key]
	if ok && subtle.ConstantTimeCompare(issued.value, att.Nonce) == 1 {
		delete(g.nonces, key)
	} else {
		ok = false
	}
	g.mu.Unlock()
	switch {
	case !ok:
		return refuse(JoinAttestationUnknownNonce, nil)
	case issued.lead != lead:
		return refuse(JoinAttestationLeadershipChanged, fmt.Errorf("nonce issued under leader %d term %d, admitting under leader %d term %d",
			issued.lead.LeaderReplicaID, issued.lead.Term, lead.LeaderReplicaID, lead.Term))
	case att.ReplicaID != replicaID:
		return refuse(JoinAttestationIdentityMismatch, fmt.Errorf("attestation names replica %d", att.ReplicaID))
	case identity == "":
		return refuse(JoinAttestationIdentityMismatch, errors.New("the join names no node identity to bind the attestation to"))
	case raftAddr == "":
		return refuse(JoinAttestationIdentityMismatch, errors.New("the join names no Raft address"))
	case !equalConstantTime(att.Identity, identity):
		return refuse(JoinAttestationIdentityMismatch, errors.New("attestation names another node identity"))
	case !equalConstantTime(att.RaftAddr, raftAddr):
		return refuse(JoinAttestationIdentityMismatch, errors.New("attestation names another Raft address"))
	case now.After(issued.expires):
		return refuse(JoinAttestationNonceExpired, nil)
	case att.IssuedAt.IsZero(), att.IssuedAt.After(now), now.Sub(att.IssuedAt) > g.cfg.MaxAge:
		return refuse(JoinAttestationStale, nil)
	}
	verified, err := g.cfg.Verifier.VerifyJoinAttestation(ctx, shardID, *att)
	if err != nil {
		return refuse(JoinAttestationUnverified, err)
	}
	if err := verified.Validate(); err != nil {
		return refuse(JoinAttestationUnverified, err)
	}
	if !levelAtLeast(verified.Level, g.cfg.MinLevel) {
		return refuse(JoinAttestationUnverified, fmt.Errorf("proved %s, need %s", verified.Level, g.cfg.MinLevel))
	}
	deadline := issued.expires
	if d := att.IssuedAt.Add(g.cfg.MaxAge); d.Before(deadline) {
		deadline = d
	}
	// The verifier may take long enough (a slow evidence fetch, a remote
	// check) for the deadline to pass under it: sample the clock again and
	// refuse an admission that is already expired, the exact deadline
	// included, as Expired would.
	adm := JoinAdmission{Deadline: deadline}
	if g.Expired(adm) {
		return refuse(JoinAttestationStale, fmt.Errorf("the admission's deadline %s passed during verification", deadline.UTC().Format(time.RFC3339Nano)))
	}
	return adm, nil
}

// Expired reports whether a's deadline has passed on the gate's clock.
func (g *JoinAttestationGate) Expired(a JoinAdmission) bool {
	return !g.cfg.Now().Before(a.Deadline)
}

// equalConstantTime reports a == b in time independent of where they differ.
func equalConstantTime(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// levelRank orders the defined attestation levels: none < software <
// hardware. An undefined level ranks below none, so it satisfies no minimum.
func levelRank(l auth.AttestationLevel) int {
	switch l {
	case auth.AttestationLevelNone:
		return 0
	case auth.AttestationLevelSoftware:
		return 1
	case auth.AttestationLevelHardware:
		return 2
	default:
		return -1
	}
}

// levelAtLeast reports whether l is a defined level that proves at least as
// much as minimum. An undefined l, or an undefined minimum, is never
// satisfied. It is private to join admission: the public attestation level
// type carries no ordering.
func levelAtLeast(l, minimum auth.AttestationLevel) bool {
	return minimum.Valid() && levelRank(l) >= levelRank(minimum)
}
