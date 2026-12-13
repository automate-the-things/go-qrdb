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
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

type joinGateFixture struct {
	gate *JoinAttestationGate
	now  time.Time
	// level is what the verifier proves; err, when set, is its refusal.
	level auth.AttestationLevel
	err   error
	// seen is the nonce the verifier was handed last.
	seen []byte
	// during, when set, runs inside the verifier (e.g. to advance now).
	during func()
}

func newJoinGateFixture(t *testing.T) *joinGateFixture {
	t.Helper()
	f := &joinGateFixture{now: time.Unix(1_800_000_000, 0), level: auth.AttestationLevelHardware}
	f.gate = mustJoinGate(t, JoinAttestationConfig{
		Verifier: JoinAttestationVerifierFunc(func(_ context.Context, _ uint64, att JoinAttestation) (auth.VerifiedAttestation, error) {
			f.seen = att.Nonce
			if f.during != nil {
				f.during()
			}
			if f.err != nil {
				return auth.VerifiedAttestation{}, f.err
			}
			return auth.VerifiedAttestation{Level: f.level}, nil
		}),
		Now: func() time.Time { return f.now },
	})
	return f
}

// attest issues a nonce for (shard, replica) and returns the attestation a
// joiner would present over it, produced now.
func (f *joinGateFixture) attest(t *testing.T, shardID, replicaID uint64) *JoinAttestation {
	t.Helper()
	nonce, err := f.gate.IssueNonce(shardID, replicaID)
	if err != nil {
		t.Fatalf("IssueNonce: %v", err)
	}
	return &JoinAttestation{
		ReplicaID: replicaID, Identity: joinIdentity(replicaID), RaftAddr: joinAddr(replicaID),
		Nonce: nonce, IssuedAt: f.now, Evidence: []byte("quote"),
	}
}

// admit asks the gate to admit replicaID to shardID under the identity and
// address attest names for that replica.
func (f *joinGateFixture) admit(shardID, replicaID uint64, att *JoinAttestation) error {
	return f.gate.Admit(context.Background(), shardID, replicaID, joinAddr(replicaID), joinIdentity(replicaID), att)
}

func joinIdentity(replicaID uint64) string { return fmt.Sprintf("node-%d", replicaID) }

func joinAddr(replicaID uint64) string { return fmt.Sprintf("192.0.2.%d:63001", replicaID) }

func requireJoinRefused(t *testing.T, err error, want JoinAttestationReason) {
	t.Helper()
	var je *JoinAttestationError
	if !errors.As(err, &je) {
		t.Fatalf("Admit = %v; want *JoinAttestationError(%s)", err, want)
	}
	if je.Reason != want {
		t.Fatalf("Admit refused for %s; want %s (%v)", je.Reason, want, err)
	}
	if !errors.Is(err, ErrJoinAttestationRefused) {
		t.Fatalf("refusal %v does not match ErrJoinAttestationRefused", err)
	}
	if !strings.Contains(err.Error(), string(want)) {
		t.Fatalf("refusal text %q does not name the reason %s", err, want)
	}
}

func mustJoinGate(t *testing.T, cfg JoinAttestationConfig) *JoinAttestationGate {
	t.Helper()
	g, err := NewJoinAttestationGate(cfg)
	if err != nil {
		t.Fatalf("NewJoinAttestationGate: %v", err)
	}
	return g
}

// TestLevelAtLeast carries every case of the former public
// auth.AttestationLevel.AtLeast test: the ordering is now private to
// admission.
func TestLevelAtLeast(t *testing.T) {
	cases := []struct {
		level, minimum auth.AttestationLevel
		want           bool
	}{
		{auth.AttestationLevelHardware, auth.AttestationLevelSoftware, true},
		{auth.AttestationLevelHardware, auth.AttestationLevelHardware, true},
		{auth.AttestationLevelSoftware, auth.AttestationLevelSoftware, true},
		{auth.AttestationLevelSoftware, auth.AttestationLevelHardware, false},
		{auth.AttestationLevelNone, auth.AttestationLevelSoftware, false},
		{auth.AttestationLevelNone, auth.AttestationLevelNone, true},
		{"bogus", auth.AttestationLevelNone, false},
		{auth.AttestationLevelHardware, "bogus", false},
		{auth.AttestationLevelHardware, "", false},
	}
	for _, c := range cases {
		if got := levelAtLeast(c.level, c.minimum); got != c.want {
			t.Errorf("levelAtLeast(%q, %q) = %v, want %v", c.level, c.minimum, got, c.want)
		}
	}
}

func TestJoinAttestation_UnknownMinLevelIsRefused(t *testing.T) {
	for _, level := range []auth.AttestationLevel{"bogus", "Hardware", auth.AttestationLevelNone} {
		if g, err := NewJoinAttestationGate(JoinAttestationConfig{MinLevel: level}); err == nil || g != nil {
			t.Fatalf("NewJoinAttestationGate(MinLevel %q) = %v, %v; want an error", level, g, err)
		}
	}
	for _, level := range []auth.AttestationLevel{"", auth.AttestationLevelSoftware, auth.AttestationLevelHardware} {
		if _, err := NewJoinAttestationGate(JoinAttestationConfig{MinLevel: level}); err != nil {
			t.Fatalf("NewJoinAttestationGate(MinLevel %q) = %v", level, err)
		}
	}
}

func TestJoinAttestation_FreshAttestationIsAdmitted(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	if err := f.admit(7, 4, att); err != nil {
		t.Fatalf("Admit(fresh) = %v", err)
	}
	if !bytes.Equal(f.seen, att.Nonce) {
		t.Fatal("verifier was not handed the issued nonce")
	}
}

// TestJoinAttestation_DeadlinePassedDuringVerifyIsStale checks that the gate
// samples the clock again after the verifier: an admission whose deadline the
// verifier reached, or passed, is refused as stale rather than returned
// already expired.
func TestJoinAttestation_DeadlinePassedDuringVerifyIsStale(t *testing.T) {
	f := newJoinGateFixture(t)
	start := f.now
	adm, err := f.gate.AdmitFor(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), JoinLeadership{}, f.attest(t, 7, 4))
	if err != nil {
		t.Fatalf("AdmitFor(fresh) = %v", err)
	}
	if !adm.Deadline.After(start) {
		t.Fatalf("deadline %v is not after the admission time %v", adm.Deadline, start)
	}
	for _, tc := range []struct {
		name string
		at   time.Time
	}{
		{"at the deadline", adm.Deadline},
		{"past the deadline", adm.Deadline.Add(time.Nanosecond)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.now = start
			att := f.attest(t, 7, 4)
			f.during = func() { f.now = tc.at }
			defer func() { f.during = nil }()
			requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationStale)
		})
	}
	f.now = start
	att := f.attest(t, 7, 4)
	f.during = func() { f.now = adm.Deadline.Add(-time.Nanosecond) }
	if err := f.admit(7, 4, att); err != nil {
		t.Fatalf("Admit with the clock just short of the deadline after verify = %v", err)
	}
}

func TestJoinAttestation_MissingIsRefused(t *testing.T) {
	f := newJoinGateFixture(t)
	requireJoinRefused(t, f.admit(7, 4, nil), JoinAttestationMissing)
}

func TestJoinAttestation_NoVerifierRefusesEveryJoin(t *testing.T) {
	g := mustJoinGate(t, JoinAttestationConfig{})
	nonce, err := g.IssueNonce(7, 4)
	if err != nil {
		t.Fatal(err)
	}
	att := &JoinAttestation{ReplicaID: 4, Identity: joinIdentity(4), RaftAddr: joinAddr(4), Nonce: nonce, IssuedAt: time.Now()}
	requireJoinRefused(t, g.Admit(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), att), JoinAttestationUnavailable)
}

func TestJoinAttestation_NonceIsOneShot(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	if err := f.admit(7, 4, att); err != nil {
		t.Fatalf("first Admit = %v", err)
	}
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationUnknownNonce)
}

func TestJoinAttestation_RefusedAttemptConsumesNonce(t *testing.T) {
	f := newJoinGateFixture(t)
	f.err = errors.New("bad quote")
	att := f.attest(t, 7, 4)
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationUnverified)
	f.err = nil
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationUnknownNonce)
}

func TestJoinAttestation_NonceIsBoundToGroupAndReplica(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	requireJoinRefused(t, f.admit(8, 4, att), JoinAttestationUnknownNonce)

	other := *att
	other.ReplicaID = 5
	requireJoinRefused(t, f.admit(7, 5, &other), JoinAttestationUnknownNonce)
	requireJoinRefused(t, f.admit(7, 5, att), JoinAttestationUnknownNonce)

	forged := *att
	forged.Nonce = bytes.Repeat([]byte{1}, len(att.Nonce))
	requireJoinRefused(t, f.admit(7, 4, &forged), JoinAttestationUnknownNonce)

	// None of those attempts presented the nonce issued for (7, 4), so it
	// still admits that join.
	if err := f.admit(7, 4, att); err != nil {
		t.Fatalf("Admit(issued nonce) = %v", err)
	}
}

// An attestation produced for one node identity cannot admit another: the
// gate binds the attestation to the identity and address being admitted.
func TestJoinAttestation_AttestationIsBoundToTheAdmittedIdentity(t *testing.T) {
	f := newJoinGateFixture(t)
	ctx := context.Background()

	att := f.attest(t, 7, 4)
	requireJoinRefused(t, f.gate.Admit(ctx, 7, 4, joinAddr(4), "intruder", att), JoinAttestationIdentityMismatch)
	// The refused attempt presented the nonce, so it is spent.
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationUnknownNonce)

	att = f.attest(t, 7, 4)
	requireJoinRefused(t, f.gate.Admit(ctx, 7, 4, "198.51.100.9:63001", joinIdentity(4), att), JoinAttestationIdentityMismatch)

	// Relabelling the attestation does not help either: its fields must
	// name the admitted identity, and the evidence must cover them.
	att = f.attest(t, 7, 4)
	att.Identity = "intruder"
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationIdentityMismatch)

	att = f.attest(t, 7, 4)
	requireJoinRefused(t, f.gate.Admit(ctx, 7, 4, joinAddr(4), "", att), JoinAttestationIdentityMismatch)

	if f.seen != nil {
		t.Fatal("the verifier was consulted for a join the attestation does not name")
	}
}

// A join that names no Raft address is refused before the verifier runs, even
// when the attestation names no address either: equal empty strings bind the
// evidence to nothing.
func TestJoinAttestation_EmptyRaftAddressIsRefused(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	att.RaftAddr = ""
	err := f.gate.Admit(context.Background(), 7, 4, "", joinIdentity(4), att)
	requireJoinRefused(t, err, JoinAttestationIdentityMismatch)
	if !strings.Contains(err.Error(), "no Raft address") {
		t.Fatalf("refusal %v does not say the join names no Raft address", err)
	}
	if f.seen != nil {
		t.Fatal("the verifier was consulted for a join that names no Raft address")
	}
}

// A nonce is not replaced while it is valid: a second request for the same
// group and replica is refused, and the first nonce still admits the join.
// Once it expires, a fresh one is issued and the expired one admits nothing.
func TestJoinAttestation_ReissueWhileValidIsRefused(t *testing.T) {
	f := newJoinGateFixture(t)
	first := f.attest(t, 7, 4)
	if _, err := f.gate.IssueNonce(7, 4); !errors.Is(err, ErrJoinNonceOutstanding) {
		t.Fatalf("IssueNonce(outstanding) = %v; want ErrJoinNonceOutstanding", err)
	}
	if err := f.admit(7, 4, first); err != nil {
		t.Fatalf("Admit(first nonce) = %v", err)
	}

	stale := f.attest(t, 7, 4)
	f.now = f.now.Add(DefaultJoinNonceTTL + time.Second)
	fresh := f.attest(t, 7, 4)
	if bytes.Equal(stale.Nonce, fresh.Nonce) {
		t.Fatal("the re-issued nonce equals the expired one")
	}
	requireJoinRefused(t, f.admit(7, 4, stale), JoinAttestationUnknownNonce)
	if err := f.admit(7, 4, fresh); err != nil {
		t.Fatalf("Admit(re-issued nonce) = %v", err)
	}
}

func TestJoinAttestation_ExpiredNonceIsRefused(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	f.now = f.now.Add(DefaultJoinNonceTTL + time.Second)
	att.IssuedAt = f.now
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationNonceExpired)
}

func TestJoinAttestation_ExpiredNonceIsSweptOnIssue(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	f.now = f.now.Add(DefaultJoinNonceTTL + time.Second)
	if _, err := f.gate.IssueNonce(7, 5); err != nil {
		t.Fatal(err)
	}
	requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationUnknownNonce)
}

func TestJoinAttestation_StaleEvidenceIsRefused(t *testing.T) {
	cases := map[string]func(f *joinGateFixture, att *JoinAttestation){
		"older than max age": func(f *joinGateFixture, att *JoinAttestation) {
			att.IssuedAt = f.now.Add(-DefaultJoinAttestationMaxAge - time.Second)
		},
		"undated":   func(_ *joinGateFixture, att *JoinAttestation) { att.IssuedAt = time.Time{} },
		"in future": func(f *joinGateFixture, att *JoinAttestation) { att.IssuedAt = f.now.Add(time.Minute) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newJoinGateFixture(t)
			att := f.attest(t, 7, 4)
			mutate(f, att)
			requireJoinRefused(t, f.admit(7, 4, att), JoinAttestationStale)
		})
	}
}

func TestJoinAttestation_VerifierRefusalIsUnverified(t *testing.T) {
	f := newJoinGateFixture(t)
	cause := errors.New("quote signature invalid")
	f.err = cause
	err := f.admit(7, 4, f.attest(t, 7, 4))
	requireJoinRefused(t, err, JoinAttestationUnverified)
	if !errors.Is(err, cause) {
		t.Fatalf("refusal %v does not carry the verifier's error", err)
	}
}

func TestJoinAttestation_LevelBelowMinimumIsRefused(t *testing.T) {
	for _, level := range []auth.AttestationLevel{auth.AttestationLevelNone, "bogus"} {
		f := newJoinGateFixture(t)
		f.level = level
		requireJoinRefused(t, f.admit(7, 4, f.attest(t, 7, 4)), JoinAttestationUnverified)
	}

	g := mustJoinGate(t, JoinAttestationConfig{
		MinLevel: auth.AttestationLevelHardware,
		Verifier: JoinAttestationVerifierFunc(func(context.Context, uint64, JoinAttestation) (auth.VerifiedAttestation, error) {
			return auth.VerifiedAttestation{Level: auth.AttestationLevelSoftware}, nil
		}),
	})
	nonce, err := g.IssueNonce(7, 4)
	if err != nil {
		t.Fatal(err)
	}
	att := &JoinAttestation{ReplicaID: 4, Identity: joinIdentity(4), RaftAddr: joinAddr(4), Nonce: nonce, IssuedAt: time.Now()}
	requireJoinRefused(t, g.Admit(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), att), JoinAttestationUnverified)
}

func TestJoinAttestation_OutstandingNoncesAreBounded(t *testing.T) {
	f := newJoinGateFixture(t)
	issue := func(shardID, replicaID uint64) error {
		_, err := f.gate.IssueNonce(shardID, replicaID)
		return err
	}
	// One group holds at most its share of the table.
	for i := range maxOutstandingJoinNoncesPerShard {
		if err := issue(1, uint64(i+1)); err != nil {
			t.Fatalf("IssueNonce(1, %d): %v", i+1, err)
		}
	}
	if err := issue(1, maxOutstandingJoinNoncesPerShard+1); !errors.Is(err, ErrJoinNonceLimit) {
		t.Fatalf("IssueNonce past the group's bound = %v; want ErrJoinNonceLimit", err)
	}
	// Another group is not starved by it, up to the leader-wide bound.
	groups := uint64(maxOutstandingJoinNonces / maxOutstandingJoinNoncesPerShard)
	for shardID := uint64(2); shardID <= groups; shardID++ {
		for i := range maxOutstandingJoinNoncesPerShard {
			if err := issue(shardID, uint64(i+1)); err != nil {
				t.Fatalf("IssueNonce(%d, %d): %v", shardID, i+1, err)
			}
		}
	}
	if err := issue(groups+1, 1); !errors.Is(err, ErrJoinNonceLimit) {
		t.Fatalf("IssueNonce past the leader-wide bound = %v; want ErrJoinNonceLimit", err)
	}
	// Expired nonces free their slots.
	f.now = f.now.Add(DefaultJoinNonceTTL + time.Second)
	if err := issue(groups+1, 1); err != nil {
		t.Fatalf("IssueNonce once the table expired: %v", err)
	}
}

func TestJoinAttestationError_UnwrapsVerifierError(t *testing.T) {
	cause := errors.New("x")
	e := &JoinAttestationError{ShardID: 1, ReplicaID: 2, Reason: JoinAttestationUnverified, Err: cause}
	if !errors.Is(e, cause) || !strings.Contains(e.Error(), "x") {
		t.Fatalf("error %v does not carry its cause", e)
	}
}

// A leadership change forgets every nonce: the new leader's gate never
// issued the old one, so a joiner holding it is refused and must ask the new
// leader, whose fresh nonce admits it.
func TestJoinAttestation_LeadershipChangeForcesFreshNonce(t *testing.T) {
	oldLeader := newJoinGateFixture(t)
	stale := oldLeader.attest(t, 7, 4)

	newLeader := newJoinGateFixture(t)
	newLeader.now = oldLeader.now
	requireJoinRefused(t, newLeader.admit(7, 4, stale), JoinAttestationUnknownNonce)
	if newLeader.seen != nil {
		t.Fatal("the new leader consulted the verifier for a nonce it never issued")
	}

	fresh := newLeader.attest(t, 7, 4)
	if bytes.Equal(fresh.Nonce, stale.Nonce) {
		t.Fatal("the new leader issued the old leader's nonce again")
	}
	if err := newLeader.admit(7, 4, fresh); err != nil {
		t.Fatalf("Admit with the new leader's nonce = %v", err)
	}
	if !bytes.Equal(newLeader.seen, fresh.Nonce) {
		t.Fatal("the verifier was not handed the new leader's nonce")
	}
}

// TestJoinAttestation_NonceBoundToLeadership proves a nonce issued under one
// leader and term is refused once either has changed, before the verifier runs.
func TestJoinAttestation_NonceBoundToLeadership(t *testing.T) {
	issued := JoinLeadership{LeaderReplicaID: 1, Term: 7}
	for _, now := range []JoinLeadership{{LeaderReplicaID: 2, Term: 7}, {LeaderReplicaID: 1, Term: 8}} {
		f := newJoinGateFixture(t)
		nonce, err := f.gate.IssueNonceFor(7, 4, issued)
		if err != nil {
			t.Fatalf("IssueNonceFor: %v", err)
		}
		att := &JoinAttestation{
			ReplicaID: 4, Identity: joinIdentity(4), RaftAddr: joinAddr(4),
			Nonce: nonce, IssuedAt: f.now, Evidence: []byte("quote"),
		}
		_, err = f.gate.AdmitFor(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), now, att)
		requireJoinRefused(t, err, JoinAttestationLeadershipChanged)
		if f.seen != nil {
			t.Fatalf("the verifier ran for a nonce issued under %+v and redeemed under %+v", issued, now)
		}
		// The refusal consumed the nonce: the issuing leader cannot redeem it either.
		_, err = f.gate.AdmitFor(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), issued, att)
		requireJoinRefused(t, err, JoinAttestationUnknownNonce)
	}
}

// A nonce issued under a superseded leadership of the group (the same leader
// re-elected in a later term) cannot be redeemed, so it neither blocks a
// replacement for the same replica nor counts toward the group's quota. A
// live nonce of the current leadership still blocks a re-issue.
func TestJoinAttestation_PriorTermNonceDoesNotBlockIssue(t *testing.T) {
	f := newJoinGateFixture(t)
	term3 := JoinLeadership{LeaderReplicaID: 1, Term: 3}
	term4 := JoinLeadership{LeaderReplicaID: 1, Term: 4}
	if _, err := f.gate.IssueNonceFor(7, 4, term3); err != nil {
		t.Fatalf("IssueNonceFor(term 3): %v", err)
	}
	if _, err := f.gate.IssueNonceFor(7, 4, term4); err != nil {
		t.Fatalf("IssueNonceFor(term 4) after a term 3 nonce = %v; want a fresh nonce", err)
	}
	if _, err := f.gate.IssueNonceFor(7, 4, term4); !errors.Is(err, ErrJoinNonceOutstanding) {
		t.Fatalf("IssueNonceFor(term 4) again = %v; want ErrJoinNonceOutstanding", err)
	}

	// Fill the group's quota under term 5; under term 6 the whole quota is
	// free again, because every term 5 entry is superseded.
	g := newJoinGateFixture(t)
	term5 := JoinLeadership{LeaderReplicaID: 1, Term: 5}
	term6 := JoinLeadership{LeaderReplicaID: 1, Term: 6}
	for i := range maxOutstandingJoinNoncesPerShard {
		if _, err := g.gate.IssueNonceFor(9, uint64(i+1), term5); err != nil {
			t.Fatalf("IssueNonceFor(9, %d, term 5): %v", i+1, err)
		}
	}
	if _, err := g.gate.IssueNonceFor(9, maxOutstandingJoinNoncesPerShard+1, term5); !errors.Is(err, ErrJoinNonceLimit) {
		t.Fatalf("IssueNonceFor past the group's bound = %v; want ErrJoinNonceLimit", err)
	}
	for i := range maxOutstandingJoinNoncesPerShard {
		if _, err := g.gate.IssueNonceFor(9, uint64(i+100), term6); err != nil {
			t.Fatalf("IssueNonceFor(9, %d, term 6) with only term 5 entries = %v", i+100, err)
		}
	}
}

// TestJoinAttestation_AdmissionCarriesDeadline proves the admission's deadline
// is the earlier of the nonce's expiry and the evidence's age bound, and that
// Expired turns true exactly at it.
func TestJoinAttestation_AdmissionCarriesDeadline(t *testing.T) {
	lead := JoinLeadership{LeaderReplicaID: 1, Term: 3}
	for _, tc := range []struct {
		name string
		age  time.Duration
	}{
		{"fresh evidence: the nonce expires first", 0},
		{"old evidence: its age bound comes first", DefaultJoinAttestationMaxAge - time.Minute/2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newJoinGateFixture(t)
			nonce, err := f.gate.IssueNonceFor(7, 4, lead)
			if err != nil {
				t.Fatalf("IssueNonceFor: %v", err)
			}
			issuedAt := f.now.Add(-tc.age)
			att := &JoinAttestation{
				ReplicaID: 4, Identity: joinIdentity(4), RaftAddr: joinAddr(4),
				Nonce: nonce, IssuedAt: issuedAt, Evidence: []byte("quote"),
			}
			adm, err := f.gate.AdmitFor(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), lead, att)
			if err != nil {
				t.Fatalf("AdmitFor: %v", err)
			}
			want := f.now.Add(DefaultJoinNonceTTL)
			if d := issuedAt.Add(DefaultJoinAttestationMaxAge); d.Before(want) {
				want = d
			}
			if !adm.Deadline.Equal(want) {
				t.Fatalf("Deadline = %v; want %v", adm.Deadline, want)
			}
			f.now = want.Add(-time.Nanosecond)
			if f.gate.Expired(adm) {
				t.Fatal("Expired before the deadline")
			}
			f.now = want
			if !f.gate.Expired(adm) {
				t.Fatal("not Expired at the deadline")
			}
		})
	}
}

// TestJoinAttestation_SupersededTermKeepsNewerNonces: a nonce request that
// read its leadership under term N and arrives after the same leader issued
// under term N+1 is refused with ErrJoinLeadershipSuperseded and leaves the
// N+1 nonces in place, so a current-term attestation is still admitted
// (go-qrdb#2327 finding 1). Once the group holds no nonce, a request under
// the older term no longer has a newer nonce to discard and is served.
func TestJoinAttestation_SupersededTermKeepsNewerNonces(t *testing.T) {
	f := newJoinGateFixture(t)
	older := JoinLeadership{LeaderReplicaID: 1, Term: 4}
	newer := JoinLeadership{LeaderReplicaID: 1, Term: 5}
	nonce, err := f.gate.IssueNonceFor(7, 4, newer)
	if err != nil {
		t.Fatalf("IssueNonceFor(newer): %v", err)
	}
	if _, err := f.gate.IssueNonceFor(7, 5, older); !errors.Is(err, ErrJoinLeadershipSuperseded) {
		t.Fatalf("IssueNonceFor(older) = %v; want ErrJoinLeadershipSuperseded", err)
	}
	// Another group's leadership is its own.
	if _, err := f.gate.IssueNonceFor(8, 5, older); err != nil {
		t.Fatalf("IssueNonceFor(older) of another group: %v", err)
	}
	att := &JoinAttestation{
		ReplicaID: 4, Identity: joinIdentity(4), RaftAddr: joinAddr(4),
		Nonce: nonce, IssuedAt: f.now, Evidence: []byte("quote"),
	}
	if _, err := f.gate.AdmitFor(context.Background(), 7, 4, joinAddr(4), joinIdentity(4), newer, att); err != nil {
		t.Fatalf("AdmitFor(newer) after a superseded request: %v", err)
	}
	if _, err := f.gate.IssueNonceFor(7, 5, older); err != nil {
		t.Fatalf("IssueNonceFor(older) with no nonce held: %v", err)
	}
	// A newer term still replaces an older term's nonce.
	if _, err := f.gate.IssueNonceFor(7, 5, newer); err != nil {
		t.Fatalf("IssueNonceFor(newer) over an older nonce: %v", err)
	}
}

// An attestation that names another replica than the one being admitted is
// refused even when the nonce was issued for the admitted replica.
func TestJoinAttestation_AttestationNamingAnotherReplicaIsRefused(t *testing.T) {
	f := newJoinGateFixture(t)
	att := f.attest(t, 7, 4)
	att.ReplicaID = 5
	err := f.admit(7, 4, att)
	requireJoinRefused(t, err, JoinAttestationIdentityMismatch)
	if !strings.Contains(err.Error(), "replica 5") {
		t.Fatalf("refusal %q does not name the replica the attestation claims", err)
	}
	if f.seen != nil {
		t.Fatal("the verifier was consulted for an attestation naming another replica")
	}
}

// A verifier that returns no valid level has proved nothing.
func TestJoinAttestation_InvalidVerifiedLevelIsUnverified(t *testing.T) {
	f := newJoinGateFixture(t)
	f.level = auth.AttestationLevel("bogus")
	err := f.admit(7, 4, f.attest(t, 7, 4))
	requireJoinRefused(t, err, JoinAttestationUnverified)
	var invalid *auth.InvalidAttestationError
	if !errors.As(err, &invalid) {
		t.Fatalf("refusal %v does not carry the invalid level", err)
	}
}
