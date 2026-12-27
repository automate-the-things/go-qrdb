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

package joinattest

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type verifierFunc func(ctx context.Context, c Candidate) (*Evidence, error)

func (f verifierFunc) VerifyJoin(ctx context.Context, c Candidate) (*Evidence, error) {
	return f(ctx, c)
}

var testNow = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

func evidenceVerifier(ev *Evidence, err error) Verifier {
	return verifierFunc(func(context.Context, Candidate) (*Evidence, error) { return ev, err })
}

func newTestGate(t *testing.T, v Verifier, opts ...Option) *Gate {
	t.Helper()
	g, err := New(v, time.Minute, append([]Option{WithClock(func() time.Time { return testNow })}, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return g
}

func TestGateAdmitsFreshPassingEvidence(t *testing.T) {
	c := Candidate{ShardID: 7, RaftAddr: "10.0.0.4:5000"}
	var asked Candidate
	g := newTestGate(t, verifierFunc(func(_ context.Context, got Candidate) (*Evidence, error) {
		asked = got
		return &Evidence{RaftAddr: got.RaftAddr, CollectedAt: testNow.Add(-30 * time.Second), Passed: true}, nil
	}))
	if err := g.Admit(context.Background(), c); err != nil {
		t.Fatalf("Admit: %v", err)
	}
	if asked != c {
		t.Fatalf("verifier asked about %+v, want %+v", asked, c)
	}
}

func TestGateRefusals(t *testing.T) {
	addr := "10.0.0.4:5000"
	verifierErr := errors.New("tpm quote unavailable")
	tests := []struct {
		name   string
		v      Verifier
		addr   string
		reason string
	}{
		{"verifier error", evidenceVerifier(nil, verifierErr), addr, "could not be verified"},
		{"no verdict", evidenceVerifier(nil, nil), addr, "no verdict"},
		{"other node", evidenceVerifier(&Evidence{RaftAddr: "10.0.0.9:5000", CollectedAt: testNow, Passed: true}, nil), addr, "not the candidate"},
		{"failed", evidenceVerifier(&Evidence{RaftAddr: addr, CollectedAt: testNow, Reason: "pcr 7 mismatch"}, nil), addr, "pcr 7 mismatch"},
		{"failed no reason", evidenceVerifier(&Evidence{RaftAddr: addr, CollectedAt: testNow}, nil), addr, "unspecified"},
		{"undated", evidenceVerifier(&Evidence{RaftAddr: addr, Passed: true}, nil), addr, "no collection time"},
		{"future", evidenceVerifier(&Evidence{RaftAddr: addr, CollectedAt: testNow.Add(time.Second), Passed: true}, nil), addr, "in the future"},
		{"stale", evidenceVerifier(&Evidence{RaftAddr: addr, CollectedAt: testNow.Add(-time.Minute - time.Second), Passed: true}, nil), addr, "more than the 1m0s allowed"},
		{"no address", evidenceVerifier(&Evidence{CollectedAt: testNow, Passed: true}, nil), "", "no Raft address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := newTestGate(t, tt.v).Admit(context.Background(), Candidate{ShardID: 7, RaftAddr: tt.addr})
			if !errors.Is(err, ErrRefused) {
				t.Fatalf("Admit = %v, want ErrRefused", err)
			}
			var refused *RefusedError
			if !errors.As(err, &refused) || refused.Candidate.ShardID != 7 {
				t.Fatalf("Admit = %#v, want *RefusedError for shard 7", err)
			}
			if !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("Admit = %q, want reason %q", err, tt.reason)
			}
		})
	}
}

func TestGateRefusalKeepsVerifierError(t *testing.T) {
	cause := errors.New("evidence cache unreachable")
	err := newTestGate(t, evidenceVerifier(nil, cause)).Admit(context.Background(), Candidate{ShardID: 1, RaftAddr: "a:1"})
	if !errors.Is(err, cause) {
		t.Fatalf("Admit = %v, want it to wrap %v", err, cause)
	}
}

func TestGateRefusesOnVerifierTimeout(t *testing.T) {
	blocking := verifierFunc(func(ctx context.Context, _ Candidate) (*Evidence, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	err := newTestGate(t, blocking, WithTimeout(10*time.Millisecond)).Admit(context.Background(), Candidate{ShardID: 1, RaftAddr: "a:1"})
	if !errors.Is(err, ErrRefused) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Admit = %v, want a refusal wrapping DeadlineExceeded", err)
	}
}

// The evidence's age is read after the verifier answers, so evidence that is
// fresh when the verifier is asked and too old when it answers is refused.
func TestGateRefusesEvidenceThatAgesDuringVerification(t *testing.T) {
	now := testNow
	slow := verifierFunc(func(_ context.Context, c Candidate) (*Evidence, error) {
		ev := &Evidence{RaftAddr: c.RaftAddr, CollectedAt: now, Passed: true}
		now = now.Add(time.Minute + time.Second)
		return ev, nil
	})
	g := newTestGate(t, slow, WithClock(func() time.Time { return now }))
	var refused *RefusedError
	err := g.Admit(context.Background(), Candidate{ShardID: 1, RaftAddr: "a:1"})
	if !errors.Is(err, ErrRefused) || !errors.As(err, &refused) || !strings.Contains(refused.Reason, "more than the 1m0s allowed") {
		t.Fatalf("Admit = %v, want a refusal of evidence that is too old", err)
	}
}

func TestNilGateRefuses(t *testing.T) {
	var g *Gate
	if err := g.Admit(context.Background(), Candidate{ShardID: 1, RaftAddr: "a:1"}); !errors.Is(err, ErrRefused) {
		t.Fatalf("nil Gate Admit = %v, want ErrRefused", err)
	}
}

func TestNewRefusesBadConfig(t *testing.T) {
	v := evidenceVerifier(nil, nil)
	if _, err := New(nil, time.Minute); err == nil {
		t.Fatal("New(nil verifier) succeeded")
	}
	if _, err := New(v, 0); err == nil {
		t.Fatal("New(maxAge 0) succeeded")
	}
	if _, err := New(v, time.Minute, WithTimeout(0)); err == nil {
		t.Fatal("New(timeout 0) succeeded")
	}
	if _, err := New(v, time.Minute, WithClock(nil)); err == nil {
		t.Fatal("New(nil clock) succeeded")
	}
}
