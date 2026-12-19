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

// Package joinattest is the fresh-attestation check a replica passes before
// it is added to a Raft group (SPEC row ephemeral-replica-join).
//
// qrdb owns this seam and nothing behind it: the concrete Verifier -- quote
// verification against an attestation key, a measurement baseline, an
// evidence cache -- is go-xkms's and is passed in. qrdb never parses
// evidence. The Gate judges the Verifier's verdict: it admits a candidate
// only on a passing verdict about that candidate's own Raft address, on
// evidence collected no longer ago than the Gate's maximum age and not in the
// future. Every other outcome -- an error, no verdict, a verdict about
// another node, a failed, stale, undated or future-dated verdict, a timeout
// -- refuses the join.
package joinattest

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Candidate is the replica a join would add: the group and the Raft address
// of the node that would host it.
type Candidate struct {
	ShardID  uint64
	RaftAddr string
}

// Evidence is a Verifier's verdict about one node's measured state.
type Evidence struct {
	// RaftAddr is the Raft address of the node the judged evidence belongs
	// to. The Gate refuses a verdict about any node but the candidate.
	RaftAddr string

	// CollectedAt is when the judged evidence was collected. The Gate
	// refuses a zero value, a value in the future and a value older than
	// its maximum age, whatever age the Verifier itself allows.
	CollectedAt time.Time

	// Passed is the Verifier's verdict.
	Passed bool

	// Reason names every failed check, for the refusal.
	Reason string
}

// Verifier renders a verdict on a join candidate's attestation. It must
// return an error rather than a verdict when it cannot decide; the Gate
// refuses on any error.
type Verifier interface {
	VerifyJoin(ctx context.Context, c Candidate) (*Evidence, error)
}

// ErrRefused is the error every refusal of the Gate matches (errors.Is).
var ErrRefused = errors.New("joinattest: replica join refused: no fresh attestation")

// RefusedError is the Gate's refusal of one candidate. Err is the
// Verifier's error, when it returned one.
type RefusedError struct {
	Candidate Candidate
	Reason    string
	Err       error
}

// Error names the candidate and why it was refused.
func (e *RefusedError) Error() string {
	msg := fmt.Sprintf("joinattest: replica join of shard %d on %q refused: %s", e.Candidate.ShardID, e.Candidate.RaftAddr, e.Reason)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the Verifier's error, if any.
func (e *RefusedError) Unwrap() error { return e.Err }

// Is matches ErrRefused.
func (e *RefusedError) Is(target error) bool { return target == ErrRefused }

// DefaultTimeout bounds one Verifier call when the Gate is built without
// WithTimeout.
const DefaultTimeout = 10 * time.Second

// Gate admits a join candidate only with fresh, passing attestation. It is
// safe for concurrent use when its Verifier is.
type Gate struct {
	verifier Verifier
	maxAge   time.Duration
	timeout  time.Duration
	now      func() time.Time
}

// Option configures a Gate.
type Option func(*Gate)

// WithClock makes the Gate read the time from now (tests).
func WithClock(now func() time.Time) Option {
	return func(g *Gate) { g.now = now }
}

// WithTimeout bounds each Verifier call; a call that does not answer in
// time refuses the join.
func WithTimeout(d time.Duration) Option {
	return func(g *Gate) { g.timeout = d }
}

// New returns a Gate that asks v and admits evidence no older than maxAge.
// A nil Verifier, a maxAge that is not positive and a timeout that is not
// positive are refused.
func New(v Verifier, maxAge time.Duration, opts ...Option) (*Gate, error) {
	if v == nil {
		return nil, errors.New("joinattest: a verifier is required")
	}
	if maxAge <= 0 {
		return nil, fmt.Errorf("joinattest: maximum evidence age must be positive, got %s", maxAge)
	}
	g := &Gate{verifier: v, maxAge: maxAge, timeout: DefaultTimeout, now: time.Now}
	for _, opt := range opts {
		opt(g)
	}
	if g.timeout <= 0 {
		return nil, fmt.Errorf("joinattest: verifier timeout must be positive, got %s", g.timeout)
	}
	if g.now == nil {
		return nil, errors.New("joinattest: a clock is required")
	}
	return g, nil
}

// Admit returns nil only when the Verifier passes fresh evidence about c's
// own node; otherwise a *RefusedError matching ErrRefused. A nil Gate
// refuses: a caller that holds one means attestation is required.
func (g *Gate) Admit(ctx context.Context, c Candidate) error {
	if g == nil || g.verifier == nil {
		return &RefusedError{Candidate: c, Reason: "no attestation verifier"}
	}
	if c.RaftAddr == "" {
		return &RefusedError{Candidate: c, Reason: "candidate has no Raft address"}
	}
	vctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()
	ev, err := g.verifier.VerifyJoin(vctx, c)
	if err != nil {
		return &RefusedError{Candidate: c, Reason: "attestation could not be verified", Err: err}
	}
	if ev == nil {
		return &RefusedError{Candidate: c, Reason: "verifier returned no verdict"}
	}
	if ev.RaftAddr != c.RaftAddr {
		return &RefusedError{Candidate: c, Reason: fmt.Sprintf("evidence belongs to %q, not the candidate", ev.RaftAddr)}
	}
	if !ev.Passed {
		reason := ev.Reason
		if reason == "" {
			reason = "unspecified"
		}
		return &RefusedError{Candidate: c, Reason: "attestation failed: " + reason}
	}
	if ev.CollectedAt.IsZero() {
		return &RefusedError{Candidate: c, Reason: "evidence has no collection time"}
	}
	now := g.now()
	if ev.CollectedAt.After(now) {
		return &RefusedError{Candidate: c, Reason: fmt.Sprintf("evidence collected in the future (%s)", ev.CollectedAt.UTC().Format(time.RFC3339))}
	}
	if age := now.Sub(ev.CollectedAt); age > g.maxAge {
		return &RefusedError{Candidate: c, Reason: fmt.Sprintf("evidence is %s old, more than the %s allowed", age.Round(time.Second), g.maxAge)}
	}
	return nil
}
