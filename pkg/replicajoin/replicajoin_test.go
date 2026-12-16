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

package replicajoin

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

const peerThumb = "sha256:joining-replica"

var testNow = time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

type fakeVerifier struct {
	verdict *auth.PeerAttestation
	err     error
	calls   int
}

func (f *fakeVerifier) VerifyPeer(_ context.Context, _ auth.AttestedPeer) (*auth.PeerAttestation, error) {
	f.calls++
	return f.verdict, f.err
}

func passing(collected time.Time) *auth.PeerAttestation {
	return &auth.PeerAttestation{
		PeerThumbprint: peerThumb,
		CollectedAt:    collected,
		Passed:         true,
		Failure:        auth.PeerAttestationFailureNone,
	}
}

func newTestGate(t *testing.T, v auth.PeerAttestationVerifier) *Gate {
	t.Helper()
	g, err := NewGate(Config{Verifier: v, MaxEvidenceAge: time.Minute, Now: func() time.Time { return testNow }})
	if err != nil {
		t.Fatalf("NewGate: %v", err)
	}
	return g
}

func TestNewGate_RefusesIncompleteConfig(t *testing.T) {
	if _, err := NewGate(Config{MaxEvidenceAge: time.Minute}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("no verifier: err = %v, want ErrInvalidConfig", err)
	}
	for _, age := range []time.Duration{0, -time.Second} {
		if _, err := NewGate(Config{Verifier: &fakeVerifier{}, MaxEvidenceAge: age}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("max age %s: err = %v, want ErrInvalidConfig", age, err)
		}
	}
}

func TestGate_AdmitsFreshPassingAttestation(t *testing.T) {
	v := &fakeVerifier{verdict: passing(testNow.Add(-30 * time.Second))}
	if err := newTestGate(t, v).Admit(context.Background(), auth.AttestedPeer{Thumbprint: peerThumb}); err != nil {
		t.Fatalf("Admit: %v, want nil", err)
	}
	if v.calls != 1 {
		t.Fatalf("verifier calls = %d, want 1", v.calls)
	}
}

func TestGate_RefusesWithoutFreshAttestation(t *testing.T) {
	failed := passing(testNow)
	failed.Passed = false
	failed.Failure = auth.PeerAttestationFailureCryptographic
	failed.Reason = "pcr 7 mismatch"

	inconsistent := passing(testNow)
	inconsistent.Failure = auth.PeerAttestationFailureAbsence

	otherPeer := passing(testNow)
	otherPeer.PeerThumbprint = "sha256:someone-else"

	cases := []struct {
		name    string
		peer    string
		verdict *auth.PeerAttestation
		err     error
		want    string
	}{
		{name: "verifier error", peer: peerThumb, err: errors.New("evidence cache unreachable"), want: "evidence cache unreachable"},
		{name: "no verdict", peer: peerThumb, want: "no verdict"},
		{name: "failed verdict", peer: peerThumb, verdict: failed, want: "pcr 7 mismatch"},
		{name: "passed with a failure class", peer: peerThumb, verdict: inconsistent, want: "failed attestation"},
		{name: "verdict for another peer", peer: peerThumb, verdict: otherPeer, want: "not " + peerThumb},
		{name: "peer without thumbprint", peer: "", verdict: passing(testNow), want: "no certificate thumbprint"},
		{name: "no collection time", peer: peerThumb, verdict: passing(time.Time{}), want: "no collection time"},
		{name: "evidence from the future", peer: peerThumb, verdict: passing(testNow.Add(time.Second)), want: "future"},
		{name: "stale evidence", peer: peerThumb, verdict: passing(testNow.Add(-time.Minute - time.Second)), want: "old, maximum"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := &fakeVerifier{verdict: tc.verdict, err: tc.err}
			err := newTestGate(t, v).Admit(context.Background(), auth.AttestedPeer{Thumbprint: tc.peer})
			if !errors.Is(err, ErrNotAttested) {
				t.Fatalf("Admit: err = %v, want ErrNotAttested", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Admit: err = %q, want it to name %q", err, tc.want)
			}
			if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("Admit: err = %v, want it to wrap the verifier's error", err)
			}
		})
	}
}

func TestGate_NilGateRefuses(t *testing.T) {
	var g *Gate
	if err := g.Admit(context.Background(), auth.AttestedPeer{Thumbprint: peerThumb}); !errors.Is(err, ErrNotAttested) {
		t.Fatalf("nil gate: err = %v, want ErrNotAttested", err)
	}
}

// fakeGroup is a Raft group whose state is a set of files at an index.
type fakeGroup struct {
	files map[string]string
	index uint64
	err   error
	calls int
}

func (g *fakeGroup) Restore(_ context.Context, dir string) (uint64, error) {
	g.calls++
	for name, body := range g.files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			return 0, err
		}
	}
	if g.err != nil {
		return 0, g.err
	}
	return g.index, nil
}

func readDir(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	out := make(map[string]string, len(entries))
	for _, e := range entries {
		body, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatalf("ReadFile %s: %v", e.Name(), err)
		}
		out[e.Name()] = string(body)
	}
	return out
}

// rolledBackDir is a replica data directory restored from an old copy: an
// older state than the group's, plus a file the group no longer has.
func rolledBackDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "replica")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"state": "k=v1 index=10", "stale-log": "entries 1-10"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func TestJoin_RolledBackReplicaRejoinsWithGroupState(t *testing.T) {
	dir := rolledBackDir(t)
	group := &fakeGroup{files: map[string]string{"state": "k=v2 index=42"}, index: 42}
	gate := newTestGate(t, &fakeVerifier{verdict: passing(testNow)})

	index, err := Join(context.Background(), gate, auth.AttestedPeer{Thumbprint: peerThumb}, dir, group)
	if err != nil {
		t.Fatalf("Join: %v", err)
	}
	if index != 42 {
		t.Fatalf("Join index = %d, want the group's 42", index)
	}
	got := readDir(t, dir)
	if len(got) != 1 || got["state"] != "k=v2 index=42" {
		t.Fatalf("data dir after join = %v, want only the group's state", got)
	}
}

func TestJoin_UnattestedReplicaIsRefusedAndUntouched(t *testing.T) {
	dir := rolledBackDir(t)
	before := readDir(t, dir)
	group := &fakeGroup{files: map[string]string{"state": "k=v2"}, index: 42}
	gate := newTestGate(t, &fakeVerifier{verdict: passing(testNow.Add(-time.Hour))})

	_, err := Join(context.Background(), gate, auth.AttestedPeer{Thumbprint: peerThumb}, dir, group)
	if !errors.Is(err, ErrNotAttested) {
		t.Fatalf("Join: err = %v, want ErrNotAttested", err)
	}
	if group.calls != 0 {
		t.Fatalf("group asked for state %d times for a refused replica, want 0", group.calls)
	}
	after := readDir(t, dir)
	if len(after) != len(before) || after["state"] != before["state"] || after["stale-log"] != before["stale-log"] {
		t.Fatalf("refused replica's dir changed: before %v, after %v", before, after)
	}
}

func TestJoin_FailedRestoreLeavesNoState(t *testing.T) {
	dir := rolledBackDir(t)
	cause := errors.New("leader snapshot stream reset")
	group := &fakeGroup{files: map[string]string{"partial": "half"}, err: cause}
	gate := newTestGate(t, &fakeVerifier{verdict: passing(testNow)})

	_, err := Join(context.Background(), gate, auth.AttestedPeer{Thumbprint: peerThumb}, dir, group)
	if !errors.Is(err, cause) {
		t.Fatalf("Join: err = %v, want it to wrap %v", err, cause)
	}
	if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("data dir after failed restore: stat err = %v, want it removed", statErr)
	}
}

func TestJoin_RefusesMissingGroupAndUnsafeDir(t *testing.T) {
	gate := newTestGate(t, &fakeVerifier{verdict: passing(testNow)})
	peer := auth.AttestedPeer{Thumbprint: peerThumb}
	dir := rolledBackDir(t)

	if _, err := Join(context.Background(), gate, peer, dir, nil); err == nil || !strings.Contains(err.Error(), "no group") {
		t.Fatalf("nil group: err = %v, want a refusal", err)
	}
	if got := readDir(t, dir); len(got) != 2 {
		t.Fatalf("nil group touched the data dir: %v", got)
	}
	for _, bad := range []string{"", "/"} {
		if _, err := Join(context.Background(), gate, peer, bad, &fakeGroup{}); err == nil || !strings.Contains(err.Error(), "refusing data directory") {
			t.Fatalf("dir %q: err = %v, want a refusal", bad, err)
		}
	}
}
