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

package featuregate

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/joinattest"
)

// attestVerifier answers every join with evidence collected at collected
// about the node at addr (empty: the candidate's own address).
type attestVerifier struct {
	addr      string
	collected time.Time
	passed    bool
	asked     []joinattest.Candidate
}

func (v *attestVerifier) VerifyJoin(_ context.Context, c joinattest.Candidate) (*joinattest.Evidence, error) {
	v.asked = append(v.asked, c)
	addr := v.addr
	if addr == "" {
		addr = c.RaftAddr
	}
	return &joinattest.Evidence{RaftAddr: addr, CollectedAt: v.collected, Passed: v.passed, Reason: "baseline mismatch"}, nil
}

func attestingGate(t *testing.T, v *attestVerifier) *Gate {
	t.Helper()
	g, _, _ := startAdmissionGate(t)
	attest, err := joinattest.New(v, time.Minute)
	if err != nil {
		t.Fatalf("joinattest.New: %v", err)
	}
	g.attest = attest
	return g
}

// SPEC row ephemeral-replica-join: a replica joins a group only with a fresh
// attestation. n3 is a committed member the gate otherwise admits
// (TestAdmitReplica_DataShardAdmitsACommittedMember).
func TestAdmitReplicaAt_AdmitsAFreshlyAttestedReplica(t *testing.T) {
	v := &attestVerifier{collected: time.Now().Add(-10 * time.Second), passed: true}
	g := attestingGate(t, v)
	if _, err := g.AdmitReplicaAt(dedicatedShard, "n3:7000"); err != nil {
		t.Fatalf("AdmitReplicaAt(fresh attestation) = %v, want admitted", err)
	}
	want := joinattest.Candidate{ShardID: dedicatedShard, RaftAddr: "n3:7000"}
	if len(v.asked) != 1 || v.asked[0] != want {
		t.Fatalf("verifier asked %+v, want [%+v]", v.asked, want)
	}
}

func TestAdmitReplicaAt_RefusesAReplicaWithoutFreshAttestation(t *testing.T) {
	tests := []struct {
		name string
		v    *attestVerifier
	}{
		{"stale", &attestVerifier{collected: time.Now().Add(-time.Hour), passed: true}},
		{"failed", &attestVerifier{collected: time.Now(), passed: false}},
		{"another node's", &attestVerifier{addr: "n2:7000", collected: time.Now(), passed: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := attestingGate(t, tt.v)
			b, err := g.AdmitReplicaAt(dedicatedShard, "n3:7000")
			if !errors.Is(err, joinattest.ErrRefused) {
				t.Fatalf("AdmitReplicaAt = %v, want joinattest.ErrRefused", err)
			}
			if b.Required || b.ConfigChangeID != 0 {
				t.Fatalf("refusal carries binding %+v", b)
			}
			if err := g.AdmitReplica(systemShard, "n3:7000"); !errors.Is(err, joinattest.ErrRefused) {
				t.Fatalf("AdmitReplica(system shard) = %v, want joinattest.ErrRefused", err)
			}
		})
	}
}
