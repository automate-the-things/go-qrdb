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
	"errors"
	"testing"
)

// Codex round 20 P1: a non-system shard's candidate with no live
// advertisement was admitted without a membership check. It is admitted
// only as a committed system-shard member; anything else is unannounced
// and refused.
func TestAdmitReplica_DataShardRefusesAnUnannouncedNonMember(t *testing.T) {
	g, _, _ := startAdmissionGate(t)
	_, err := g.AdmitReplicaAt(dedicatedShard, "n9:7000")
	var unannounced *UnannouncedCandidateError
	if !errors.As(err, &unannounced) {
		t.Fatalf("AdmitReplicaAt(data shard, unannounced non-member) = %v, want *UnannouncedCandidateError", err)
	}
	if unannounced.ShardID != dedicatedShard || unannounced.Address != "n9:7000" {
		t.Fatalf("refusal names shard %d address %q", unannounced.ShardID, unannounced.Address)
	}
}

// A committed system-shard member with nothing live is still admitted to a
// data shard: its release is on record and it is judged by features.
func TestAdmitReplica_DataShardAdmitsACommittedMember(t *testing.T) {
	g, _, _ := startAdmissionGate(t)
	if _, err := g.AdmitReplicaAt(dedicatedShard, "n3:7000"); err != nil {
		t.Fatalf("AdmitReplicaAt(data shard, committed member n3) = %v, want admitted", err)
	}
}
