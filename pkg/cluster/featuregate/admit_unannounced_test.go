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

package featuregate

import (
	"context"
	"errors"
	"testing"
)

// Codex round 20 P1: a non-system shard's candidate with no live
// advertisement was admitted without a membership check. It is admitted
// only as a committed system-shard member; anything else is unannounced
// and refused.
func TestAdmitReplica_DataShardRefusesAnUnannouncedNonMember(t *testing.T) {
	g, _, _ := startAdmissionGate(t)
	_, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n9:7000")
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
	if _, err := g.AdmitReplicaAt(context.Background(), dedicatedShard, "n3:7000"); err != nil {
		t.Fatalf("AdmitReplicaAt(data shard, committed member n3) = %v, want admitted", err)
	}
}
