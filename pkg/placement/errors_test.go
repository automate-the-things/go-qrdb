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

package placement

import (
	"errors"
	"strings"
	"testing"
)

// TestRefusalMessagesNameWhatWasRefused: each refusal names the database, the
// node and what the caller needs to act on -- the replica set to retry
// against, or the path that was refused and the remedy.
func TestRefusalMessagesNameWhatWasRefused(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		contains []string
	}{
		{
			name: "not a replica lists every replica",
			err: &NotAReplicaError{TenantID: "acme", Database: "orders", ShardID: 42, NodeID: "n3",
				Replicas: []Replica{{NodeID: "n1"}, {NodeID: "n2"}}},
			contains: []string{"n3", "acme/orders", "shard 42", "n1", ", n2"},
		},
		{
			name:     "not a replica with no replicas",
			err:      &NotAReplicaError{TenantID: "acme", Database: "orders", ShardID: 7, NodeID: "n3"},
			contains: []string{"n3", "acme/orders", "shard 7"},
		},
		{
			name:     "replica naming a path names the path and the remedy",
			err:      &ReplicaDataRootError{TenantID: "acme", Database: "orders", NodeID: "n1", DataRoot: "/srv/n1/acme"},
			contains: []string{"n1", "acme/orders", "/srv/n1/acme", "re-create the database"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.err.Error()
			for _, want := range tc.contains {
				if !strings.Contains(got, want) {
					t.Errorf("message %q does not contain %q", got, want)
				}
			}
		})
	}
}

// TestInsufficientNodesError_Error pins the human-readable message.
func TestInsufficientNodesError_Error(t *testing.T) {
	e := &InsufficientNodesError{Have: 1, Need: 3}
	want := "placement: insufficient healthy nodes: have 1, need 3"
	if e.Error() != want {
		t.Fatalf("Error() = %q, want %q", e.Error(), want)
	}
}

// TestStoreError_Error pins the message with and without a database name.
func TestStoreError_Error(t *testing.T) {
	withDB := &StoreError{TenantID: "acme", Database: "orders", Op: "put", Err: errBackend}
	if got, want := withDB.Error(), "placement: put acme/orders: backend boom"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	tenantOnly := &StoreError{TenantID: "acme", Op: "list", Err: errBackend}
	if got, want := tenantOnly.Error(), "placement: list acme: backend boom"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(withDB, errBackend) {
		t.Fatalf("Unwrap did not expose underlying error")
	}
}
