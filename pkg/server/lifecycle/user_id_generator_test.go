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

package lifecycle

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/useridgen"
)

// TestNodeUserIDGenerator_UsesTheProcessGenerator pins go-qrdb#2608: the
// generator BuildServices' user stores draw from is the process's one for the
// replica id (useridgen.For), the one a composer's own user stores take too,
// rather than a second generator with the same node seed, whose sequence
// would repeat the first one's ids within a millisecond.
func TestNodeUserIDGenerator_UsesTheProcessGenerator(t *testing.T) {
	shared, err := useridgen.For(1)
	if err != nil {
		t.Fatalf("useridgen.For(1): %v", err)
	}
	got, err := nodeUserIDGenerator(Infra{ReplicaID: 1})
	if err != nil {
		t.Fatalf("nodeUserIDGenerator: %v", err)
	}
	if got != shared {
		t.Fatalf("nodeUserIDGenerator = %p, want the process's generator %p", got, shared)
	}
}

// TestNodeUserIDGenerator_ReplicaRange covers the seed: a generator seeded
// with the replica id (zero maps to node 1), and an out-of-range replica id refused.
func TestNodeUserIDGenerator_ReplicaRange(t *testing.T) {
	gen, err := nodeUserIDGenerator(Infra{})
	if err != nil {
		t.Fatalf("nodeUserIDGenerator(replica 0): %v", err)
	}
	if gen == nil {
		t.Fatal("nodeUserIDGenerator(replica 0) returned no generator")
	}
	if _, err := nodeUserIDGenerator(Infra{ReplicaID: 1024}); err == nil {
		t.Fatal("nodeUserIDGenerator(replica 1024) built a generator outside the Snowflake node range")
	}
}
