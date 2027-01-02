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

package store

import (
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// hashOf returns h's replica hash.
func hashOf(t *testing.T, h *leaseHarness) uint64 {
	t.Helper()
	v, err := h.sm.GetHash()
	if err != nil {
		t.Fatalf("GetHash: %v", err)
	}
	return v
}

// The replica hash is what detects a state machine that is not a deterministic
// function of the log. The lease table is replicated state -- a replica that
// lost or never wrote it holds different leases -- so the hash must cover it;
// the last-applied index is local to each node, so the hash must not.
func TestLeaseHash_CoversTheLeaseTableAndNotLastApplied(t *testing.T) {
	for _, kind := range leaseSMKinds {
		t.Run(kind.name, func(t *testing.T) {
			a := newLeaseHarness(t, kind)
			b := newLeaseHarness(t, kind)
			// b applies the same commands at different log positions, so its
			// last-applied index differs from a's throughout.
			b.index = 1000

			a.put("k", "v", 0)
			b.put("k", "v", 0)
			if hashOf(t, a) != hashOf(t, b) {
				t.Fatal("identical state at different log positions hashes differently: the hash covers last-applied")
			}

			// A grant writes nothing but the lease table.
			a.grant(60)
			if hashOf(t, a) == hashOf(t, b) {
				t.Fatal("a replica holding a lease the other lacks hashes the same: the hash does not cover the lease table")
			}

			b.grant(60)
			if hashOf(t, a) != hashOf(t, b) {
				t.Fatal("replicas that applied the same grants hash differently")
			}

			// Binding a key changes the table too.
			id := a.grant(30)
			b.grant(30)
			a.applyOK(protocol.EncodeMVCCPut([]byte("bound"), []byte("x"), id))
			b.applyOK(protocol.EncodeMVCCPut([]byte("bound"), []byte("x"), 0))
			if hashOf(t, a) == hashOf(t, b) {
				t.Fatal("a key bound to a lease on one replica and to none on the other hashes the same")
			}
		})
	}
}
