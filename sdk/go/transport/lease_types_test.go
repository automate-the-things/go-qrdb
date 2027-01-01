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

package transport

import "testing"

// TestFirstLeaseID_FindsTheFirstNonZero proves FirstLeaseID scans in order
// and reports the first op naming a lease, skipping ones that do not --
// the shared helper every remote transport's own mapOpsNotFoundError now
// calls instead of duplicating this loop (go-qrdb#591's review,
// non-blocking).
func TestFirstLeaseID_FindsTheFirstNonZero(t *testing.T) {
	ops := []Op{
		{Type: OpPut, Key: []byte("a")},
		{Type: OpPut, Key: []byte("b"), LeaseID: 42},
		{Type: OpPut, Key: []byte("c"), LeaseID: 7},
	}
	id, found := FirstLeaseID(ops)
	if !found {
		t.Fatal("expected a lease ID to be found")
	}
	if id != 42 {
		t.Errorf("id = %d, want 42 (the first op naming one)", id)
	}
}

// TestFirstLeaseID_NoneFound proves the floor: no op names a lease.
func TestFirstLeaseID_NoneFound(t *testing.T) {
	ops := []Op{
		{Type: OpPut, Key: []byte("a")},
		{Type: OpGet, Key: []byte("b")},
	}
	if _, found := FirstLeaseID(ops); found {
		t.Fatal("expected no lease ID to be found")
	}
}
