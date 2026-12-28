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
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// TestPebbleStateMachine_SnapshotPairsEveryKeyWithItsLease: the native
// Pebble state machine (--sm pebble) answers a KV-only export's
// SnapshotPairsQuery with every client key under the prefix, past the
// 10,000-key default of a PrefixQuery, in key order, each with the lease it
// is bound to, without the lease table's records, and stops at the byte
// bound.
func TestPebbleStateMachine_SnapshotPairsEveryKeyWithItsLease(t *testing.T) {
	h := newLeaseHarness(t, leaseSMKinds[0])
	const keys = 10_001
	for i := range keys {
		h.put(fmt.Sprintf("ns/k%05d", i), "v", 0)
	}
	h.put("other", "x", 0)
	id := h.grant(60)
	h.put("ns/leased", "v", id)

	res, err := h.sm.Lookup(context.Background(), &statemachine.SnapshotPairsQuery{Prefix: []byte("ns/")})
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	pairs := res.([]statemachine.SnapshotPair)
	if len(pairs) != keys+1 {
		t.Fatalf("pairs = %d, want every one of %d", len(pairs), keys+1)
	}
	for i := 1; i < len(pairs); i++ {
		if string(pairs[i-1].Key) >= string(pairs[i].Key) {
			t.Fatalf("pairs out of key order at %d: %q, %q", i, pairs[i-1].Key, pairs[i].Key)
		}
	}
	last := pairs[len(pairs)-1]
	if string(last.Key) != "ns/leased" || last.Lease != id || pairs[0].Lease != 0 || string(pairs[0].Value) != "v" {
		t.Fatalf("last = %q on lease %d, first = %q on %d; want ns/leased on %d, first v on none", last.Key, last.Lease, pairs[0].Value, pairs[0].Lease, id)
	}

	all, err := h.sm.Lookup(context.Background(), &statemachine.SnapshotPairsQuery{})
	if err != nil || len(all.([]statemachine.SnapshotPair)) != keys+2 {
		t.Fatalf("whole keyspace: err %v; want the %d client keys only", err, keys+2)
	}

	var tooLarge *statemachine.SnapshotPairsTooLargeError
	_, err = h.sm.Lookup(context.Background(), &statemachine.SnapshotPairsQuery{Prefix: []byte("ns/"), MaxBytes: 25})
	if !errors.As(err, &tooLarge) || tooLarge.Read != 30 {
		t.Fatalf("bounded read: err = %v, want *SnapshotPairsTooLargeError at 30 bytes", err)
	}
}
