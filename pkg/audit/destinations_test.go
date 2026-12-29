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

package audit

import "testing"

// TestDestinations_FlattensNestedAggregates proves the trails of the
// production shape aggregate(aggregate(chain, ring, slog), replicated) are
// listed one per leaf, in order, with nil children skipped.
func TestDestinations_FlattensNestedAggregates(t *testing.T) {
	ring := NewRingBuffer(8)
	slog := NewSlogSink()
	replicated := NewRingBuffer(8)
	sink := NewAggregateLogger(NewAggregateLogger(ring, nil, slog), replicated)

	got := Destinations(sink)
	want := []AuditLogger{ring, slog, replicated}
	if len(got) != len(want) {
		t.Fatalf("Destinations = %d trails, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Destinations[%d] = %T %p, want %T %p", i, got[i], got[i], want[i], want[i])
		}
	}

	if one := Destinations(ring); len(one) != 1 || one[0] != ring {
		t.Fatalf("Destinations(leaf) = %v, want the leaf itself", one)
	}
	if none := Destinations(nil); len(none) != 0 {
		t.Fatalf("Destinations(nil) = %v, want none", none)
	}
}
