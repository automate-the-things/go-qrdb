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
