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
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStrictBackfillRange_Bounded proves the strict scan of an
// unscoped create, or of a scope with no exclusive end, has an upper bound:
// it reads the longest client key that begins with 0xFF and stops just
// above it, as MVCCEngine's strict scan does, instead of reading to the end
// of the database. A create without the flag keeps the ordinary range.
func TestPebbleStrictBackfillRange_Bounded(t *testing.T) {
	longest := bytes.Repeat([]byte{0xFF}, protocol.MaxClientKeyLength)

	start, end := pebbleStrictBackfillRange(nil, true)
	if start != nil {
		t.Fatalf("unscoped strict start = %x, want none (the zero-length key is read)", start)
	}
	if end == nil {
		t.Fatal("unscoped strict scan has no upper bound; it would read the whole database")
	}
	if bytes.Compare(longest, end) >= 0 {
		t.Fatal("unscoped strict end does not cover the longest client key beginning with 0xFF")
	}
	if want := bytes.Repeat([]byte{0xFF}, protocol.MaxClientKeyLength+1); !bytes.Equal(end, want) {
		t.Fatalf("unscoped strict end has %d bytes, want %d 0xFF bytes", len(end), len(want))
	}

	scope := []byte{0xFF, 0xFF}
	_, end = pebbleStrictBackfillRange(scope, true)
	if end == nil {
		t.Fatal("strict scan of a scope with no exclusive end has no upper bound")
	}
	inScope := append(append([]byte{}, scope...), longest...)
	if bytes.Compare(inScope, end) >= 0 {
		t.Fatal("strict end of an all-0xFF scope does not cover its longest key")
	}
	if bytes.Compare(scope, end) >= 0 {
		t.Fatal("strict end sorts at or below its own scope")
	}

	// Without the flag the ordinary range applies, as the release before it.
	start, end = pebbleStrictBackfillRange(nil, false)
	if !bytes.Equal(start, []byte{0x00}) || !bytes.Equal(end, []byte{0xFF}) {
		t.Fatalf("non-strict unscoped range = [%x, %x), want [00, ff)", start, end)
	}
	start, end = pebbleStrictBackfillRange([]byte("db/"), true)
	if !bytes.Equal(start, []byte("db/")) || !bytes.Equal(end, []byte("db0")) {
		t.Fatalf("strict scoped range = [%q, %q), want the scope's own bounds", start, end)
	}
}
