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
	"maps"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_KeyOrderCreateLaterPutSeesStagedEntries proves an
// index a value-ordered create staged in the apply batch serves the later
// entries of the same Update: a put of a value the backfill indexed is
// refused by the unique index, as it is when the put applies in an Update of
// its own, and after the Update the index serves committed storage.
func TestPebbleStateMachine_KeyOrderCreateLaterPutSeesStagedEntries(t *testing.T) {
	apply := func(t *testing.T, groups [][]sm.Entry) map[string]map[string][]string {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), t.TempDir(), nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = s.Close(context.Background()) }()
		for _, g := range groups {
			applyExtEntries(t, s, g)
		}
		if len(s.batchReplacements) != 0 {
			t.Fatalf("indexes still bound to an ended Update's batch: %d", len(s.batchReplacements))
		}
		// A put after the Update reaches committed storage.
		applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 30, 7, "zz")})
		return storeAnswers(t, s)
	}
	create := keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Unique: true})
	dup := keyOrderPut(t, 11, 9, "a")
	puts := keyOrderPuts(t, 1)

	together := apply(t, [][]sm.Entry{append(append(puts, create), dup)})
	apart := apply(t, [][]sm.Entry{puts, {create}, {dup}})
	equal := maps.EqualFunc(together, apart, func(a, b map[string][]string) bool {
		return maps.EqualFunc(a, b, slices.Equal)
	})
	if !equal {
		t.Fatalf("one Update = %v, separate Updates = %v", together, apart)
	}
	for _, answer := range together {
		for _, keys := range answer {
			if slices.Contains(keys, "doc/9") {
				t.Fatalf("a duplicate put after the create was indexed: %v", together)
			}
		}
	}
}
