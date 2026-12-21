// SPDX-License-Identifier: AGPL-3.0-only

package store

import (
	"context"
	"reflect"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_CreateAfterOverlappingClearIsGroupingIndependent
// checks a fresh create of index "a:b" whose key range lies inside the
// range of index "a", applied in the same update after the drop or the
// staged replacement of "a", keeps its entries: the deletion of "a"'s
// entries staged in the update batch would otherwise erase the build "a:b"
// committed ahead of the batch. Applying the two entries in separate
// updates and in one update must reach the same index.
func TestPebbleStateMachine_CreateAfterOverlappingClearIsGroupingIndependent(t *testing.T) {
	// The replacement rescopes "a" (a definition change the create handler
	// rebuilds, unlike a field change alone, which it treats as an
	// idempotent re-create) after a put indexed under "a" in the same
	// update, so the replacement stages its clear in the update batch
	// (replacesInPlace refuses the in-place build) rather than building
	// in place.
	rescope := protocol.IndexCreateOptions{Rescope: true, KeyPrefix: "member/"}
	cases := []struct {
		name    string
		clear   [][]byte
		rescope bool
	}{
		{"drop", [][]byte{mustEncode(protocol.EncodeIndexDrop("a"))}, false},
		{"replacement", [][]byte{putCmd("member/2", `{"email":"y"}`), createCmd("a", "email", rescope)}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run := func(t *testing.T, grouped bool) []string {
				t.Helper()
				s := NewPebbleStateMachine(&pebble.Options{FS: vfs.NewMem()})
				if _, err := s.Open(context.Background(), "sm", nil); err != nil {
					t.Fatalf("Open: %v", err)
				}
				t.Cleanup(func() { _ = s.Close(context.Background()) })
				if _, err := applyAll(t, s, 1, createCmd("a", "email", protocol.IndexCreateOptions{}), putCmd("member/1", `{"email":"x","team":"red"}`)); err != nil {
					t.Fatalf("setup Update: %v", err)
				}
				scopeBefore := string(s.indexScopes["a"])
				create := createCmd("a:b", "email", protocol.IndexCreateOptions{})
				if grouped {
					res, err := applyAll(t, s, 10, append(append([][]byte{}, tc.clear...), create)...)
					if err != nil {
						t.Fatalf("Update: %v", err)
					}
					if res[len(res)-1].Value != 1 || (tc.rescope && res[len(res)-2].Value != 1) {
						t.Fatalf("%s, create a:b = %+v; want Value 1 for each create", tc.name, res)
					}
				} else {
					if _, err := applyAll(t, s, 10, tc.clear...); err != nil {
						t.Fatalf("Update %s: %v", tc.name, err)
					}
					if _, err := applyAll(t, s, 20, create); err != nil {
						t.Fatalf("Update create: %v", err)
					}
				}
				if tc.rescope {
					// The replacement changed the definition: a re-create
					// treated as idempotent would leave the scope as it was
					// and clear nothing.
					if got := string(s.indexScopes["a"]); got == scopeBefore {
						t.Fatalf("index a scope after the replacement = %q; want it changed from %q", got, scopeBefore)
					}
				}
				idx, ok := s.indexes["a:b"]
				if !ok {
					t.Fatal("index a:b not installed")
				}
				return indexKeys(t, idx, "x")
			}
			separate, grouped := run(t, false), run(t, true)
			if want := []string{"member/1"}; !reflect.DeepEqual(separate, want) {
				t.Fatalf("a:b after %s and create in separate updates = %q; want %q", tc.name, separate, want)
			}
			if !reflect.DeepEqual(grouped, separate) {
				t.Fatalf("a:b after %s and create in one update = %q; separate updates = %q", tc.name, grouped, separate)
			}
		})
	}
}
