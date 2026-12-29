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
	"maps"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_DelayedRescopeKeepsRevisedForm proves a rescope
// without the key-order record flag, committed after the revised create of a
// unique ordered text index, keeps the revised form (go-qrdb#2633): the index
// stays at the ordered text encoding, marked, unique and at the new scope, and
// its catalog record carries the flag, after the rescope and after a reopen.
func TestPebbleStateMachine_DelayedRescopeKeepsRevisedForm(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	open := func() *PebbleStateMachine {
		t.Helper()
		s := NewPebbleStateMachine(nil)
		if _, err := s.Open(context.Background(), dir, nil); err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	}
	s := open()
	applyExtEntries(t, s, append(keyOrderPuts(t, 1),
		keyOrderCreate(10, "n", protocol.IndexCreateOptions{Unique: true, KeyOrder: true, KeyOrderRecord: true})))
	// Proposed before featuregate.IndexKeyOrderRecord: no flag, no key-order
	// option.
	applyExtEntries(t, s, []sm.Entry{keyOrderCreate(11, "n", protocol.IndexCreateOptions{Unique: true, Rescope: true, KeyPrefix: "doc/1"})})

	want := map[string][]string{"a1": {"doc/1"}}
	check := func(t *testing.T, s *PebbleStateMachine, when string) {
		t.Helper()
		idx, ok := s.indexes["by_n"]
		if !ok {
			t.Fatalf("%s: the index is gone", when)
		}
		if got := index.TextEncodingOf(idx); got != index.TextEncodingVersion {
			t.Fatalf("%s: text encoding = %d, want %d", when, got, index.TextEncodingVersion)
		}
		if !s.indexKeyOrderRecord["by_n"] {
			t.Fatalf("%s: lost the revised form's mark", when)
		}
		v, closer, err := s.db.Get(index.CatalogKey("by_n"))
		if errors.Is(err, pebble.ErrNotFound) {
			t.Fatalf("%s: left no catalog record", when)
		}
		if err != nil {
			t.Fatalf("%s: catalog get: %v", when, err)
		}
		_, _, opts, err := protocol.DecodeIndexCreateOpts(v)
		_ = closer.Close()
		if err != nil {
			t.Fatalf("%s: DecodeIndexCreateOpts: %v", when, err)
		}
		if !opts.KeyOrderRecord || !opts.KeyOrder || !opts.Unique || opts.KeyPrefix != "doc/1" {
			t.Fatalf("%s: catalog record = %+v, want the revised form, unique, at doc/1", when, opts)
		}
		got, err := s.Lookup(context.Background(), index.IndexScanRequest{IndexName: "by_n"})
		if err != nil {
			t.Fatalf("%s: index scan: %v", when, err)
		}
		answer := make(map[string][]string)
		for term, keys := range got.(map[string][][]byte) {
			for _, k := range keys {
				answer[term] = append(answer[term], string(k))
			}
			slices.Sort(answer[term])
		}
		if !maps.EqualFunc(answer, want, slices.Equal) {
			t.Fatalf("%s: index = %v, want %v", when, answer, want)
		}
	}
	check(t, s, "after the rescope")

	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	check(t, s, "after a reopen")

	// The index stays unique: a second key in scope with a1 is not indexed.
	applyExtEntries(t, s, []sm.Entry{keyOrderPut(t, 12, 10, "a1")})
	check(t, s, "after a duplicate put")
}
