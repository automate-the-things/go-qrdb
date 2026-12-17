// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package store

import (
	"bytes"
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

// catalogRecord returns the committed index-catalog record of by_n, nil when
// there is none.
func catalogRecord(t *testing.T, s *PebbleStateMachine) []byte {
	t.Helper()
	v, closer, err := s.db.Get(index.CatalogKey("by_n"))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		t.Fatalf("catalog get: %v", err)
	}
	defer func() { _ = closer.Close() }()
	return bytes.Clone(v)
}

// TestPebbleStateMachine_KeyOrderRebuildFailedCommitChangesNothing proves the
// clear, the backfill and the catalog record of a value-ordered rebuild are
// staged in one apply batch (go-qrdb#2633): an Update whose commit fails
// leaves the index's committed entries and its catalog record as they were,
// so a reopened store serves the index it served before.
func TestPebbleStateMachine_KeyOrderRebuildFailedCommitChangesNothing(t *testing.T) {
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
	applyExtEntries(t, s, append(keyOrderPuts(t, 1), keyOrderCreate(10, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true})))
	wantAnswers := storeAnswers(t, s)
	wantRecord := catalogRecord(t, s)
	if wantRecord == nil {
		t.Fatal("the ordered create recorded no catalog definition")
	}

	// A rescope to one key rebuilds the index: it clears every entry and
	// backfills one. Its Update's commit fails.
	commitFailed := errors.New("commit failed")
	orig := commitPebbleBatch
	commitPebbleBatch = func(*pebble.Batch) error { return commitFailed }
	rescope := keyOrderCreate(11, "n", protocol.IndexCreateOptions{KeyOrder: true, KeyOrderRecord: true, Rescope: true, KeyPrefix: "doc/0"})
	err := s.Update(context.Background(), []sm.Entry{rescope}, make([]sm.Result, 1))
	commitPebbleBatch = orig
	if !errors.Is(err, commitFailed) {
		t.Fatalf("Update with a failed commit: err = %v, want %v", err, commitFailed)
	}
	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after a failed commit = %q, want %q", got, wantRecord)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	s = open()
	defer func() { _ = s.Close(context.Background()) }()
	if got := catalogRecord(t, s); !bytes.Equal(got, wantRecord) {
		t.Fatalf("catalog record after reopen = %q, want %q", got, wantRecord)
	}
	if got := storeAnswers(t, s); !maps.EqualFunc(got, wantAnswers, func(a, b map[string][]string) bool {
		return maps.EqualFunc(a, b, slices.Equal)
	}) {
		t.Fatalf("index after a failed rebuild and reopen = %v, want the entries before it %v", got, wantAnswers)
	}
}
