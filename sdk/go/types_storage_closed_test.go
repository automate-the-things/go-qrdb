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

package sdk

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// The sentinel crosses the SDK boundary as a VALUE alias, not a copy. A
// redeclaration would look identical and never match, which is the failure
// mode the errors convention warns about (handbook errors.md §4).
func TestErrStorageClosedIsTheSameValue(t *testing.T) {
	if ErrStorageClosed != error(storage.ErrStorageClosed) {
		t.Fatal("sdk.ErrStorageClosed is not pkg/storage's sentinel value")
	}
	if !errors.Is(&storage.ClosedError{}, ErrStorageClosed) {
		t.Fatal("a backend's ClosedError does not match sdk.ErrStorageClosed")
	}
}

// A consumer of the SDK never imports pkg/storage (00 L3), so every closed
// condition it can meet must be reachable from the SDK surface alone.
func TestIsStorageClosedCoversEveryClosedProducer(t *testing.T) {
	closed := map[string]error{
		"storage ClosedError": &StorageClosedError{},
		"storage sentinel":    ErrStorageClosed,
		"wrapped in OpError":  &storage.OpError{Op: "set", Err: &StorageClosedError{}},
		"wrapped in Batch":    &storage.BatchError{Op: "commit", Err: &StorageClosedError{}},
		"local backend":       &backend.BackendClosedError{},
	}
	for name, err := range closed {
		t.Run(name, func(t *testing.T) {
			if !IsStorageClosed(err) {
				t.Fatalf("IsStorageClosed(%v) = false, want true", err)
			}
			if !errors.Is(err, ErrStorageClosed) {
				t.Fatalf("errors.Is(%v, ErrStorageClosed) = false, want true", err)
			}
		})
	}
}

// The predicate must stay narrow: a closed CLIENT is the caller's own handle,
// a different fact from the store going away underneath it, and collapsing the
// two would let a genuine misuse read as an orderly shutdown.
func TestIsStorageClosedRejectsOtherClosures(t *testing.T) {
	others := map[string]error{
		"nil":            nil,
		"client closed":  &ClientClosedError{},
		"key not found":  storage.ErrKeyNotFound,
		"unrelated":      errors.New("disk on fire"),
		"wrapped unrel.": &storage.OpError{Op: "set", Err: errors.New("disk on fire")},
	}
	for name, err := range others {
		t.Run(name, func(t *testing.T) {
			if IsStorageClosed(err) {
				t.Fatalf("IsStorageClosed(%v) = true, want false", err)
			}
		})
	}
}
