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

// go-qrdb#268: this engine's directory fsync was always correct. What was NOT
// guarded is that it stays the same fsync as everywhere else -- it was a
// private second copy of the primitive, and a private copy is what drifts.
// These tests pin the engine to the shared implementation by failing it at the
// shared seam: they pass only while this package routes through
// pkg/util/fsync, so restoring a local copy fails them.
package file

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/memdir"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync"
)

// TestSet_RoutesItsDirectorySyncThroughTheSharedPrimitive.
func TestSet_RoutesItsDirectorySyncThroughTheSharedPrimitive(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })

	sentinel := errors.New("directory sync refused")
	t.Cleanup(fsync.SetForTest(func(string) error { return sentinel }))

	if err := e.Set([]byte("k"), []byte("v")); !errors.Is(err, sentinel) {
		t.Fatalf("Set = %v; want the shared primitive's sync failure. If this passes, the "+
			"engine has stopped using pkg/util/fsync and has a private copy of the "+
			"directory fsync again", err)
	}
}

// TestBatch_RoutesItsJournalDirectorySyncThroughTheSharedPrimitive: the
// journal's publish is the batch's commit point, and it must be durable
// through the same one implementation.
func TestBatch_RoutesItsJournalDirectorySyncThroughTheSharedPrimitive(t *testing.T) {
	e, err := New(memdir.TempDir(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = e.Close() })

	sentinel := errors.New("directory sync refused")
	t.Cleanup(fsync.SetForTest(func(string) error { return sentinel }))

	if err := e.writeJournal([]byte("image")); !errors.Is(err, sentinel) {
		t.Fatalf("writeJournal = %v; want the shared primitive's sync failure", err)
	}
}
