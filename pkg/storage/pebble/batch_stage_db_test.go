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

package pebble

import (
	"errors"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// openStageDB opens a real in-memory Pebble database holding k/1 = marker.
func openStageDB(t *testing.T, marker string) *pebble.DB {
	t.Helper()
	db, err := pebble.Open("", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := db.Set([]byte("k/1"), []byte(marker), pebble.NoSync); err != nil {
		t.Fatalf("seed: %v", err)
	}
	return db
}

// Stage binds the batch to the staging store's database: a batch over
// another database is refused on every method, and the caller's batch is
// left as it was (#1804).
func TestBatch_StageAgainstOtherDBRefused(t *testing.T) {
	dbA := openStageDB(t, "a")
	dbB := openStageDB(t, "b")
	a := NewFromDB(dbA, false)

	own := dbA.NewIndexedBatch()
	defer func() { _ = own.Close() }()
	staged := a.Stage(own)
	if v, err := staged.Get([]byte("k/1")); err != nil || string(v) != "a" {
		t.Fatalf("Stage(A's batch).Get = %q, %v; want A's marker", v, err)
	}
	if err := staged.Set([]byte("k/2"), []byte("v")); err != nil {
		t.Fatalf("Stage(A's batch).Set: %v", err)
	}

	foreign := dbB.NewIndexedBatch()
	defer func() { _ = foreign.Close() }()
	refused := a.Stage(foreign)
	v, err := refused.Get([]byte("k/1"))
	if v != nil || !errors.Is(err, ErrForeignBatch) {
		t.Errorf("Stage(B's batch).Get = %q, %v; want ErrForeignBatch", v, err)
	}
	if err := refused.Set([]byte("k/2"), []byte("v")); !errors.Is(err, ErrForeignBatch) {
		t.Errorf("Stage(B's batch).Set = %v; want ErrForeignBatch", err)
	}
	if err := refused.Delete([]byte("k/1")); !errors.Is(err, ErrForeignBatch) {
		t.Errorf("Stage(B's batch).Delete = %v; want ErrForeignBatch", err)
	}
	if err := refused.DeleteRange([]byte("k/"), []byte("k0")); !errors.Is(err, ErrForeignBatch) {
		t.Errorf("Stage(B's batch).DeleteRange = %v; want ErrForeignBatch", err)
	}
	it := refused.NewIterator(nil)
	if it.SeekToFirst() || !errors.Is(it.Error(), ErrForeignBatch) {
		t.Errorf("Stage(B's batch).NewIterator: valid or error %v; want ErrForeignBatch", it.Error())
	}
	_ = it.Close()
	if err := refused.Commit(); !errors.Is(err, ErrForeignBatch) {
		t.Errorf("Stage(B's batch).Commit = %v; want ErrForeignBatch", err)
	}
	if err := refused.Close(); err != nil {
		t.Errorf("Stage(B's batch).Close = %v; want nil", err)
	}
	if !foreign.Empty() {
		t.Error("the refused stage wrote into B's batch")
	}
	// The caller still owns B's batch: Close left it usable.
	if err := foreign.Set([]byte("k/3"), []byte("v"), nil); err != nil {
		t.Errorf("B's batch after the refused stage closed: %v", err)
	}

	if b := a.Stage(nil); !errors.Is(b.Set([]byte("k"), []byte("v")), ErrForeignBatch) {
		t.Error("Stage(nil) was not refused")
	}
}
