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

package migratefault

import (
	"errors"
	"testing"
)

// TestSwapStoreDir_NothingSet: with nothing installed every swap runs as
// built, so SwapStoreDir reports no override.
func TestSwapStoreDir_NothingSet(t *testing.T) {
	if fn := SwapStoreDir(); fn != nil {
		t.Fatal("SwapStoreDir returned an override with nothing set")
	}
}

// TestSetSwapStoreDir_InstallsAndRestores: an installed fn is the one
// SwapStoreDir returns, and the restore puts back what was set before.
func TestSetSwapStoreDir_InstallsAndRestores(t *testing.T) {
	errFirst := errors.New("first")
	errSecond := errors.New("second")

	restoreFirst := SetSwapStoreDir(func(dir string) error {
		if dir != "d1" {
			t.Errorf("dir = %q, want d1", dir)
		}
		return errFirst
	})
	defer restoreFirst()

	got := SwapStoreDir()
	if got == nil {
		t.Fatal("SwapStoreDir returned nil after SetSwapStoreDir")
	}
	if err := got("d1"); !errors.Is(err, errFirst) {
		t.Fatalf("installed swap returned %v, want %v", err, errFirst)
	}

	restoreSecond := SetSwapStoreDir(func(string) error { return errSecond })
	if err := SwapStoreDir()("d2"); !errors.Is(err, errSecond) {
		t.Fatalf("second swap returned %v, want %v", err, errSecond)
	}

	restoreSecond()
	if err := SwapStoreDir()("d1"); !errors.Is(err, errFirst) {
		t.Fatalf("after restore the swap returned %v, want the first (%v)", err, errFirst)
	}

	restoreFirst()
	if SwapStoreDir() != nil {
		t.Fatal("after the last restore SwapStoreDir still returns an override")
	}
}

// TestSetSwapStoreDir_NilClearsAndRestores: a nil fn clears the override,
// and its restore reinstates the one that was set.
func TestSetSwapStoreDir_NilClearsAndRestores(t *testing.T) {
	errSet := errors.New("set")
	restoreSet := SetSwapStoreDir(func(string) error { return errSet })
	defer restoreSet()

	restoreNil := SetSwapStoreDir(nil)
	if SwapStoreDir() != nil {
		t.Fatal("SetSwapStoreDir(nil) left an override in place")
	}

	restoreNil()
	fn := SwapStoreDir()
	if fn == nil {
		t.Fatal("the nil setter's restore did not reinstate the previous override")
	}
	if err := fn("d"); !errors.Is(err, errSet) {
		t.Fatalf("reinstated swap returned %v, want %v", err, errSet)
	}
}

// TestSetJournalReadFault_InstallsClearsAndRestores: with nothing set no
// fault is reported; an installed fn is the one JournalReadFault returns; a
// nil fn clears it; and each restore puts back what was set before.
func TestSetJournalReadFault_InstallsClearsAndRestores(t *testing.T) {
	if JournalReadFault() != nil {
		t.Fatal("JournalReadFault returned a fault with nothing set")
	}
	errRead := errors.New("read")
	restoreSet := SetJournalReadFault(func(id string) error {
		if id != "t1" {
			t.Errorf("tenantID = %q, want t1", id)
		}
		return errRead
	})
	defer restoreSet()
	fn := JournalReadFault()
	if fn == nil {
		t.Fatal("JournalReadFault returned nil after SetJournalReadFault")
	}
	if err := fn("t1"); !errors.Is(err, errRead) {
		t.Fatalf("installed fault returned %v, want %v", err, errRead)
	}

	restoreNil := SetJournalReadFault(nil)
	if JournalReadFault() != nil {
		t.Fatal("SetJournalReadFault(nil) left a fault in place")
	}
	restoreNil()
	if fn := JournalReadFault(); fn == nil || !errors.Is(fn("t1"), errRead) {
		t.Fatal("the nil setter's restore did not reinstate the previous fault")
	}

	restoreSet()
	if JournalReadFault() != nil {
		t.Fatal("after the last restore JournalReadFault still returns a fault")
	}
}
