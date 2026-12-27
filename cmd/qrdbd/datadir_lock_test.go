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

//go:build unix || windows

package main

import (
	"errors"
	"testing"
)

// TestLockDataDir_SecondHolderIsRefused: a second start on a data directory
// is refused while the first holds it, and admitted once it is released.
func TestLockDataDir_SecondHolderIsRefused(t *testing.T) {
	dir := t.TempDir()
	release, err := lockDataDir(dir)
	if err != nil {
		t.Fatalf("lockDataDir: %v", err)
	}
	var refused *DataDirError
	if _, err := lockDataDir(dir); !errors.Is(err, errDataDirInUse) || !errors.As(err, &refused) || refused.Path != dir {
		t.Fatalf("second lockDataDir = %v, want %v for %s", err, errDataDirInUse, dir)
	}
	release()
	again, err := lockDataDir(dir)
	if err != nil {
		t.Fatalf("lockDataDir after release: %v", err)
	}
	again()
}
