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

package audit

import (
	"errors"
	"path/filepath"
	"testing"
)

// TestChainFileLogger_SecondLoggerOnOpenTrailIsRefused pins the sole-writer
// rule recovery depends on: while one logger holds a trail, a second logger
// on the same file is refused with ErrTrailInUse, so no other writer can
// append a synced record that a poisoned descriptor's truncation would cut.
// Once the first logger closes, the trail opens again.
func TestChainFileLogger_SecondLoggerOnOpenTrailIsRefused(t *testing.T) {
	dir := t.TempDir()
	first, err := NewFileLoggerIn(dir, "audit.ndjson")
	if err != nil {
		t.Fatalf("first NewFileLoggerIn: %v", err)
	}

	second, err := NewFileLoggerIn(dir, "audit.ndjson")
	if err == nil {
		_ = second.Close()
		_ = first.Close()
		t.Fatal("second NewFileLoggerIn on an open trail succeeded; want ErrTrailInUse")
	}
	if !errors.Is(err, ErrTrailInUse) {
		_ = first.Close()
		t.Fatalf("second NewFileLoggerIn error = %v; want ErrTrailInUse", err)
	}

	// NewFileLogger names the same trail by path; the lock refuses it too.
	if l, err := NewFileLogger(filepath.Join(dir, "audit.ndjson")); !errors.Is(err, ErrTrailInUse) {
		if l != nil {
			_ = l.Close()
		}
		_ = first.Close()
		t.Fatalf("NewFileLogger on an open trail error = %v; want ErrTrailInUse", err)
	}

	// A different trail in the same directory has its own lock.
	other, err := NewFileLoggerIn(dir, "other.ndjson")
	if err != nil {
		_ = first.Close()
		t.Fatalf("NewFileLoggerIn on another trail: %v", err)
	}
	if err := other.Close(); err != nil {
		t.Fatalf("other Close: %v", err)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	again, err := NewFileLoggerIn(dir, "audit.ndjson")
	if err != nil {
		t.Fatalf("NewFileLoggerIn after Close: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatalf("again Close: %v", err)
	}
}
