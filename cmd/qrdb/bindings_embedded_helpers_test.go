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

//go:build qrdb_embedded && !integration

// bindings_embedded_helpers_test.go covers binding helper functions that are
// gated behind the qrdb_embedded build tag (bindings_server.go).
package main

import (
	"errors"
	"testing"
)

// ---------------------------------------------------------------------------
// isPebbleLockError
// ---------------------------------------------------------------------------

func TestIsPebbleLockError_True(t *testing.T) {
	err := errors.New("open database: lock held by current process")
	if !isPebbleLockError(err) {
		t.Error("expected true for error containing 'lock held by current process'")
	}
}

func TestIsPebbleLockError_False(t *testing.T) {
	err := errors.New("some other error")
	if isPebbleLockError(err) {
		t.Error("expected false for unrelated error")
	}
}

func TestIsPebbleLockError_Nil(t *testing.T) {
	if isPebbleLockError(nil) {
		t.Error("expected false for nil error")
	}
}
