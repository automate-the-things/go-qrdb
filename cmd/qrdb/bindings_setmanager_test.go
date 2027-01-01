//go:build !integration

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

package main

import (
	"testing"
)

// TestSetManager_NilManager verifies that SetManager(nil) sets the manager
// field without panicking.
func TestSetManager_NilManager(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	// Should not panic.
	conn.SetManager(nil)
	if conn.manager != nil {
		t.Fatal("expected manager to be nil after SetManager(nil)")
	}
}

// TestSetManager_NonNilManager verifies that SetManager with a real manager
// stores the reference.
func TestSetManager_NonNilManager(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	mgr := NewConnectionManagerBinding(testLogger(t))

	conn.SetManager(mgr)

	if conn.manager == nil {
		t.Fatal("expected non-nil manager after SetManager")
	}
	if conn.manager != mgr {
		t.Fatal("expected manager field to equal the provided manager")
	}
}

// TestSetManager_ReplacesExisting verifies that a subsequent SetManager call
// replaces the previous one.
func TestSetManager_ReplacesExisting(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))

	mgr1 := NewConnectionManagerBinding(testLogger(t))
	conn.SetManager(mgr1)

	mgr2 := NewConnectionManagerBinding(testLogger(t))
	conn.SetManager(mgr2)

	if conn.manager != mgr2 {
		t.Fatal("expected manager to be replaced by second SetManager call")
	}
}
