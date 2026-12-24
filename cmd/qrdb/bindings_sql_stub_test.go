//go:build !qrdb_sql && !integration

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
	"errors"
	"testing"
)

// newSQLStubBinding creates a SQLBinding backed by a no-connection
// ConnectionBinding (the stub always returns FeatureDisabledError).
func newSQLStubBinding(t *testing.T) *SQLBinding {
	t.Helper()
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	return NewSQLBinding(log, conn)
}

func TestSQLStub_NewSQLBinding(t *testing.T) {
	b := newSQLStubBinding(t)
	if b == nil {
		t.Fatal("expected non-nil SQLBinding")
	}
}

func TestSQLStub_Execute(t *testing.T) {
	b := newSQLStubBinding(t)

	result, err := b.Execute("SELECT 1", "testdb")
	if result != nil {
		t.Fatalf("expected nil result, got %v", result)
	}
	if err == nil {
		t.Fatal("expected FeatureDisabledError, got nil")
	}
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
	if fde.Feature != "sql" {
		t.Fatalf("expected feature %q, got %q", "sql", fde.Feature)
	}
}
