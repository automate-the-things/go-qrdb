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

package service

import (
	"errors"
	"testing"
)

// ---------------------------------------------------------------------------
// InvalidEntityOpTypeError
// ---------------------------------------------------------------------------

func TestInvalidEntityOpTypeError_Message(t *testing.T) {
	err := &InvalidEntityOpTypeError{OpType: "update"}
	want := "service: invalid entity operation type: update"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestInvalidEntityOpTypeError_EmptyOpType(t *testing.T) {
	err := &InvalidEntityOpTypeError{OpType: ""}
	want := "service: invalid entity operation type: "
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestInvalidEntityOpTypeError_ErrorsAs(t *testing.T) {
	var err error = &InvalidEntityOpTypeError{OpType: "merge"}

	var target *InvalidEntityOpTypeError
	if !errors.As(err, &target) {
		t.Fatalf("expected errors.As to match *InvalidEntityOpTypeError")
	}
	if target.OpType != "merge" {
		t.Fatalf("expected OpType 'merge', got %q", target.OpType)
	}
}

// ---------------------------------------------------------------------------
// BatchEntityEmptyOpsError
// ---------------------------------------------------------------------------

func TestBatchEntityEmptyOpsError_Message(t *testing.T) {
	err := &BatchEntityEmptyOpsError{}
	want := "service: batch entity request must contain at least one operation"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}

func TestBatchEntityEmptyOpsError_ErrorsAs(t *testing.T) {
	var err error = &BatchEntityEmptyOpsError{}

	var target *BatchEntityEmptyOpsError
	if !errors.As(err, &target) {
		t.Fatalf("expected errors.As to match *BatchEntityEmptyOpsError")
	}
}
