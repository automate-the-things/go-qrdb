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

package cluster

import (
	"errors"
	"testing"
)

func TestQuorumError_Error(t *testing.T) {
	err := &QuorumError{Have: 2, Need: 3}
	expected := "bootstrap: insufficient peers for quorum (have 2, need 3)"
	if got := err.Error(); got != expected {
		t.Errorf("QuorumError.Error() = %q, want %q", got, expected)
	}
}

func TestError_Error(t *testing.T) {
	inner := errors.New("connection refused")
	err := &Error{Phase: "discovery", Err: inner}
	expected := "bootstrap: discovery: connection refused"
	if got := err.Error(); got != expected {
		t.Errorf("Error.Error() = %q, want %q", got, expected)
	}
}

func TestError_Unwrap(t *testing.T) {
	inner := errors.New("inner error")
	err := &Error{Phase: "test", Err: inner}
	if unwrapped := err.Unwrap(); unwrapped != inner {
		t.Errorf("Error.Unwrap() = %v, want %v", unwrapped, inner)
	}
}

func TestError_NestedUnwrap(t *testing.T) {
	root := errors.New("root cause")
	inner := &Error{Phase: "inner", Err: root}
	outer := &Error{Phase: "outer", Err: inner}

	if !errors.Is(outer, root) {
		t.Error("errors.Is should find root cause through nested Errors")
	}
}
