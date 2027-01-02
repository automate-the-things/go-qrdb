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

package mcp

import (
	"errors"
	"strings"
	"testing"
)

// ---------------------------------------------------------------------------
// jsonEncodeError
// ---------------------------------------------------------------------------

func TestJsonEncodeError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("boom")
	e := &jsonEncodeError{Err: inner}
	if !strings.Contains(e.Error(), "JSON encode failed") {
		t.Errorf("expected 'JSON encode failed', got %q", e.Error())
	}
	if !errors.Is(e, inner) {
		t.Error("Unwrap chain broken")
	}
}

// ---------------------------------------------------------------------------
// nilRequestError
// ---------------------------------------------------------------------------

func TestNilRequestError_Error(t *testing.T) {
	e := &nilRequestError{Method: "Test"}
	if !strings.Contains(e.Error(), "nil request") {
		t.Errorf("expected 'nil request', got %q", e.Error())
	}
	if !strings.Contains(e.Error(), "Test") {
		t.Errorf("expected method name, got %q", e.Error())
	}
}
