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

package seal

import (
	"errors"
	"strings"
	"testing"
)

func TestGetError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("decrypt failed")
	e := &GetError{Key: "my-key", Err: inner}
	msg := e.Error()
	if !strings.Contains(msg, "my-key") {
		t.Errorf("expected key in error message, got: %s", msg)
	}
	if !strings.Contains(msg, "decrypt failed") {
		t.Errorf("expected inner error in message, got: %s", msg)
	}
	if e.Unwrap() != inner {
		t.Error("Unwrap should return the inner error")
	}
}

func TestPutError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("encrypt failed")
	e := &PutError{Key: "my-key", Err: inner}
	msg := e.Error()
	if !strings.Contains(msg, "my-key") {
		t.Errorf("expected key in error message, got: %s", msg)
	}
	if !strings.Contains(msg, "encrypt failed") {
		t.Errorf("expected inner error in message, got: %s", msg)
	}
	if e.Unwrap() != inner {
		t.Error("Unwrap should return the inner error")
	}
}
