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
	"strings"
	"testing"
)

func TestEncodeEventError_ErrorAndUnwrap(t *testing.T) {
	cause := errors.New("unsupported type")
	e := &EncodeEventError{Err: cause}
	if !strings.Contains(e.Error(), "unsupported type") {
		t.Fatalf("Error() = %q, want it to mention the cause", e.Error())
	}
	if e.Unwrap() != cause {
		t.Fatal("Unwrap() did not return the wrapped cause")
	}
}

func TestMissingTimestampError_Error(t *testing.T) {
	e := &MissingTimestampError{}
	if e.Error() == "" {
		t.Fatal("Error() returned an empty string")
	}
}

func TestInvalidCursorError_Error(t *testing.T) {
	e := &InvalidCursorError{Cursor: "garbage"}
	if !strings.Contains(e.Error(), "garbage") {
		t.Fatalf("Error() = %q, want it to mention the offending cursor", e.Error())
	}
}

func TestTenantMismatchError_Error(t *testing.T) {
	e := &TenantMismatchError{EventTenantID: "acme", RoutingTenantID: "other"}
	msg := e.Error()
	if !strings.Contains(msg, "acme") || !strings.Contains(msg, "other") {
		t.Fatalf("Error() = %q, want it to mention both tenant ids", msg)
	}
}
