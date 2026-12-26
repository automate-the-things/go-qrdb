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

package clusterca

import (
	"errors"
	"strings"
	"testing"
)

func TestNilProviderError(t *testing.T) {
	err := &NilProviderError{}
	if !strings.Contains(err.Error(), "nil") {
		t.Fatalf("Error() = %q, want it to mention nil", err.Error())
	}
}

func TestProviderError(t *testing.T) {
	wrapped := errors.New("device unreachable")
	err := &ProviderError{Op: "signer", Err: wrapped}
	msg := err.Error()
	if !strings.Contains(msg, "signer") || !strings.Contains(msg, "device unreachable") {
		t.Fatalf("Error() = %q, want it to contain %q and %q", msg, "signer", "device unreachable")
	}
	if err.Unwrap() != wrapped {
		t.Fatalf("Unwrap() = %v, want %v", err.Unwrap(), wrapped)
	}
}
