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

package lease

import (
	"strings"
	"testing"
)

func TestNotFoundErrorMessage(t *testing.T) {
	err := &NotFoundError{ID: 42}
	got := err.Error()
	if !strings.Contains(got, "lease not found") {
		t.Errorf("NotFoundError.Error() = %q, want it to contain %q", got, "lease not found")
	}
	if !strings.Contains(got, "42") {
		t.Errorf("NotFoundError.Error() = %q, want it to contain %q", got, "42")
	}
}

func TestExistsErrorMessage(t *testing.T) {
	err := &ExistsError{ID: 100}
	got := err.Error()
	if !strings.Contains(got, "lease already exists") {
		t.Errorf("ExistsError.Error() = %q, want it to contain %q", got, "lease already exists")
	}
	if !strings.Contains(got, "100") {
		t.Errorf("ExistsError.Error() = %q, want it to contain %q", got, "100")
	}
}

func TestInvalidTTLErrorMessage(t *testing.T) {
	err := &InvalidTTLError{TTL: -10}
	got := err.Error()
	if !strings.Contains(got, "invalid lease TTL") {
		t.Errorf("InvalidTTLError.Error() = %q, want it to contain %q", got, "invalid lease TTL")
	}
	if !strings.Contains(got, "-10") {
		t.Errorf("InvalidTTLError.Error() = %q, want it to contain %q", got, "-10")
	}
	if !strings.Contains(got, "must be > 0") {
		t.Errorf("InvalidTTLError.Error() = %q, want it to contain %q", got, "must be > 0")
	}
}

func TestLessorClosedErrorMessage(t *testing.T) {
	err := &LessorClosedError{}
	got := err.Error()
	if got != "lessor is closed" {
		t.Errorf("LessorClosedError.Error() = %q, want %q", got, "lessor is closed")
	}
}
