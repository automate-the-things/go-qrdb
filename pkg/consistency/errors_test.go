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

package consistency

import (
	"strings"
	"testing"
)

func TestUnknownLevelErrorMessage(t *testing.T) {
	err := &UnknownLevelError{Level: "foobar"}
	got := err.Error()
	if !strings.Contains(got, "foobar") {
		t.Errorf("UnknownLevelError.Error() = %q, want it to contain %q", got, "foobar")
	}
	if !strings.Contains(got, "unknown consistency level") {
		t.Errorf("UnknownLevelError.Error() = %q, want it to contain %q", got, "unknown consistency level")
	}
}

func TestUnknownLevelErrorContainsValidOptions(t *testing.T) {
	err := &UnknownLevelError{Level: "invalid"}
	got := err.Error()
	if !strings.Contains(got, "strong") {
		t.Errorf("UnknownLevelError.Error() = %q, want it to contain %q", got, "strong")
	}
	if !strings.Contains(got, "linearizable") {
		t.Errorf("UnknownLevelError.Error() = %q, want it to contain %q", got, "linearizable")
	}
	if !strings.Contains(got, "lease_read") {
		t.Errorf("UnknownLevelError.Error() = %q, want it to contain %q", got, "lease_read")
	}
	if !strings.Contains(got, "eventual") {
		t.Errorf("UnknownLevelError.Error() = %q, want it to contain %q", got, "eventual")
	}
}

func TestInvalidLevelErrorMessage(t *testing.T) {
	err := &InvalidLevelError{Level: Level(42)}
	got := err.Error()
	if !strings.Contains(got, "invalid consistency level") {
		t.Errorf("InvalidLevelError.Error() = %q, want it to contain %q", got, "invalid consistency level")
	}
	if !strings.Contains(got, "42") {
		t.Errorf("InvalidLevelError.Error() = %q, want it to contain %q", got, "42")
	}
}

func TestInvalidTimeoutErrorMessage(t *testing.T) {
	err := &InvalidTimeoutError{Timeout: -500}
	got := err.Error()
	if !strings.Contains(got, "timeout must be non-negative") {
		t.Errorf("InvalidTimeoutError.Error() = %q, want it to contain %q", got, "timeout must be non-negative")
	}
	if !strings.Contains(got, "-500") {
		t.Errorf("InvalidTimeoutError.Error() = %q, want it to contain %q", got, "-500")
	}
}
