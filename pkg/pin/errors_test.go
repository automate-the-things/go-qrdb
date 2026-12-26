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

package pin

import (
	"errors"
	"strings"
	"testing"
)

func TestErrStoragePersistFailed_Error(t *testing.T) {
	cause := errors.New("disk full")
	err := &StoragePersistFailedError{Key: "so-pin", Cause: cause}
	msg := err.Error()
	if !strings.Contains(msg, "so-pin") {
		t.Fatalf("Error() = %q, want it to contain the key", msg)
	}
	if !strings.Contains(msg, "disk full") {
		t.Fatalf("Error() = %q, want it to contain the cause", msg)
	}
}

func TestErrStoragePersistFailed_Unwrap(t *testing.T) {
	cause := errors.New("underlying")
	err := &StoragePersistFailedError{Key: "k", Cause: cause}
	if !errors.Is(err, cause) {
		t.Fatal("errors.Is must surface wrapped cause")
	}
	if errors.Unwrap(err) != cause {
		t.Fatalf("Unwrap = %v, want %v", errors.Unwrap(err), cause)
	}
}

func TestErrStorageLoadFailed_Error(t *testing.T) {
	cause := errors.New("io error")
	err := &StorageLoadFailedError{Key: "user-pin", Cause: cause}
	msg := err.Error()
	if !strings.Contains(msg, "user-pin") {
		t.Fatalf("Error() = %q, want it to contain the key", msg)
	}
	if !strings.Contains(msg, "io error") {
		t.Fatalf("Error() = %q, want it to contain the cause", msg)
	}
}

func TestErrStorageLoadFailed_Unwrap(t *testing.T) {
	cause := errors.New("backend down")
	err := &StorageLoadFailedError{Key: "k", Cause: cause}
	if !errors.Is(err, cause) {
		t.Fatal("errors.Is must surface wrapped cause")
	}
}

func TestErrUnsupportedPBKDF2Hash_Error(t *testing.T) {
	err := &UnsupportedPBKDF2HashError{Hash: "md4"}
	msg := err.Error()
	if !strings.Contains(msg, "md4") {
		t.Fatalf("Error() = %q, want it to contain hash name", msg)
	}
}

func TestErrTPMLocked_Error(t *testing.T) {
	err := &ErrTPMLocked{Status: &LockoutStatus{RecoverySeconds: 42}}
	msg := err.Error()
	if !strings.Contains(msg, "42") {
		t.Fatalf("Error() = %q, want it to contain recovery seconds", msg)
	}
	if !strings.Contains(msg, "locked") {
		t.Fatalf("Error() = %q, want it to mention 'locked'", msg)
	}
}

func TestErrPINInvalidWithStatus_Error(t *testing.T) {
	err := &ErrPINInvalidWithStatus{Status: &LockoutStatus{FailedAttempts: 2, MaxAttempts: 5}}
	msg := err.Error()
	// Expect "3 of 5 attempts remaining" — the message must surface both
	// the remaining count and the max so the operator knows the budget.
	if !strings.Contains(msg, "3 of 5") {
		t.Fatalf("Error() = %q, want it to surface 3 of 5 attempts remaining", msg)
	}
}

func TestErrPINInvalidWithStatus_ZeroRemaining(t *testing.T) {
	err := &ErrPINInvalidWithStatus{Status: &LockoutStatus{FailedAttempts: 5, MaxAttempts: 5}}
	msg := err.Error()
	if !strings.Contains(msg, "0 of 5") {
		t.Fatalf("Error() = %q, want 0 of 5 (locked out boundary)", msg)
	}
}
