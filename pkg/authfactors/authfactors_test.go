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

package authfactors_test

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
)

// ---------------------------------------------------------------------------
// Challenge.Expired tests
// ---------------------------------------------------------------------------

func TestChallenge_Expired_future(t *testing.T) {
	c := &authfactors.Challenge{
		ChallengeID: "c1",
		ExpiresAt:   time.Now().UTC().Add(5 * time.Minute),
	}
	if c.Expired() {
		t.Error("expected non-expired challenge to return false from Expired()")
	}
}

func TestChallenge_Expired_past(t *testing.T) {
	c := &authfactors.Challenge{
		ChallengeID: "c2",
		ExpiresAt:   time.Now().UTC().Add(-1 * time.Second),
	}
	if !c.Expired() {
		t.Error("expected past-expiry challenge to return true from Expired()")
	}
}

func TestChallenge_Expired_zeroValue(t *testing.T) {
	var c authfactors.Challenge
	// Zero time is before now, so Expired() should return true.
	if !c.Expired() {
		t.Error("expected zero-time challenge to be expired")
	}
}

// ---------------------------------------------------------------------------
// Error type tests
// ---------------------------------------------------------------------------

func TestHardwareUnavailableError_Error(t *testing.T) {
	err := &authfactors.HardwareUnavailableError{Factor: "pkcs11", Reason: "library not found"}
	want := "authfactors: hardware unavailable [pkcs11]: library not found"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestEnrollmentInvalidError_withID(t *testing.T) {
	err := &authfactors.EnrollmentInvalidError{EnrollmentID: "e1", Reason: "missing public key"}
	want := "authfactors: invalid enrollment e1: missing public key"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestEnrollmentInvalidError_withoutID(t *testing.T) {
	err := &authfactors.EnrollmentInvalidError{Reason: "missing public key"}
	want := "authfactors: invalid enrollment: missing public key"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestChallengeExpiredError_Error(t *testing.T) {
	err := &authfactors.ChallengeExpiredError{ChallengeID: "ch1"}
	want := "authfactors: challenge expired: ch1"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestVerificationFailedError_Error(t *testing.T) {
	err := &authfactors.VerificationFailedError{FactorName: "piv", Reason: "invalid signature"}
	want := "authfactors: verification failed [piv]: invalid signature"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestFactorNotFoundError_Error(t *testing.T) {
	err := &authfactors.FactorNotFoundError{Name: "totp"}
	want := "authfactors: factor not found: totp"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestEnrollmentNotFoundError_Error(t *testing.T) {
	err := &authfactors.EnrollmentNotFoundError{EnrollmentID: "e99"}
	want := "authfactors: enrollment not found: e99"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestEnrollmentRevokedError_Error(t *testing.T) {
	err := &authfactors.EnrollmentRevokedError{EnrollmentID: "e42"}
	want := "authfactors: enrollment already revoked: e42"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

func TestFactorMismatchError_Error(t *testing.T) {
	err := &authfactors.FactorMismatchError{EnrollmentID: "e7", Enrolled: "piv", Requested: "presence"}
	want := "authfactors: enrollment e7 was made with factor piv, not presence"
	if err.Error() != want {
		t.Errorf("Error() = %q, want %q", err.Error(), want)
	}
}

// ---------------------------------------------------------------------------
// NewEnrollmentID / NewChallengeID tests
// ---------------------------------------------------------------------------

func TestNewEnrollmentID_uniqueness(t *testing.T) {
	ids := make(map[string]struct{}, 100)
	for i := range 100 {
		id := authfactors.NewEnrollmentID()
		if id == "" {
			t.Fatalf("iteration %d: NewEnrollmentID() returned empty string", i)
		}
		if _, dup := ids[id]; dup {
			t.Fatalf("iteration %d: duplicate enrollment ID %q", i, id)
		}
		ids[id] = struct{}{}
	}
}

func TestNewChallengeID_uniqueness(t *testing.T) {
	ids := make(map[string]struct{}, 100)
	for i := range 100 {
		id := authfactors.NewChallengeID()
		if id == "" {
			t.Fatalf("iteration %d: NewChallengeID() returned empty string", i)
		}
		if _, dup := ids[id]; dup {
			t.Fatalf("iteration %d: duplicate challenge ID %q", i, id)
		}
		ids[id] = struct{}{}
	}
}
