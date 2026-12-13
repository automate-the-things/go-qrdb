// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pin

import (
	"context"
	"errors"
	"testing"
)

func newProvisionBackend(t *testing.T) *SoftwareBackend {
	t.Helper()
	b, err := NewSoftwareBackend(newMemStore(), fastHashConfig())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestProvision_SecondInitVerifiesInsteadOfColliding is the reason Provision
// exists: barrier-init and ceremony-init both supply the PINs, and the second
// one must verify them rather than fail with ErrPINAlreadySet.
func TestProvision_SecondInitVerifiesInsteadOfColliding(t *testing.T) {
	b := newProvisionBackend(t)
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "user-pin-123")); err != nil {
		t.Fatalf("first provision: %v", err)
	}
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "user-pin-123")); err != nil {
		t.Fatalf("second provision with the same PINs: %v", err)
	}
	if err := b.VerifySOPIN(context.Background(), sealPIN(t, "so-pin-123")); err != nil {
		t.Fatalf("SO PIN not set: %v", err)
	}
	if err := b.VerifyUserPIN(context.Background(), sealPIN(t, "user-pin-123")); err != nil {
		t.Fatalf("user PIN not set: %v", err)
	}
}

// TestRequireProvisionedSOPIN_RefusesUntilProvisioned pins the gate rekey
// start and holder revocation use: unlike RequireSOPIN it refuses while no SO
// PIN has been provisioned, and it fails closed without a backend.
func TestRequireProvisionedSOPIN_RefusesUntilProvisioned(t *testing.T) {
	if err := RequireProvisionedSOPIN(context.Background(), nil, sealPIN(t, "so-pin-123")); !errors.Is(err, ErrBackendNotConfigured) {
		t.Fatalf("no backend = %v, want ErrBackendNotConfigured", err)
	}
	b := newProvisionBackend(t)
	if err := RequireProvisionedSOPIN(context.Background(), b, sealPIN(t, "so-pin-123")); !errors.Is(err, ErrPINNotSet) {
		t.Fatalf("not provisioned = %v, want ErrPINNotSet", err)
	}
	if err := RequireSOPIN(context.Background(), b, sealPIN(t, "so-pin-123")); err != nil {
		t.Fatalf("RequireSOPIN still admits an unprovisioned backend: %v", err)
	}
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "")); err != nil {
		t.Fatal(err)
	}
	if err := RequireProvisionedSOPIN(context.Background(), b, sealPIN(t, "so-pin-999")); !errors.Is(err, ErrPINInvalid) {
		t.Fatalf("wrong PIN = %v, want ErrPINInvalid", err)
	}
	if err := RequireProvisionedSOPIN(context.Background(), b, sealPIN(t, "so-pin-123")); err != nil {
		t.Fatalf("right PIN = %v", err)
	}
}

// TestProvision_NeverOverwritesAPIN refuses a second provision with a
// different PIN instead of replacing it.
func TestProvision_NeverOverwritesAPIN(t *testing.T) {
	b := newProvisionBackend(t)
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "user-pin-123")); err != nil {
		t.Fatal(err)
	}
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-999"), sealPIN(t, "")); !errors.Is(err, ErrPINInvalid) {
		t.Fatalf("different SO PIN = %v, want ErrPINInvalid", err)
	}
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "user-pin-999")); !errors.Is(err, ErrPINInvalid) {
		t.Fatalf("different user PIN = %v, want ErrPINInvalid", err)
	}
	if err := b.VerifySOPIN(context.Background(), sealPIN(t, "so-pin-123")); err != nil {
		t.Fatal("the original SO PIN was replaced")
	}
}

// TestProvision_FailsClosedWithoutABackend pins the no-fallback rule.
func TestProvision_FailsClosedWithoutABackend(t *testing.T) {
	if err := Provision(context.Background(), nil, sealPIN(t, "so-pin-123"), sealPIN(t, "user-pin-123")); !errors.Is(err, ErrBackendNotConfigured) {
		t.Fatalf("Provision(context.Background(), nil) = %v", err)
	}
	if err := RequireSOPIN(context.Background(), nil, sealPIN(t, "so-pin-123")); !errors.Is(err, ErrBackendNotConfigured) {
		t.Fatalf("RequireSOPIN(context.Background(), nil) = %v", err)
	}
	if err := Provision(context.Background(), nil, sealPIN(t, ""), sealPIN(t, "")); err != nil {
		t.Fatalf("nothing to provision = %v", err)
	}
}

func TestProvision_UserPINNeedsSOPIN(t *testing.T) {
	b := newProvisionBackend(t)
	if err := Provision(context.Background(), b, sealPIN(t, ""), sealPIN(t, "user-pin-123")); !errors.Is(err, ErrSOPINRequired) {
		t.Fatalf("user PIN alone = %v", err)
	}
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "")); err != nil {
		t.Fatal(err)
	}
	if b.UserPINSet() {
		t.Fatal("user PIN set without one being supplied")
	}
	if err := Provision(context.Background(), b, sealPIN(t, "short"), sealPIN(t, "")); !errors.Is(err, ErrPINInvalid) {
		t.Fatalf("wrong SO PIN on a provisioned backend = %v", err)
	}
	c := newProvisionBackend(t)
	if err := Provision(context.Background(), c, sealPIN(t, "short"), sealPIN(t, "")); !errors.Is(err, ErrPINTooShort) {
		t.Fatalf("too-short first SO PIN = %v", err)
	}
}

// TestProvision_SurfacesTheUserPINBackendError proves a user PIN the backend
// refuses fails Provision with the backend's own error, before the SO PIN is set.
func TestProvision_SurfacesTheUserPINBackendError(t *testing.T) {
	b := newProvisionBackend(t)
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "short")); !errors.Is(err, ErrPINTooShort) {
		t.Fatalf("too-short user PIN = %v, want ErrPINTooShort", err)
	}
	if b.SOPINSet() {
		t.Fatal("SO PIN committed although the user PIN was refused")
	}
	if b.UserPINSet() {
		t.Fatal("a refused user PIN was set")
	}
}

func TestRequireSOPIN_GatesOnTheProvisionedPIN(t *testing.T) {
	b := newProvisionBackend(t)
	if err := RequireSOPIN(context.Background(), b, sealPIN(t, "anything")); err != nil {
		t.Fatalf("no PIN provisioned yet = %v", err)
	}
	if err := Provision(context.Background(), b, sealPIN(t, "so-pin-123"), sealPIN(t, "")); err != nil {
		t.Fatal(err)
	}
	if err := RequireSOPIN(context.Background(), b, sealPIN(t, "so-pin-123")); err != nil {
		t.Fatalf("right PIN = %v", err)
	}
	if err := RequireSOPIN(context.Background(), b, sealPIN(t, "so-pin-124")); !errors.Is(err, ErrPINInvalid) {
		t.Fatalf("wrong PIN = %v", err)
	}
}

// TestVerifyProvisioned_AuthenticatesWithoutProvisioning: VerifyProvisioned
// checks the PINs a backend already holds and never sets one, so a caller can
// authenticate a retry before doing anything costly (go-qrdb#1129).
func TestVerifyProvisioned_AuthenticatesWithoutProvisioning(t *testing.T) {
	const so, user = "so-pin-123", "user-pin-123"
	tests := []struct {
		name        string
		provisionSO string
		provisionU  string
		soPIN       string
		userPIN     string
		want        error
	}{
		{name: "nothing provisioned", soPIN: so, userPIN: user},
		{name: "nothing provisioned, no PINs presented"},
		{name: "right PINs", provisionSO: so, provisionU: user, soPIN: so, userPIN: user},
		{name: "right SO PIN, user PIN not presented", provisionSO: so, provisionU: user, soPIN: so},
		{name: "wrong SO PIN", provisionSO: so, provisionU: user, soPIN: "so-pin-124", userPIN: user, want: ErrPINInvalid},
		{name: "empty SO PIN with the SO PIN set", provisionSO: so, provisionU: user, userPIN: user, want: ErrSOPINRequired},
		{name: "wrong user PIN", provisionSO: so, provisionU: user, soPIN: so, userPIN: "user-pin-124", want: ErrPINInvalid},
		{name: "SO PIN only, user PIN presented", provisionSO: so, soPIN: so, userPIN: user},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := newProvisionBackend(t)
			if tc.provisionSO != "" {
				if err := Provision(context.Background(), b, sealPIN(t, tc.provisionSO), sealPIN(t, tc.provisionU)); err != nil {
					t.Fatal(err)
				}
			}
			err := VerifyProvisioned(context.Background(), b, sealPIN(t, tc.soPIN), sealPIN(t, tc.userPIN))
			if tc.want == nil && err != nil {
				t.Fatalf("VerifyProvisioned = %v, want nil", err)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("VerifyProvisioned = %v, want %v", err, tc.want)
			}
			if tc.provisionSO == "" && b.SOPINSet() {
				t.Fatal("VerifyProvisioned set the SO PIN")
			}
			if tc.provisionU == "" && b.UserPINSet() {
				t.Fatal("VerifyProvisioned set the user PIN")
			}
		})
	}
	if err := VerifyProvisioned(context.Background(), nil, sealPIN(t, so), sealPIN(t, user)); err != nil {
		t.Fatalf("nil backend = %v, want nil", err)
	}
}
