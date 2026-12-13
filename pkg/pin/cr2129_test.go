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

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// TestService_DigestOpenFailureLeavesBackendAndSetterUnchanged: the FIDO2
// digest is computed before the backend commits, so a digest whose open fails
// fails the call with neither the backend nor the authenticator touched.
func TestService_DigestOpenFailureLeavesBackendAndSetterUnchanged(t *testing.T) {
	errOpen := errors.New("digest open failed")
	orig := fido2HashOf
	fido2HashOf = func(context.Context, *secure.Secret) ([]byte, error) { return nil, errOpen }
	t.Cleanup(func() { fido2HashOf = orig })

	b, _ := newTestBackend(t)
	ctx := context.Background()
	if err := b.SetSOPIN(ctx, nil, sealPIN(t, "so-pin-123456")); err != nil {
		t.Fatal(err)
	}
	svc := NewService(b, silentLogger())
	svc.SetFIDO2HashSetter(func([]byte) { t.Error("setter called although the digest did not open") })

	if err := svc.SetUserPIN(ctx, sealPIN(t, "so-pin-123456"), sealPIN(t, "user-pin-1234")); !errors.Is(err, errOpen) {
		t.Fatalf("SetUserPIN with a failing digest = %v, want the open error", err)
	}
	if b.UserPINSet() {
		t.Fatal("SetUserPIN committed the user PIN although the digest failed")
	}

	fido2HashOf = orig
	svc.SetFIDO2HashSetter(nil)
	if err := svc.SetUserPIN(ctx, sealPIN(t, "so-pin-123456"), sealPIN(t, "user-pin-1234")); err != nil {
		t.Fatal(err)
	}
	fido2HashOf = func(context.Context, *secure.Secret) ([]byte, error) { return nil, errOpen }
	svc.SetFIDO2HashSetter(func([]byte) { t.Error("setter called although the digest did not open") })
	if err := svc.ChangeUserPIN(ctx, sealPIN(t, "user-pin-1234"), sealPIN(t, "user-pin-9876")); !errors.Is(err, errOpen) {
		t.Fatalf("ChangeUserPIN with a failing digest = %v, want the open error", err)
	}
	if err := b.VerifyUserPIN(ctx, sealPIN(t, "user-pin-1234")); err != nil {
		t.Fatalf("the old user PIN no longer verifies after a refused change: %v", err)
	}
}

// TestService_DigestDeliveredAfterCommit: the setter receives the digest of
// the new PIN only once the backend has accepted it, and not at all when the
// backend refuses.
func TestService_DigestDeliveredAfterCommit(t *testing.T) {
	b, _ := newTestBackend(t)
	ctx := context.Background()
	if err := b.SetSOPIN(ctx, nil, sealPIN(t, "so-pin-123456")); err != nil {
		t.Fatal(err)
	}
	svc := NewService(b, silentLogger())
	var got []byte
	svc.SetFIDO2HashSetter(func(h []byte) {
		if !b.UserPINSet() {
			t.Error("setter called before the backend committed")
		}
		got = append([]byte(nil), h...)
	})
	if err := svc.SetUserPIN(ctx, sealPIN(t, "so-pin-123456"), sealPIN(t, "user-pin-1234")); err != nil {
		t.Fatal(err)
	}
	if string(got) != string(fido2PINHash(t, "user-pin-1234")) {
		t.Fatal("setter did not receive the digest of the new user PIN")
	}
	got = nil
	if err := svc.ChangeUserPIN(ctx, sealPIN(t, "wrong-pin-0000"), sealPIN(t, "user-pin-9876")); err == nil {
		t.Fatal("ChangeUserPIN with a wrong current PIN succeeded")
	}
	if got != nil {
		t.Fatal("setter called for a change the backend refused")
	}
}

// TestLockout_OpenFailuresNeverLockOut: a current PIN that cannot be opened is
// not a wrong guess, so it is returned as it is and never spends the lockout.
func TestLockout_OpenFailuresNeverLockOut(t *testing.T) {
	b, _, _ := newLockoutFixture(t)
	ctx := context.Background()
	gone := func() *secure.Secret {
		s := sealPIN(t, lockoutSOPIN)
		s.Destroy()
		return s
	}
	var nilSecret *secure.NilSecretError
	for i := 0; i < 3*auth.SOPINFreeFailures; i++ {
		if err := b.ChangeSOPIN(ctx, gone(), sealPIN(t, "so-pin-new-1")); !errors.As(err, &nilSecret) {
			t.Fatalf("ChangeSOPIN with an unopenable current PIN = %v, want *secure.NilSecretError", err)
		}
		if err := b.SetSOPIN(ctx, gone(), sealPIN(t, "so-pin-new-1")); !errors.As(err, &nilSecret) {
			t.Fatalf("SetSOPIN with an unopenable current PIN = %v, want *secure.NilSecretError", err)
		}
		if err := b.SetUserPIN(ctx, gone(), sealPIN(t, "user-pin-1234")); !errors.As(err, &nilSecret) {
			t.Fatalf("SetUserPIN with an unopenable SO PIN = %v, want *secure.NilSecretError", err)
		}
	}
	if err := b.VerifySOPIN(ctx, sealPIN(t, lockoutSOPIN)); err != nil {
		t.Fatalf("the SO PIN is refused after open failures only: %v", err)
	}
	if st := b.GetLockoutStatus(); st != nil && st.FailedAttempts != 0 {
		t.Fatalf("open failures counted as %d failed attempts", st.FailedAttempts)
	}
	// An actual mismatch is still the invalid-current-PIN error.
	if err := b.ChangeSOPIN(ctx, sealPIN(t, lockoutWrongPIN), sealPIN(t, "so-pin-new-1")); !errors.Is(err, ErrInvalidCurrentPIN) {
		t.Fatalf("ChangeSOPIN with a wrong current PIN = %v, want ErrInvalidCurrentPIN", err)
	}
}

// userPutFailStore fails every write of the user PIN record.
type userPutFailStore struct{ *memStore }

var errUserPut = errors.New("user record write failed")

func (s userPutFailStore) Put(ctx context.Context, key string, value []byte) error {
	if key == userPINStorageKey {
		return errUserPut
	}
	return s.memStore.Put(ctx, key, value)
}

// TestProvision_UserStepFailureLeavesNoNewSORecord: when the user step fails,
// the SO PIN this call set is rolled back, in memory and in storage, so a
// retry with a different SO PIN provisions cleanly.
func TestProvision_UserStepFailureLeavesNoNewSORecord(t *testing.T) {
	ctx := context.Background()
	store := userPutFailStore{newMemStore()}
	b, err := NewSoftwareBackend(store, fastHashConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := Provision(ctx, b, sealPIN(t, "so-pin-first"), sealPIN(t, "user-pin-1234")); !errors.Is(err, errUserPut) {
		t.Fatalf("Provision with a failing user write = %v, want the write error", err)
	}
	if b.SOPINSet() || store.has(soPINStorageKey) {
		t.Fatal("a failed Provision left the SO PIN it set")
	}

	ok := newProvisionBackend(t)
	short := sealPIN(t, "12")
	if err := Provision(ctx, ok, sealPIN(t, "so-pin-first"), short); !errors.Is(err, ErrPINTooShort) {
		t.Fatalf("Provision with a short user PIN = %v, want ErrPINTooShort", err)
	}
	if ok.SOPINSet() {
		t.Fatal("a refused user PIN left an SO record")
	}
	if err := Provision(ctx, ok, sealPIN(t, "so-pin-second"), sealPIN(t, "user-pin-1234")); err != nil {
		t.Fatalf("retry with a different SO PIN: %v", err)
	}
	if err := ok.VerifySOPIN(ctx, sealPIN(t, "so-pin-second")); err != nil {
		t.Fatalf("the retried SO PIN does not verify: %v", err)
	}
}

// TestProvision_KeepsPreExistingSORecord: a user step that fails never undoes
// an SO PIN that was set before the call.
func TestProvision_KeepsPreExistingSORecord(t *testing.T) {
	ctx := context.Background()
	store := userPutFailStore{newMemStore()}
	b, err := NewSoftwareBackend(store, fastHashConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetSOPIN(ctx, nil, sealPIN(t, "so-pin-first")); err != nil {
		t.Fatal(err)
	}
	if err := Provision(ctx, b, sealPIN(t, "so-pin-first"), sealPIN(t, "user-pin-1234")); !errors.Is(err, errUserPut) {
		t.Fatalf("Provision = %v, want the write error", err)
	}
	if err := b.VerifySOPIN(ctx, sealPIN(t, "so-pin-first")); err != nil {
		t.Fatalf("the pre-existing SO PIN was lost: %v", err)
	}
}

// TestVerify_WipesComparisonKeys captures the keys verifyArgon2id and
// verifyPBKDF2 derive for the comparison and asserts each is zero once the
// verify returns, after a match and after a mismatch.
func TestVerify_WipesComparisonKeys(t *testing.T) {
	var seen [][]byte
	orig := observeVerifyKey
	observeVerifyKey = func(k []byte) { seen = append(seen, k) }
	t.Cleanup(func() { observeVerifyKey = orig })

	configs := map[string]HashConfig{
		"argon2id": fastHashConfig(),
		"pbkdf2":   {Algorithm: HashPBKDF2, PBKDF2Hash: HashSHA256, Iterations: 1000, KeyLen: 32, SaltLen: 16},
	}
	for name, cfg := range configs {
		record, err := hashPINWithConfig([]byte("right-pin-123"), cfg)
		if err != nil {
			t.Fatalf("%s: hash: %v", name, err)
		}
		for _, tc := range []struct {
			pin  string
			want bool
		}{{"right-pin-123", true}, {"wrong-pin-123", false}} {
			seen = nil
			ok, err := verifyPINRecord([]byte(tc.pin), record)
			if err != nil || ok != tc.want {
				t.Fatalf("%s: verify(match=%v) = %v, %v", name, tc.want, ok, err)
			}
			if len(seen) != 1 || len(seen[0]) == 0 {
				t.Fatalf("%s: the comparison key was not observed", name)
			}
			for _, c := range seen[0] {
				if c != 0 {
					t.Fatalf("%s: comparison key not wiped after verify(match=%v)", name, tc.want)
				}
			}
		}
	}
}
