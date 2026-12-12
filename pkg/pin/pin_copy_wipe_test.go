package pin

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// openedPIN reads a Secret's plaintext the way a caller that still owns it
// would, to show the backend left the Secret alive and unchanged.
func openedPIN(t *testing.T, s *secure.Secret) string {
	t.Helper()
	var out string
	if err := s.WithBytes(context.Background(), func(b []byte) error {
		out = string(b)
		return nil
	}); err != nil {
		t.Fatalf("caller's Secret no longer opens: %v", err)
	}
	return out
}

// TestSoftwareBackend_WipesPINCopies drives set, verify and change on the real
// software backend with sealed PINs. The hash functions read the Secret's own
// borrow (secure.Secret.WithBytes, wiped when it returns), so no Go string or
// []byte copy of a PIN is made; the backend borrows the caller's Secret and
// leaves it alive and unchanged, and a destroyed Secret is refused before any
// hash runs.
func TestSoftwareBackend_WipesPINCopies(t *testing.T) {
	const (
		soPIN    = "so-pin-123456"
		soPIN2   = "so-pin-654321"
		userPIN  = "user-pin-1234"
		userPIN2 = "user-pin-9876"
	)
	ctx := context.Background()
	b, _ := newTestBackend(t)
	so, so2 := sealPIN(t, soPIN), sealPIN(t, soPIN2)
	user, user2 := sealPIN(t, userPIN), sealPIN(t, userPIN2)

	step := func(name string, fn func() error, wantErr error) {
		t.Helper()
		if err := fn(); !errors.Is(err, wantErr) {
			t.Fatalf("%s: err = %v, want %v", name, err, wantErr)
		}
	}

	step("set SO PIN", func() error { return b.SetSOPIN(ctx, nil, so) }, nil)
	step("verify SO PIN", func() error { return b.VerifySOPIN(ctx, so) }, nil)
	step("verify wrong SO PIN", func() error { return b.VerifySOPIN(ctx, so2) }, ErrPINInvalid)
	step("set user PIN", func() error { return b.SetUserPIN(ctx, so, user) }, nil)
	step("verify user PIN", func() error { return b.VerifyUserPIN(ctx, user) }, nil)
	step("verify wrong user PIN", func() error { return b.VerifyUserPIN(ctx, user2) }, ErrPINInvalid)
	step("change SO PIN", func() error { return b.ChangeSOPIN(ctx, so, so2) }, nil)
	step("verify changed SO PIN", func() error { return b.VerifySOPIN(ctx, so2) }, nil)
	step("old SO PIN refused", func() error { return b.VerifySOPIN(ctx, so) }, ErrPINInvalid)
	step("change user PIN", func() error { return b.ChangeUserPIN(ctx, user, user2) }, nil)
	step("verify changed user PIN", func() error { return b.VerifyUserPIN(ctx, user2) }, nil)

	for pin, s := range map[string]*secure.Secret{soPIN: so, soPIN2: so2, userPIN: user, userPIN2: user2} {
		if !s.IsAlive() {
			t.Fatalf("backend destroyed the caller's Secret for %q", pin)
		}
		if got := openedPIN(t, s); got != pin {
			t.Fatalf("caller's Secret changed: got %q, want %q", got, pin)
		}
	}

	// The FIDO2 cache keeps its own digest of the changed user PIN.
	got := b.fido2Hash.Load()
	if got == nil {
		t.Fatal("FIDO2 hash not cached after the user PIN change")
	}
	if want := fido2PINHash(t, userPIN2); !bytes.Equal(*got, want) {
		t.Fatal("cached FIDO2 hash does not match the changed user PIN")
	}

	// A destroyed Secret is refused: there is no plaintext left to hash.
	gone := sealPIN(t, soPIN2)
	gone.Destroy()
	var nilSecret *secure.NilSecretError
	if err := b.VerifySOPIN(ctx, gone); !errors.As(err, &nilSecret) {
		t.Fatalf("verify with a destroyed Secret: err = %v, want *secure.NilSecretError", err)
	}
}

func TestComputeFIDO2PINHash_ReadsSealedPIN(t *testing.T) {
	user := sealPIN(t, "user-pin-1234")
	h, err := ComputeFIDO2PINHash(context.Background(), user)
	if err != nil {
		t.Fatalf("ComputeFIDO2PINHash: %v", err)
	}
	if len(h) != FIDO2PINHashSize {
		t.Fatalf("hash length = %d, want %d", len(h), FIDO2PINHashSize)
	}
	if !bytes.Equal(h, fido2Digest([]byte("user-pin-1234"))) {
		t.Fatal("hash of the sealed PIN differs from the hash of its plaintext")
	}
	if !user.IsAlive() {
		t.Fatal("ComputeFIDO2PINHash destroyed the caller's Secret")
	}
}
