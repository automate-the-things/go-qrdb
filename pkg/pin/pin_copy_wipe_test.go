package pin

import (
	"bytes"
	"errors"
	"testing"
)

// recordPINCopies replaces pinCopy with a wrapper that records every copy it
// hands out and still returns the production copy, so the test reads the
// buffers the hash calls used after they returned.
func recordPINCopies(t *testing.T) *[][]byte {
	t.Helper()
	orig := pinCopy
	var copies [][]byte
	pinCopy = func(pin string) []byte {
		b := orig(pin)
		copies = append(copies, b)
		return b
	}
	t.Cleanup(func() { pinCopy = orig })
	return &copies
}

func assertCopiesZero(t *testing.T, step string, copies [][]byte) {
	t.Helper()
	if len(copies) == 0 {
		t.Fatalf("%s: no PIN copy recorded", step)
	}
	for i, c := range copies {
		if len(c) == 0 {
			t.Fatalf("%s: copy %d is empty", step, i)
		}
		if !bytes.Equal(c, make([]byte, len(c))) {
			t.Fatalf("%s: copy %d not zeroed: %q", step, i, c)
		}
	}
}

func TestSoftwareBackend_WipesPINCopies(t *testing.T) {
	const (
		soPIN    = "so-pin-123456"
		soPIN2   = "so-pin-654321"
		userPIN  = "user-pin-1234"
		userPIN2 = "user-pin-9876"
	)
	b, _ := newTestBackend(t)
	copies := recordPINCopies(t)

	step := func(name string, fn func() error, wantErr error) {
		t.Helper()
		*copies = nil
		err := fn()
		if !errors.Is(err, wantErr) {
			t.Fatalf("%s: err = %v, want %v", name, err, wantErr)
		}
		assertCopiesZero(t, name, *copies)
	}

	step("set SO PIN", func() error { return b.SetSOPIN("", soPIN) }, nil)
	step("verify SO PIN", func() error { return b.VerifySOPIN(soPIN) }, nil)
	step("verify wrong SO PIN", func() error { return b.VerifySOPIN(soPIN2) }, ErrPINInvalid)
	step("set user PIN", func() error { return b.SetUserPIN(soPIN, userPIN) }, nil)
	step("verify user PIN", func() error { return b.VerifyUserPIN(userPIN) }, nil)
	step("verify wrong user PIN", func() error { return b.VerifyUserPIN(userPIN2) }, ErrPINInvalid)
	step("change SO PIN", func() error { return b.ChangeSOPIN(soPIN, soPIN2) }, nil)
	step("verify changed SO PIN", func() error { return b.VerifySOPIN(soPIN2) }, nil)
	step("old SO PIN refused", func() error { return b.VerifySOPIN(soPIN) }, ErrPINInvalid)
	step("change user PIN", func() error { return b.ChangeUserPIN(userPIN, userPIN2) }, nil)
	step("verify changed user PIN", func() error { return b.VerifyUserPIN(userPIN2) }, nil)

	// The FIDO2 cache keeps its own digest, never a recorded copy.
	got := b.fido2Hash.Load()
	if got == nil {
		t.Fatal("FIDO2 hash not cached after the user PIN change")
	}
	if want := ComputeFIDO2PINHash(userPIN2); !bytes.Equal(*got, want) {
		t.Fatal("cached FIDO2 hash does not match the changed user PIN")
	}
}

func TestComputeFIDO2PINHash_WipesPINCopy(t *testing.T) {
	copies := recordPINCopies(t)
	if h := ComputeFIDO2PINHash("user-pin-1234"); len(h) != FIDO2PINHashSize {
		t.Fatalf("hash length = %d, want %d", len(h), FIDO2PINHashSize)
	}
	assertCopiesZero(t, "ComputeFIDO2PINHash", *copies)
}
