package pin

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

func TestWithPIN_NilIsNoPIN(t *testing.T) {
	called := false
	err := withPIN(context.Background(), nil, func(p []byte) error {
		called = true
		if p != nil {
			t.Errorf("nil PIN reached fn as %q", p)
		}
		return validatePINLength(p)
	})
	if !called {
		t.Fatal("withPIN(nil) did not call fn")
	}
	if !errors.Is(err, ErrPINTooShort) {
		t.Errorf("withPIN(nil) = %v, want ErrPINTooShort", err)
	}
	if err := checkPINLength(context.Background(), nil); !errors.Is(err, ErrPINTooShort) {
		t.Errorf("checkPINLength(nil) = %v, want ErrPINTooShort", err)
	}
}

func TestWithPIN_DestroyedSecretSkipsFn(t *testing.T) {
	s, err := secure.NewSecret(context.Background(), []byte("1234567890"))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	s.Destroy()
	if err := withPIN(context.Background(), s, func([]byte) error {
		t.Error("fn called with a destroyed PIN")
		return nil
	}); err == nil {
		t.Error("withPIN on a destroyed PIN must fail")
	}
}

// destroyedPIN is a sealed PIN that no longer opens.
func destroyedPIN(t *testing.T) *secure.Secret {
	t.Helper()
	s, err := secure.NewSecret(context.Background(), []byte("1234567890"))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	s.Destroy()
	return s
}

func TestComputeFIDO2PINHash_UnopenablePINFails(t *testing.T) {
	if h, err := ComputeFIDO2PINHash(context.Background(), destroyedPIN(t)); err == nil || h != nil {
		t.Fatalf("ComputeFIDO2PINHash(destroyed) = %x, %v; want nil, error", h, err)
	}
}

func TestService_PrepareFIDO2Hash_UnopenablePINFails(t *testing.T) {
	svc := NewService(&stubBackend{strategy: StrategySoftware}, silentLogger())
	svc.SetFIDO2HashSetter(func([]byte) { t.Error("setter called with a PIN that does not open") })
	if _, h, err := svc.prepareFIDO2Hash(context.Background(), destroyedPIN(t)); err == nil || h != nil {
		t.Fatalf("prepareFIDO2Hash(destroyed) = %x, %v; want nil, error", h, err)
	}
}

func TestLockoutBackend_ResetLockoutWithTheSOPINReachesTheBackend(t *testing.T) {
	b, _, _ := newLockoutFixture(t)
	if err := b.ResetLockout(context.Background(), sealPIN(t, lockoutSOPIN)); err != nil {
		t.Fatalf("ResetLockout with the SO PIN = %v", err)
	}
	if err := b.ResetLockout(context.Background(), sealPIN(t, lockoutWrongPIN)); !errors.Is(err, ErrPINInvalid) {
		t.Fatalf("ResetLockout with a wrong SO PIN = %v, want ErrPINInvalid", err)
	}
}

func TestSoftwareBackend_SetSOPIN_HashFailureStoresNothing(t *testing.T) {
	cfg := fastHashConfig()
	cfg.Algorithm = "bcrypt"
	b, err := NewSoftwareBackend(newMemStore(), cfg)
	if err != nil {
		t.Fatalf("NewSoftwareBackend: %v", err)
	}
	if err := b.SetSOPIN(context.Background(), nil, sealPIN(t, "so-pin-1234")); !errors.Is(err, ErrUnsupportedHashAlgorithm) {
		t.Fatalf("SetSOPIN with an unsupported hash = %v, want ErrUnsupportedHashAlgorithm", err)
	}
	if b.SOPINSet() {
		t.Error("a failed hash must not set the SO PIN")
	}
}
