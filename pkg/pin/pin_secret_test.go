package pin

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// sealPIN seals a literal test PIN the way a transport seals a decoded one,
// and destroys it when the test ends. The empty string is "no PIN" (nil),
// as a transport passes nil for an absent PIN field.
func sealPIN(tb testing.TB, pin string) *secure.Secret {
	tb.Helper()
	if pin == "" {
		return nil
	}
	s, err := secure.NewSecret(context.Background(), []byte(pin))
	if err != nil {
		tb.Fatalf("seal test PIN: %v", err)
	}
	tb.Cleanup(s.Destroy)
	return s
}

// fido2PINHash is ComputeFIDO2PINHash over a sealed literal PIN.
func fido2PINHash(tb testing.TB, pin string) []byte {
	tb.Helper()
	h, err := ComputeFIDO2PINHash(context.Background(), sealPIN(tb, pin))
	if err != nil {
		tb.Fatalf("ComputeFIDO2PINHash: %v", err)
	}
	return h
}
