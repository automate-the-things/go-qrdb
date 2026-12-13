package auth

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// sealTestPIN seals p the way a transport hands a presented PIN to
// SetSOPIN and VerifySOPIN. An empty p yields nil, the "no PIN" case.
func sealTestPIN(tb testing.TB, p []byte) *secure.Secret {
	tb.Helper()
	if len(p) == 0 {
		return nil
	}
	s, err := secure.NewSecret(context.Background(), append([]byte(nil), p...))
	if err != nil {
		tb.Fatalf("seal test PIN: %v", err)
	}
	tb.Cleanup(s.Destroy)
	return s
}
