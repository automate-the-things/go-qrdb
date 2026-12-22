package lifecycle

import (
	"errors"
	"testing"
)

// A hold that waits for a close another caller began refuses when that
// close failed to release the home's engine or store, as a close the hold
// began itself would, and takes no hold (#2615 review 8, finding 10).
func TestLocalHome_HoldRefusesAFailedPriorClose(t *testing.T) {
	f := encryptedHomeFixture(t)
	errClose := errors.New("store close failed")
	closing := &LocalTenantHome{tenantID: "acme", released: make(chan struct{}), releaseErr: errClose}
	close(closing.released)
	f.homes.mu.Lock()
	f.homes.closing["acme"] = closing
	f.homes.mu.Unlock()

	_, unhold, err := f.homes.HoldHome("acme")
	if !errors.Is(err, errClose) {
		if unhold != nil {
			unhold()
		}
		t.Fatalf("HoldHome over a failed close = %v, want %v", err, errClose)
	}
	f.homes.mu.Lock()
	held := f.homes.held["acme"]
	f.homes.mu.Unlock()
	if held != 0 {
		t.Fatalf("a refused hold left the tenant held (%d)", held)
	}
}
