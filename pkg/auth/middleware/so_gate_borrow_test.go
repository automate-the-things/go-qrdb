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

package middleware

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// soGateToleranceBound is how long an SO-gated request may take before the
// tolerance test calls it wedged. A gate decision takes milliseconds; a
// deadlocked one never returns.
const soGateToleranceBound = 30 * time.Second

// pinAddrVerifier is an SOPINVerifier that records the sealed PIN it is
// handed, then delegates to next. With inner set it also allocates, opens and
// destroys protected memory of its own first, as a hardware-backed verifier
// may.
type pinAddrVerifier struct {
	next  SOPINVerifier
	inner *secure.Secret

	mu    sync.Mutex
	addrs []*secure.Secret
}

var _ SOPINVerifier = (*pinAddrVerifier)(nil)

func (v *pinAddrVerifier) VerifySOPIN(ctx context.Context, tenantID string, pin *secure.Secret) error {
	v.mu.Lock()
	v.addrs = append(v.addrs, pin)
	v.mu.Unlock()
	if v.inner != nil {
		scratch, err := secure.NewBuffer(16)
		if err != nil {
			return err
		}
		defer scratch.Destroy()
		opened, err := v.inner.Open(ctx)
		if err != nil {
			return err
		}
		opened.Destroy()
	}
	return v.next.VerifySOPIN(ctx, tenantID, pin)
}

func (v *pinAddrVerifier) pins() []*secure.Secret {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([]*secure.Secret(nil), v.addrs...)
}

// The gate hands the verifier the factor's own sealed PIN, never a plaintext
// copy of it: the verifier borrows the bytes only inside its comparison
// (docs/plans/1809.md slice 8).
func TestSOGate_HandsTheVerifierTheSealedPIN(t *testing.T) {
	roles, soRoleID := seededSORoles(t)
	verifier := &pinAddrVerifier{next: newSORealFixture(t).verifier}
	gate := NewSOGate(roles, verifier, audit.NewRingBuffer(16), audit.FailClosed, nil)

	defer secure.GuardBorrows(t.Fatalf)()
	f := NewSOFactor(t.Context(), []byte(soGatePIN), true, "")
	want := f.PIN
	if err := gate.Enforce(WithSOFactor(officerCtx(soRoleID), f), permission.SealRekey, "r", "a"); err != nil {
		t.Fatalf("Enforce: %v", err)
	}

	pins := verifier.pins()
	if len(pins) != 1 {
		t.Fatalf("the verifier was called %d times, want once", len(pins))
	}
	if pins[0] != want {
		t.Fatal("the verifier did not receive the factor's sealed PIN")
	}
}

// The verifier borrows the sealed PIN inside its own comparison, and a
// verifier that also allocates, opens and destroys protected memory must
// complete, with the armed guard silent, because none of it
// reenters the PIN's buffer. The request runs under a bounded wait so a
// deadlock fails the test instead of hanging the package.
func TestSOGate_ToleratesAVerifierThatAllocatesProtectedMemory(t *testing.T) {
	inner, err := secure.NewSecret(t.Context(), []byte("the verifier's own secret"))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	defer inner.Destroy()

	roles, soRoleID := seededSORoles(t)
	verifier := &pinAddrVerifier{next: newSORealFixture(t).verifier, inner: inner}
	gate := NewSOGate(roles, verifier, audit.NewRingBuffer(16), audit.FailClosed, nil)

	for _, tc := range []struct {
		pin   string
		admit bool
	}{{soGatePIN, true}, {"wrong", false}} {
		f := NewSOFactor(t.Context(), []byte(tc.pin), true, "")
		stop := secure.GuardBorrows(t.Errorf)
		done := make(chan error, 1)
		go func() {
			// A guard violation Goexits this goroutine; the deferred close still
			// unblocks the wait, and stop reports it.
			defer close(done)
			done <- gate.Enforce(WithSOFactor(officerCtx(soRoleID), f), permission.SealRekey, "r", "a")
		}()
		select {
		case err := <-done:
			stop()
			if admitted := err == nil; admitted != tc.admit {
				t.Fatalf("PIN %q: Enforce = %v, want admitted %v", tc.pin, err, tc.admit)
			}
		case <-time.After(soGateToleranceBound):
			stop()
			t.Fatalf("PIN %q: the gate did not decide within %v: a verifier using protected "+
				"memory inside the PIN's borrow wedged it", tc.pin, soGateToleranceBound)
		}
	}
	if got := len(verifier.pins()); got != 2 {
		t.Fatalf("the verifier was called %d times, want twice", got)
	}
}
