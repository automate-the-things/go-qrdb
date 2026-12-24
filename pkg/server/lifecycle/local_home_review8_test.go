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

package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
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

// A unique index declared over values a home already holds twice is
// refused by the real adapter as a permanent refusal, so the tenant's
// declarations drop it instead of failing every later operation on the
// home -- including the delete that would clear the duplicate (#2615
// review 8, finding 3).
func TestLocalHome_UniqueIndexOverDuplicatesIsAPermanentRefusal(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	store := openHome(t, f.homes, f.addTenant(t, "acme")).Store()
	for _, key := range []string{"member/1", "member/2"} {
		if err := store.Put(ctx, key, []byte(`{"email":"a@example.com"}`)); err != nil {
			t.Fatalf("Put(%s): %v", key, err)
		}
	}
	err := store.RegisterEntityIndexes("member", emailIndex)
	var refused *tenant.HomeIndexRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("RegisterEntityIndexes over duplicates = %v, want a *tenant.HomeIndexRefusedError", err)
	}
}
