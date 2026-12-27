// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// newHomesOn returns a LocalTenantHomes of backend over the fixture's
// registry.
func (f *homeFixture) newHomesOn(t *testing.T, backend database.BackendType) *LocalTenantHomes {
	t.Helper()
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:  backend,
		DataDir:  f.dataDir,
		Registry: f.reg,
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes(%s): %v", backend, err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	return homes
}

// TestLocalHome_HoldHomeReportsStoreDirUnderHold: HoldHome reads the home's
// store directory once the home is held: a tenant with no home reports
// none, and while held no open can create one; a tenant with a home
// reports its Pebble directory, wherever the home lives.
func TestLocalHome_HoldHomeReportsStoreDirUnderHold(t *testing.T) {
	f := encryptedHomeFixture(t)

	tb := f.addTenant(t, "empty")
	dir, release, err := f.homes.HoldHome("empty")
	if err != nil || dir != "" {
		t.Fatalf("HoldHome(no home) = %q, %v; want \"\", nil", dir, err)
	}
	if _, err := f.homes.openUnleased(tb); !errors.Is(err, ErrLocalHomeHeld) {
		t.Fatalf("Open while held = %v; want ErrLocalHomeHeld", err)
	}
	if _, serr := os.Stat(f.homes.HomeDir("empty")); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("a held tenant's home was created: stat = %v", serr)
	}
	release()

	writeMarkers(t, openHome(t, f.homes, f.addTenant(t, "acme")).Store(), "held")
	dir, release, err = f.homes.HoldHome("acme")
	if err != nil {
		t.Fatalf("HoldHome: %v", err)
	}
	defer release()
	if want := filepath.Join(f.homes.HomeDir("acme"), "pebble"); dir != want {
		t.Fatalf("HoldHome dir = %q; want %q", dir, want)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the held home is still open")
	}
}

// TestLocalHome_HoldReleaseOpensUnsealedHome pins that releasing a hold
// over an unsealed tenant opens its home again (and so starts its lease
// sweeper): the migration's unseal happened under the hold, so no unseal
// event will.
func TestLocalHome_HoldReleaseOpensUnsealedHome(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.addTenant(t, "acme")
	_, release, err := f.homes.HoldHome("acme")
	if err != nil {
		t.Fatalf("HoldHome: %v", err)
	}
	release()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.homes.mu.Lock()
		_, open := f.homes.homes["acme"]
		f.homes.mu.Unlock()
		if open {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("home not opened after its hold was released")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestLocalHome_HoldHomeRefusesHomeItCannotRecode: a memory home and an
// objstore home cannot be re-encrypted file by file, so HoldHome refuses
// them with ErrLocalHomeNotRecodable and does not hold them; a tenant with
// no home on either backend holds with no store.
func TestLocalHome_HoldHomeRefusesHomeItCannotRecode(t *testing.T) {
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	if dir, release, err := mem.HoldHome("acme"); err != nil || dir != "" {
		t.Fatalf("memory HoldHome(no home) = %q, %v; want \"\", nil", dir, err)
	} else {
		release()
	}
	if _, err := mem.openUnleased(tb); err != nil {
		t.Fatalf("memory Open: %v", err)
	}
	if _, _, err := mem.HoldHome("acme"); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("memory HoldHome = %v; want ErrLocalHomeNotRecodable", err)
	}
	if _, err := mem.openUnleased(tb); err != nil {
		t.Fatalf("a refused hold left the memory home held: Open = %v", err)
	}

	obj := f.newHomesOn(t, database.BackendObjstore)
	if dir, release, err := obj.HoldHome("acme"); err != nil || dir != "" {
		t.Fatalf("objstore HoldHome(no home) = %q, %v; want \"\", nil", dir, err)
	} else {
		release()
	}
	if err := os.MkdirAll(obj.HomeDir("acme"), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if _, _, err := obj.HoldHome("acme"); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("objstore HoldHome = %v; want ErrLocalHomeNotRecodable", err)
	}
	if obj.held["acme"] != 0 {
		t.Fatal("a refused hold was counted")
	}
}

// TestLocalHome_RefusedHoldKeepsHomeOpen: a hold refused because the home
// cannot be re-encrypted leaves the home open, with its lease sweeper.
func TestLocalHome_RefusedHoldKeepsHomeOpen(t *testing.T) {
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	h := openHome(t, mem, f.addTenant(t, "acme"))
	if _, _, err := mem.HoldHome("acme"); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("HoldHome = %v; want ErrLocalHomeNotRecodable", err)
	}
	mem.mu.Lock()
	still := mem.homes["acme"]
	mem.mu.Unlock()
	if still != h {
		t.Fatal("a refused hold closed the home")
	}
	h.gateMu.Lock()
	closing := h.closing
	h.gateMu.Unlock()
	if closing {
		t.Fatal("a refused hold began closing the home")
	}
}

// A memory home between its detach and its snapshot is in neither homes
// nor mem: a hold refuses it rather than report the tenant has no home.
func TestLocalHome_HoldRefusesAClosingMemoryHome(t *testing.T) {
	f := encryptedHomeFixture(t)
	homes, err := NewLocalTenantHomes(LocalTenantHomesConfig{
		Backend:  database.BackendMemory,
		DataDir:  f.dataDir,
		Registry: f.reg,
	})
	if err != nil {
		t.Fatalf("NewLocalTenantHomes: %v", err)
	}
	t.Cleanup(func() { _ = homes.Close() })
	homes.mu.Lock()
	homes.closing["acme"] = &LocalTenantHome{tenantID: "acme", memory: true, released: make(chan struct{})}
	homes.mu.Unlock()

	if _, unhold, err := homes.HoldHome("acme"); !errors.Is(err, ErrLocalHomeClosing) {
		if unhold != nil {
			unhold()
		}
		t.Fatalf("HoldHome of a closing memory home = %v; want ErrLocalHomeClosing", err)
	}
}

// A hold of a tenant whose Pebble home is still closing returns only once
// that home has released its files.
func TestLocalHome_HoldWaitsForAClosingPebbleHome(t *testing.T) {
	f := encryptedHomeFixture(t)
	closing := &LocalTenantHome{tenantID: "acme", released: make(chan struct{})}
	f.homes.mu.Lock()
	f.homes.closing["acme"] = closing
	f.homes.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		_, unhold, err := f.homes.HoldHome("acme")
		if err == nil {
			unhold()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("HoldHome returned (%v) before the closing home released its files", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(closing.released)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("HoldHome after the release = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("HoldHome did not return once the home was released")
	}
}

// A hold that waits for a close another caller began refuses when that
// close failed to release the home's engine or store, as a close the hold
// began itself would, and takes no hold.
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

// TestLocalHome_TenantIDMustNameADirectory: a tenant ID that cannot name a
// directory or bucket prefix of its own is refused before any path is
// built from it.
func TestLocalHome_TenantIDMustNameADirectory(t *testing.T) {
	f := encryptedHomeFixture(t)
	for _, id := range []string{"", ".", "..", "../x", "a/b", `a\b`, "/abs"} {
		if err := checkHomeTenantID(id); !errors.Is(err, ErrInvalidHomeTenantID) {
			t.Errorf("checkHomeTenantID(%q) = %v; want ErrInvalidHomeTenantID", id, err)
		}
		if _, _, err := f.homes.HoldHome(id); !errors.Is(err, ErrInvalidHomeTenantID) {
			t.Errorf("HoldHome(%q) = %v; want ErrInvalidHomeTenantID", id, err)
		}
	}
	if err := checkHomeTenantID("acme-1"); err != nil {
		t.Fatalf("checkHomeTenantID(acme-1) = %v; want nil", err)
	}
}
