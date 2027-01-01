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
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homecoord"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// blockedLimit is how long a call may take before the test holds it to be
// blocked for good: far above what a loaded host needs, far below the
// package's own limit.
const blockedLimit = 2 * time.Minute

// waitClosing waits until h's close has begun.
func waitClosing(t *testing.T, h *LocalTenantHome) {
	t.Helper()
	stop := time.Now().Add(blockedLimit)
	for {
		h.gateMu.Lock()
		closing := h.closing
		h.gateMu.Unlock()
		if closing {
			return
		}
		if time.Now().After(stop) {
			t.Fatal("the home's close never began")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A memory home whose seal drain times out takes its records with the
// home's writes fenced: an operation still running cannot report a write
// the taken records do not hold (finding 3).
func TestLocalHome_TimedOutMemoryWriteFailsAfterTheRecordsAreTaken(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "acme")
	store, release, err := mem.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	defer release()
	before := []byte("qrdb-written-before-the-seal")
	if err := store.Put(ctx, "user/1", before); err != nil {
		t.Fatalf("Put: %v", err)
	}
	mem.mu.Lock()
	h := mem.homes["acme"]
	mem.detachLocked(h)
	mem.mu.Unlock()
	deadline := make(chan time.Time)
	close(deadline)
	// Through closeDetached, as a seal closes the home: it ends the close
	// once the lease above is released, so the homes' Close joins it.
	if err := mem.closeDetached(h, deadline); !errors.Is(err, ErrLocalHomeDrainTimeout) {
		t.Fatalf("close past its deadline = %v; want ErrLocalHomeDrainTimeout", err)
	}
	mem.mu.Lock()
	sealed := mem.mem["acme"]
	mem.mu.Unlock()
	if sealed == nil {
		t.Fatal("the timed-out close kept no records")
	}
	after := []byte("qrdb-written-after-the-seal")
	if err := store.Put(ctx, "user/2", after); !errors.Is(err, ErrLocalHomeClosing) || !errors.Is(err, homecoord.ErrHomeUnavailable) {
		t.Fatalf("Put after the records were taken = %v; want ErrLocalHomeClosing", err)
	}
	plain, err := tb.Barrier().Decrypt(sealed)
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Contains(plain, before) {
		t.Fatal("the taken records lack the write acknowledged before the seal")
	}
	if bytes.Contains(plain, after) {
		t.Fatal("the taken records hold a write that was refused")
	}
}

// A first open of a home from inside a seal that has already taken its
// observers is refused: that seal would not close the home (finding 5).
func TestLocalHome_FirstOpenDuringASealIsRefused(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	f.homes.opens.Wait()
	f.homes.mu.Lock()
	_, hooked := f.homes.hooked["acme"]
	f.homes.mu.Unlock()
	if hooked {
		t.Fatal("the home was opened before the test's seal; the test needs a never-opened home")
	}
	got := make(chan error, 1)
	tb.Barrier().OnSealing(func(context.Context) error {
		_, rel, err := f.homes.OpenHome(ctx, tb)
		if err == nil {
			rel()
		}
		got <- err
		return nil
	})
	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := <-got; !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("OpenHome during the seal = %v; want seal.ErrSealed", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("a home opened during the seal outlived it")
	}
}

// RetireTenantHome and Close wait for a home's operations without the
// homes' lock, so an operation that opens another home before it ends does
// not deadlock them (finding 6).
func TestLocalHome_RetireAndCloseDoNotHoldTheLockWhileDraining(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*homeFixture) error
	}{
		{"retire", func(f *homeFixture) error { return f.homes.RetireTenantHome(context.Background(), "acme") }},
		{"close", func(f *homeFixture) error { return f.homes.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := encryptedHomeFixture(t)
			tb := f.addTenant(t, "acme")
			other := f.addTenant(t, "other")
			_, release, err := f.homes.OpenHome(ctx, tb)
			if err != nil {
				t.Fatalf("OpenHome: %v", err)
			}
			// On every path out, before the fixture's Close, which waits for it.
			defer release()
			f.homes.mu.Lock()
			h := f.homes.homes["acme"]
			f.homes.mu.Unlock()
			done := make(chan error, 1)
			go func() { done <- tc.run(f) }()
			waitClosing(t, h)
			// The leased operation opens another tenant's home before it ends.
			opened := make(chan error, 1)
			go func() {
				_, rel, err := f.homes.OpenHome(ctx, other)
				if err == nil {
					rel()
				}
				opened <- err
			}()
			select {
			case <-opened:
			case <-time.After(blockedLimit):
				t.Fatalf("%s held the homes' lock while waiting for the home's operations", tc.name)
			}
			release()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("%s: %v", tc.name, err)
				}
			case <-time.After(blockedLimit):
				t.Fatalf("%s did not end once the operation ended", tc.name)
			}
		})
	}
}

// RetireTenantHome does not delete a home's files while a close of the
// home is still running (a seal's, past its drain timeout): it waits for
// the engine to be released, and no open runs meanwhile (finding 7).
func TestLocalHome_RetireWaitsForARunningClose(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	_, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	defer release()
	f.homes.mu.Lock()
	h := f.homes.homes["acme"]
	f.homes.detachLocked(h)
	f.homes.mu.Unlock()
	deadline := make(chan time.Time)
	close(deadline)
	if err := f.homes.closeDetached(h, deadline); !errors.Is(err, ErrLocalHomeDrainTimeout) {
		t.Fatalf("closeDetached past its deadline = %v; want ErrLocalHomeDrainTimeout", err)
	}
	if _, err := f.homes.openUnleased(tb); !errors.Is(err, ErrLocalHomeClosing) {
		t.Fatalf("open while the home is still closing = %v; want ErrLocalHomeClosing", err)
	}
	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := f.homes.RetireTenantHome(short, "acme"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RetireTenantHome while the engine is open = %v; want the context's deadline", err)
	}
	if _, err := os.Stat(f.homes.HomeDir("acme")); err != nil {
		t.Fatalf("the home's files were touched while its engine was open: %v", err)
	}
	release()
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome once released: %v", err)
	}
	if _, err := os.Stat(f.homes.HomeDir("acme")); !os.IsNotExist(err) {
		t.Fatalf("home directory after the retire: %v; want it removed", err)
	}
}

// TestLocalHome_ShamirMigrationRefusesHomeBeforeDistributingShares: a
// Shamir migration of a tenant whose home it cannot re-encrypt is refused
// with ErrLocalHomeNotRecodable before its ceremony mints the new key, so
// no Security Officer receives a share of a key no barrier will hold.
func TestLocalHome_ShamirMigrationRefusesHomeBeforeDistributingShares(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t, seal.NewNoneStrategy())
	mem := f.newHomesOn(t, database.BackendMemory)
	tb := f.addTenant(t, "vt")
	custody := sealtest.NewCustody("h1", "h2", "h3")
	custody.Install(tb.Barrier())
	hostReg := server.NewTenantHostRegistryFromLookup(f.reg, nilTenantLookup{}, slog.New(slog.DiscardHandler))
	t.Cleanup(func() { _ = hostReg.CloseAll() })
	hostReg.SetLocalHomeHolder(mem)
	if _, err := hostReg.Services(ctx, "vt"); err != nil {
		t.Fatalf("Services: %v", err)
	}
	if _, err := mem.openUnleased(tb); err != nil {
		t.Fatalf("Open: %v", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy:  seal.StrategyShamir,
		Mechanism:       seal.MechanismSwap,
		Availability:    seal.AvailabilityQuiesced,
		ShamirThreshold: 2,
		ShamirTotal:     3,
	}
	if err := hostReg.MigrateEncryption(ctx, "vt", opts); !errors.Is(err, ErrLocalHomeNotRecodable) {
		t.Fatalf("MigrateEncryption(shamir) over a memory home = %v; want ErrLocalHomeNotRecodable", err)
	}
	for _, h := range []string{"h1", "h2", "h3"} {
		if custody.Distributor.Share(seal.DomainUnseal, h) != "" {
			t.Fatalf("holder %s received a share from a migration the home refused", h)
		}
	}
}
