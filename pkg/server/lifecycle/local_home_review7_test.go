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
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/homegen"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// The home generation reaches the tenant package only through the opener
// AttachLocalTenantHomes hands it: the exported LocalTenantHomes carries no
// generation method, so no public type takes on the contract.
func TestLocalHome_GenerationStaysOffTheExportedOpener(t *testing.T) {
	if _, ok := any(&LocalTenantHomes{}).(homegen.Opener[tenant.HomeKVStore]); ok {
		t.Fatal("LocalTenantHomes exports the home-generation contract")
	}
	if _, ok := any(generationalHomes{}).(homegen.Opener[tenant.HomeKVStore]); !ok {
		t.Fatal("the attached opener does not report the home generation")
	}
	if _, ok := any(generationalHomes{}).(tenant.HomeOpener); !ok {
		t.Fatal("the attached opener is not a tenant.HomeOpener")
	}
}

// endLease ends the one operation leased on h, as its release does.
func endLease(h *LocalTenantHome) {
	h.gateMu.Lock()
	defer h.gateMu.Unlock()
	h.inflight--
	if h.inflight == 0 && h.idle != nil {
		close(h.idle)
		h.idle = nil
	}
}

// waitHomeClosing waits until close has fenced h.
func waitHomeClosing(t *testing.T, h *LocalTenantHome) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h.gateMu.Lock()
		closing := h.closing
		h.gateMu.Unlock()
		if closing {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("close did not fence the home")
		}
		time.Sleep(time.Millisecond)
	}
}

// At the drain deadline a close cancels the lease expiry and returns
// without waiting for the sweeper, whose revoke may be stuck behind a
// write; the sweeper is joined when the home is released.
func TestLocalHome_DrainDeadlineDoesNotWaitForTheSweeper(t *testing.T) {
	stuck := make(chan struct{})
	var cancelled, joined atomic.Bool
	h := &LocalTenantHome{
		tenantID:  "acme",
		stopExp:   func() { <-stuck; joined.Store(true) },
		cancelExp: func() { cancelled.Store(true) },
		released:  make(chan struct{}),
		inflight:  1,
	}
	deadline := make(chan time.Time)
	close(deadline)
	done := make(chan error, 1)
	go func() {
		_, err := h.close(deadline)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrLocalHomeDrainTimeout) {
			t.Fatalf("close at the deadline = %v; want ErrLocalHomeDrainTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close at the deadline waited for the stuck sweeper")
	}
	if !cancelled.Load() {
		t.Fatal("the deadline did not cancel the lease expiry")
	}
	endLease(h)
	close(stuck)
	select {
	case <-h.released:
	case <-time.After(10 * time.Second):
		t.Fatal("the home was not released once its operation ended")
	}
	if !joined.Load() {
		t.Fatal("release did not join the sweeper")
	}
}

// An open through a barrier that is no longer the tenant's registered one
// is refused before it changes anything: the retirement fence of the
// current incarnation stays, and an open through that barrier is still
// refused.
func TestLocalHome_ObsoleteBarrierKeepsTheRetirementFence(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	f.homes.opens.Wait()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("obsolete-barrier"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	obsolete, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "obsolete/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	f.homes.mu.Lock()
	f.homes.retired["acme"] = tb.Barrier()
	f.homes.mu.Unlock()

	if err := openHomeErr(ctx, f.homes, seal.WrapTenantBarrier("acme", obsolete)); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("OpenHome through an obsolete barrier = %v; want seal.ErrSealed", err)
	}
	f.homes.mu.Lock()
	fenced := f.homes.retired["acme"]
	f.homes.mu.Unlock()
	if fenced != tb.Barrier() {
		t.Fatal("an obsolete barrier cleared the retirement fence")
	}
	if err := openHomeErr(ctx, f.homes, tb); !errors.Is(err, errLocalHomeRetired) {
		t.Fatalf("OpenHome through the retired barrier = %v; want errLocalHomeRetired", err)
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

// Close joins a close already running (a seal's, a hold's or a retire's),
// so no engine outlives it.
func TestLocalHome_CloseJoinsARunningClose(t *testing.T) {
	f := encryptedHomeFixture(t)
	h := &LocalTenantHome{tenantID: "acme", released: make(chan struct{}), stopExp: func() {}, inflight: 1}
	// On every path out, before the fixture's Close, which waits for it.
	end := sync.OnceFunc(func() { endLease(h) })
	defer end()
	f.homes.mu.Lock()
	f.homes.detachLocked(h)
	f.homes.mu.Unlock()
	go func() { _ = f.homes.closeDetached(h, nil) }()
	waitHomeClosing(t, h)

	done := make(chan error, 1)
	go func() { done <- f.homes.Close() }()
	select {
	case err := <-done:
		t.Fatalf("Close returned (%v) while a detached home still held its store", err)
	case <-time.After(200 * time.Millisecond):
	}
	end()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return once the running close ended")
	}
	select {
	case <-h.released:
	default:
		t.Fatal("Close returned before the detached home was released")
	}
}

// An open refused because the tenant's home was still closing (an unseal
// during a timed-out close) is retried once that close ends, so the tenant
// gets its lease sweeper without waiting for a request.
func TestLocalHome_OpenRefusedDuringACloseRetriesAfterIt(t *testing.T) {
	f := encryptedHomeFixture(t)
	f.addTenant(t, "acme")
	f.homes.opens.Wait()
	if f.homeIsOpen("acme") {
		t.Fatal("the home was opened before the test's close; the test needs a closed home")
	}
	old := &LocalTenantHome{tenantID: "acme", released: make(chan struct{})}
	f.homes.mu.Lock()
	f.homes.detachLocked(old)
	f.homes.mu.Unlock()
	// On every path out, before the fixture's Close, which waits for it.
	end := sync.OnceFunc(func() {
		close(old.released)
		f.homes.endClose(old)
	})
	defer end()

	f.homes.openInBackground(context.Background(), "acme")
	f.homes.opens.Wait()
	if f.homeIsOpen("acme") {
		t.Fatal("a home opened while the old one was closing")
	}
	end()
	f.homes.opens.Wait()
	if !f.homeIsOpen("acme") {
		t.Fatal("the refused open was not retried once the close ended")
	}
}
