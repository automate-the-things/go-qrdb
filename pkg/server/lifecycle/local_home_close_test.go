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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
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

// TestLocalHome_SealWaitsForLeasedOperation: a seal closes the home only
// once the operations leased through OpenHome end, so none runs on a closed
// store; a lease on a closing home is refused.
func TestLocalHome_SealWaitsForLeasedOperation(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	store, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	defer release()
	h := f.homes.homes["acme"]

	sealed := make(chan error, 1)
	go func() { sealed <- f.reg.SealTenant("acme") }()
	waitClosing(t, h)
	if err := leaseErr(h); !errors.Is(err, ErrLocalHomeClosing) {
		t.Fatalf("lease on a closing home = %v; want ErrLocalHomeClosing", err)
	}
	select {
	case err := <-sealed:
		t.Fatalf("the seal finished while an operation was leased: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	// The leased operation still runs on an open store.
	if err := store.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put during the seal: %v", err)
	}
	release()
	select {
	case err := <-sealed:
		if err != nil {
			t.Fatalf("SealTenant: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the seal did not finish after the lease was released")
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the home is still open after its barrier sealed")
	}
}

// TestLocalHome_SealDoesNotHoldOtherTenants: while a seal waits for one
// tenant's leased operation, other tenants' homes still open: the wait does
// not hold the registry's lock, so an operation that calls another home does
// not deadlock. The sealing tenant's home is fenced, not reopened.
func TestLocalHome_SealDoesNotHoldOtherTenants(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	other := f.addTenant(t, "other")
	_, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	defer release()
	h := f.homes.homes["acme"]
	sealed := make(chan error, 1)
	go func() { sealed <- f.reg.SealTenant("acme") }()
	waitClosing(t, h)
	got := make(chan error, 1)
	go func() {
		_, rel, err := f.homes.OpenHome(ctx, other)
		if err == nil {
			rel()
		}
		got <- err
	}()
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("OpenHome(other) during the seal: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("another tenant's open waited for the seal")
	}
	if err := openHomeErr(ctx, f.homes, tb); err == nil {
		t.Fatal("the sealing tenant's home reopened during its seal")
	}
	release()
	if err := <-sealed; err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("a home survived its barrier's seal")
	}
}

// TestLocalHome_FenceHoldsUntilUnseal: a seal fences opens of the tenant's
// home over that barrier, and a barrier whose quiesce gate is closed (a
// seal past its observers) opens no home; the fence lifts on unseal.
func TestLocalHome_FenceHoldsUntilUnseal(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	openHome(t, f.homes, tb)
	f.homes.mu.Lock()
	f.homes.sealing["acme"] = tb.Barrier()
	f.homes.mu.Unlock()
	if _, err := f.homes.openUnleased(tb); !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("open while fenced = %v; want ErrSealed", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("a fenced home was left open")
	}
	f.homes.liftFence("acme", tb.Barrier())

	tb.Barrier().Quiesce().Close()
	_, err := f.homes.openUnleased(tb)
	tb.Barrier().Quiesce().Reopen()
	if !errors.Is(err, seal.ErrSealed) {
		t.Fatalf("open while the barrier's quiesce gate is closed = %v; want ErrSealed", err)
	}

	if err := f.reg.SealTenant("acme"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	if _, err := f.homes.openUnleased(f.barrier(t, "acme")); err != nil {
		t.Fatalf("open after unseal: %v", err)
	}
}

// A first open of a home from inside a seal that has already taken its
// observers is refused: that seal would not close the home.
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

// TestLocalHome_CloseIsBoundedByDeadline: a close whose leased operation
// does not end returns ErrLocalHomeDrainTimeout at the deadline, refuses new
// operations at once, and releases the engine when the operation ends.
func TestLocalHome_CloseIsBoundedByDeadline(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	_, release, err := f.homes.OpenHome(ctx, tb)
	if err != nil {
		t.Fatalf("OpenHome: %v", err)
	}
	defer release()
	h := f.homes.homes["acme"]
	f.homes.mu.Lock()
	delete(f.homes.homes, "acme")
	f.homes.mu.Unlock()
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
			t.Fatalf("close past its deadline = %v; want ErrLocalHomeDrainTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close waited past its deadline")
	}
	if err := leaseErr(h); !errors.Is(err, ErrLocalHomeClosing) {
		t.Fatalf("lease after the timed-out close = %v; want ErrLocalHomeClosing", err)
	}
	release()
	select {
	case <-h.released:
	case <-time.After(5 * time.Second):
		t.Fatal("the engine was not released when the operation ended")
	}
	if _, err := h.services.KV.Get(ctx, "k"); err == nil {
		t.Fatal("the released engine still serves reads")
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

// An idle home -- no caller holds a lease on it -- whose lease sweeper is
// stuck in a revoke does not hold its seal past the drain deadline: the
// close cancels the expiry and returns ErrLocalHomeDrainTimeout, and the
// engine and store are closed only once the sweeper exits.
func TestLocalHome_IdleHomeStuckSweeperBoundedByDeadline(t *testing.T) {
	stuck := make(chan struct{})
	var cancelled, joined atomic.Bool
	h := &LocalTenantHome{
		tenantID:  "acme",
		stopExp:   func() { <-stuck; joined.Store(true) },
		cancelExp: func() { cancelled.Store(true) },
		released:  make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() {
		_, err := h.close(time.After(50 * time.Millisecond))
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrLocalHomeDrainTimeout) {
			t.Fatalf("close of an idle home with a stuck sweeper = %v; want ErrLocalHomeDrainTimeout", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close of an idle home waited past its deadline for the stuck sweeper")
	}
	if !cancelled.Load() {
		t.Fatal("the deadline did not cancel the lease expiry")
	}
	select {
	case <-h.released:
		t.Fatal("the home's store was closed while its sweeper was still revoking")
	case <-time.After(50 * time.Millisecond):
	}
	close(stuck)
	select {
	case <-h.released:
	case <-time.After(10 * time.Second):
		t.Fatal("the home was not released once its sweeper exited")
	}
	if !joined.Load() {
		t.Fatal("release did not join the sweeper")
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
	waitClosing(t, h)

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

// TestLocalHome_CloseReleasesHubAndHooks: closing a home closes its watch
// hub, and a tenant's sealing hook is kept once per tenant, not once per
// barrier ever opened.
func TestLocalHome_CloseReleasesHubAndHooks(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	hub := openHome(t, f.homes, tb).hub
	_, release, err := f.homes.HoldHome("acme")
	if err != nil {
		t.Fatalf("HoldHome: %v", err)
	}
	release()
	if _, err := hub.Watch(ctx, "k"); err == nil {
		t.Fatal("the closed home's watch hub still accepts watchers")
	}
	for range 3 {
		openHome(t, f.homes, f.barrier(t, "acme"))
		if err := f.reg.SealTenant("acme"); err != nil {
			t.Fatalf("SealTenant: %v", err)
		}
		if err := f.reg.UnsealTenant(ctx, "acme", seal.Credentials{}); err != nil {
			t.Fatalf("UnsealTenant: %v", err)
		}
	}
	if n := len(f.homes.hooked); n != 1 {
		t.Fatalf("hooked holds %d entries for one tenant; want 1", n)
	}
}
