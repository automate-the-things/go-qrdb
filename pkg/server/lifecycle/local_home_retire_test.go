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

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// TestLocalHome_RetireRemovesHome: RetireTenantHome closes a pebble home and
// removes its directory, and deletes an objstore home's bucket prefix
// (another tenant's whose ID shares the prefix's characters is kept).
func TestLocalHome_RetireRemovesHome(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	writeMarkers(t, openHome(t, f.homes, f.addTenant(t, "acme")).Store(), "retire")
	dir := f.homes.HomeDir("acme")
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome(pebble): %v", err)
	}
	if f.homeIsOpen("acme") {
		t.Fatal("the retired home is still open")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retired home's directory remains: stat = %v", err)
	}
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("second RetireTenantHome: %v", err)
	}

	obj := f.newHomesOn(t, database.BackendObjstore)
	withStore := func(fn func(objstore.Store)) {
		t.Helper()
		store, err := openObjstoreStore(obj.storage, obj.dataDir)
		if err != nil {
			t.Fatalf("openObjstoreStore: %v", err)
		}
		defer func() { _ = objstore.CloseStore(store) }()
		fn(store)
	}
	for _, id := range []string{"t1", "t10"} {
		writeMarkers(t, openHome(t, obj, f.addTenant(t, id)).Store(), "retire-"+id)
		if err := f.reg.SealTenant(id); err != nil {
			t.Fatalf("SealTenant(%s): %v", id, err)
		}
		withStore(func(store objstore.Store) {
			key := obj.objstorePrefix(id) + "/000001.sst"
			if err := store.PutWithContext(ctx, key, bytes.NewReader([]byte("sst"))); err != nil {
				t.Fatalf("PutWithContext: %v", err)
			}
		})
	}
	objects := func(id string) (n int) {
		t.Helper()
		withStore(func(store objstore.Store) {
			keys, err := store.ListWithContext(ctx, obj.objstorePrefix(id)+"/")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			n = len(keys)
		})
		return n
	}
	if err := obj.RetireTenantHome(ctx, "t1"); err != nil {
		t.Fatalf("RetireTenantHome(objstore): %v", err)
	}
	if n := objects("t1"); n != 0 {
		t.Fatalf("%d objects of the retired home remain in the bucket", n)
	}
	if objects("t10") == 0 {
		t.Fatal("retiring t1 deleted t10's objects")
	}
}

// TestLocalHome_RetireFencesALaterOpen: an open of the home queued before
// the retire -- the background open of the tenant's last unseal
// (openInBackground) -- that runs after it is refused. Unfenced, it opened
// a new engine in the home the retire was removing (RemoveAll: "directory
// not empty") or had removed, under the barrier the tenant's teardown
// destroys next, and that engine's failed writes ended the process.
func TestLocalHome_RetireFencesALaterOpen(t *testing.T) {
	ctx := context.Background()
	f := encryptedHomeFixture(t)
	tb := f.addTenant(t, "acme")
	writeMarkers(t, openHome(t, f.homes, tb).Store(), "fence")
	dir := f.homes.HomeDir("acme")
	if err := f.homes.RetireTenantHome(ctx, "acme"); err != nil {
		t.Fatalf("RetireTenantHome: %v", err)
	}

	if _, err := f.homes.openUnleased(tb); !errors.Is(err, errLocalHomeRetired) {
		t.Fatalf("background open after the retire = %v; want errLocalHomeRetired", err)
	}
	if err := openHomeErr(ctx, f.homes, tb); !errors.Is(err, errLocalHomeRetired) {
		t.Fatalf("OpenHome after the retire = %v; want errLocalHomeRetired", err)
	}
	f.homes.openInBackground(ctx, "acme")
	f.homes.opens.Wait()
	if f.homeIsOpen("acme") {
		t.Fatal("an open after the retire reopened the home")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an open after the retire recreated the home's directory: stat = %v", err)
	}

	// The teardown destroys the barrier; a tenant registered again under the
	// ID has a new barrier, which the fence does not hold back.
	if err := f.reg.DestroyTenant(ctx, "acme"); err != nil {
		t.Fatalf("DestroyTenant: %v", err)
	}
	again := f.addTenant(t, "acme")
	if raw, err := openHome(t, f.homes, again).Store().Get(ctx, "record/1"); err == nil && len(raw) > 0 {
		t.Fatalf("the new incarnation's home holds the retired home's records: %q", raw)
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

// RetireTenantHome and Close wait for a home's operations without the
// homes' lock, so an operation that opens another home before it ends does
// not deadlock them.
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
// the engine to be released, and no open runs meanwhile.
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
