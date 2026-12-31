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

package seal

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/internal/epochheader"
)

// openRetireTenant opens a tenant barrier with its own root key in backend.
func openRetireTenant(t *testing.T, backend StorageBackend, tenant string) *StorageBarrier {
	t.Helper()
	strategy, err := NewSoftwareStrategy(context.Background(), []byte("pass-"+tenant))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	return openPinTestBarrier(t, backend, "tenant/"+tenant+"/root-key", strategy)
}

// reopenRetireTenant restarts a tenant barrier, which rotates its epoch.
func reopenRetireTenant(t *testing.T, running *StorageBarrier, backend StorageBackend, tenant string) *StorageBarrier {
	t.Helper()
	if err := running.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return openRetireTenant(t, backend, tenant)
}

func needsEpochs(epochs ...uint64) EpochSource {
	return func(_ context.Context, needed func(uint64)) error {
		for _, epoch := range epochs {
			needed(epoch)
		}
		return nil
	}
}

// TestRetireUnreferencedEpochs_OneTenantOnly rotates tenant A and retires its
// old epoch, and checks that tenant B still reads what it wrote before.
func TestRetireUnreferencedEpochs_OneTenantOnly(t *testing.T) {
	ctx := context.Background()
	storeA, storeB := NewMemoryBackend(), NewMemoryBackend()
	a, b := openRetireTenant(t, storeA, "a"), openRetireTenant(t, storeB, "b")

	oldA, err := a.Encrypt([]byte("a-wal-entry"))
	if err != nil {
		t.Fatalf("Encrypt A: %v", err)
	}
	oldB, err := b.Encrypt([]byte("b-wal-entry"))
	if err != nil {
		t.Fatalf("Encrypt B: %v", err)
	}
	epochA, ok := epochheader.Epoch(oldA)
	if !ok || epochA != a.EpochBarrier().CurrentEpoch() {
		t.Fatalf("epochheader.Epoch = (%d, %v), want the current epoch %d", epochA, ok, a.EpochBarrier().CurrentEpoch())
	}

	a = reopenRetireTenant(t, a, storeA, "a")
	if got, err := a.Decrypt(oldA); err != nil || string(got) != "a-wal-entry" {
		t.Fatalf("A before retirement = (%q, %v)", got, err)
	}
	purged, err := a.RetireUnreferencedEpochs(ctx)
	if err != nil || purged != 1 {
		t.Fatalf("RetireUnreferencedEpochs = (%d, %v), want (1, nil)", purged, err)
	}
	if _, err := a.Decrypt(oldA); err == nil {
		t.Fatal("A's retired epoch still decrypts")
	}
	if got, err := b.Decrypt(oldB); err != nil || string(got) != "b-wal-entry" {
		t.Fatalf("B after A's retirement = (%q, %v)", got, err)
	}

	a = reopenRetireTenant(t, a, storeA, "a")
	if _, err := a.Decrypt(oldA); err == nil {
		t.Fatal("A's retired epoch came back after a restart")
	}
}

// TestRetireUnreferencedEpochs_KeepsEpochsInUse checks each reason an epoch
// must stay: a source names it, the backend holds a value under it, or a
// source could not be read.
func TestRetireUnreferencedEpochs_KeepsEpochsInUse(t *testing.T) {
	ctx := context.Background()
	errRead := errors.New("unreadable")
	for _, tc := range []struct {
		name    string
		put     bool
		source  func(epoch uint64) EpochSource
		wantErr error
	}{
		{name: "source", source: func(epoch uint64) EpochSource { return needsEpochs(epoch) }},
		{name: "backend", put: true, source: func(uint64) EpochSource { return needsEpochs() }},
		{name: "error", wantErr: errRead, source: func(uint64) EpochSource {
			return func(context.Context, func(uint64)) error { return errRead }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemoryBackend()
			b := openRetireTenant(t, store, "a")
			epoch := b.EpochBarrier().CurrentEpoch()
			old, err := b.Encrypt([]byte("record"))
			if err != nil {
				t.Fatalf("Encrypt: %v", err)
			}
			if tc.put {
				if err := b.Put(ctx, "a/key", []byte("value")); err != nil {
					t.Fatalf("Put: %v", err)
				}
			}
			b = reopenRetireTenant(t, b, store, "a")

			purged, err := b.RetireUnreferencedEpochs(ctx, tc.source(epoch))
			if purged != 0 || !errors.Is(err, tc.wantErr) {
				t.Fatalf("RetireUnreferencedEpochs = (%d, %v), want (0, %v)", purged, err, tc.wantErr)
			}
			// The WAL's own purge must not reach the epoch either.
			if _, err := b.EpochBarrier().PurgeEpochsBefore(ctx, b.EpochBarrier().CurrentEpoch()); err != nil {
				t.Fatalf("PurgeEpochsBefore: %v", err)
			}
			if _, err := b.Decrypt(old); err != nil {
				t.Fatalf("epoch %d was purged while in use: %v", epoch, err)
			}
			if purged, err := b.RetireUnreferencedEpochs(ctx); err != nil || (purged == 1) == tc.put {
				t.Fatalf("once unreferenced = (%d, %v), backend value %v", purged, err, tc.put)
			}
		})
	}
}

// TestRetireUnreferencedEpochs_OwnWritesStay checks that an epoch this
// instance wrote under is never retired, even when no source names it: its
// ciphertext may not have reached its store yet.
func TestRetireUnreferencedEpochs_OwnWritesStay(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBackend()
	b := reopenRetireTenant(t, openRetireTenant(t, store, "a"), store, "a")
	inFlight, err := b.Encrypt([]byte("not yet stored"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	own := b.EpochBarrier().CurrentEpoch()
	if _, err := b.EpochBarrier().Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if purged, err := b.RetireUnreferencedEpochs(ctx); err != nil || purged != 1 {
		t.Fatalf("RetireUnreferencedEpochs = (%d, %v), want only the earlier epoch", purged, err)
	}
	if _, err := b.Decrypt(inFlight); err != nil {
		t.Fatalf("epoch %d was retired under an in-flight write: %v", own, err)
	}
}

// TestRetireUnreferencedEpochs_Refusals covers a barrier with nothing to
// retire and one that is sealed.
func TestRetireUnreferencedEpochs_Refusals(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryBackend()
	b := openRetireTenant(t, store, "a")
	if purged, err := b.RetireUnreferencedEpochs(ctx); err != nil || purged != 0 {
		t.Fatalf("freshly initialized = (%d, %v), want (0, nil)", purged, err)
	}
	b = reopenRetireTenant(t, b, store, "a")
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := b.RetireUnreferencedEpochs(ctx); err == nil {
		t.Fatal("a sealed barrier retired epochs")
	}
	b = openRetireTenant(t, store, "a")
	if known := b.EpochBarrier().CurrentEpoch(); known != 3 {
		t.Fatalf("current epoch = %d, want 3 after two restarts", known)
	}
}

// hookedPutBackend runs onPut before each Put reaches the store. A non-nil
// error is returned in place of the write.
type hookedPutBackend struct {
	StorageBackend
	onPut atomic.Pointer[func(key string) error]
}

func (h *hookedPutBackend) Put(ctx context.Context, key string, value []byte) error {
	if hook := h.onPut.Load(); hook != nil {
		if err := (*hook)(key); err != nil {
			return err
		}
	}
	return h.StorageBackend.Put(ctx, key, value)
}

func (h *hookedPutBackend) setHook(hook func(key string) error) { h.onPut.Store(&hook) }

func rotateEpoch(t *testing.T, b *StorageBarrier) {
	t.Helper()
	if _, err := b.EpochBarrier().Rotate(context.Background()); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
}

func wantRetired(t *testing.T, b *StorageBarrier, want int, sources ...EpochSource) {
	t.Helper()
	if purged, err := b.RetireUnreferencedEpochs(context.Background(), sources...); err != nil || purged != want {
		t.Fatalf("RetireUnreferencedEpochs = (%d, %v), want (%d, nil)", purged, err, want)
	}
}

// TestRetireUnreferencedEpochs_WriteHeldAcrossSeal holds a Put in the backend
// while its barrier seals and unseals. The ciphertext is under the epoch from
// before the seal and no scan can see it, so that epoch must stay.
func TestRetireUnreferencedEpochs_WriteHeldAcrossSeal(t *testing.T) {
	ctx := context.Background()
	store := &hookedPutBackend{StorageBackend: NewMemoryBackend()}
	b := openRetireTenant(t, store, "a")

	entered, release := make(chan struct{}), make(chan struct{})
	store.setHook(func(key string) error {
		if key == "a/held" {
			close(entered)
			<-release
		}
		return nil
	})
	put := make(chan error, 1)
	go func() { put <- b.Put(ctx, "a/held", []byte("value")) }()
	<-entered

	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.Unseal(ctx, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	purged, retireErr := b.RetireUnreferencedEpochs(ctx)
	close(release)
	if err := <-put; err != nil {
		t.Fatalf("Put: %v", err)
	}
	if retireErr != nil || purged != 0 {
		t.Fatalf("RetireUnreferencedEpochs = (%d, %v) with a write pending, want (0, nil)", purged, retireErr)
	}
	if got, err := b.Get(ctx, "a/held"); err != nil || string(got) != "value" {
		t.Fatalf("Get = (%q, %v), want the held value", got, err)
	}

	// Stored, the value itself keeps the epoch. Deleted, nothing does.
	wantRetired(t, b, 0)
	if err := b.Delete(ctx, "a/held"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	wantRetired(t, b, 1)
}

// TestRetireUnreferencedEpochs_FailedWriteStays checks that a write the
// backend answered with an error keeps its epoch: it may still be applied.
func TestRetireUnreferencedEpochs_FailedWriteStays(t *testing.T) {
	ctx := context.Background()
	errUnknown := errors.New("connection lost")
	store := &hookedPutBackend{StorageBackend: NewMemoryBackend()}
	b := openRetireTenant(t, store, "a")
	store.setHook(func(key string) error {
		if key == "a/key" {
			return errUnknown
		}
		return nil
	})
	if err := b.Put(ctx, "a/key", []byte("value")); !errors.Is(err, errUnknown) {
		t.Fatalf("Put = %v, want %v", err, errUnknown)
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.Unseal(ctx, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	wantRetired(t, b, 0)
}

// TestRetireUnreferencedEpochs_RetriesFailedPurge fails the write of the
// shortened root key once. The epoch must still be there to retire next time.
func TestRetireUnreferencedEpochs_RetriesFailedPurge(t *testing.T) {
	errDisk := errors.New("disk full")
	store := &hookedPutBackend{StorageBackend: NewMemoryBackend()}
	b := reopenRetireTenant(t, openRetireTenant(t, store, "a"), store, "a")

	var failed atomic.Bool
	store.setHook(func(key string) error {
		if key == "tenant/a/root-key" && failed.CompareAndSwap(false, true) {
			return errDisk
		}
		return nil
	})
	if purged, err := b.RetireUnreferencedEpochs(context.Background()); purged != 0 || !errors.Is(err, errDisk) {
		t.Fatalf("RetireUnreferencedEpochs = (%d, %v), want (0, %v)", purged, err, errDisk)
	}
	wantRetired(t, b, 1)
	wantRetired(t, b, 0)
}

// TestRetireUnreferencedEpochs_WithoutRestart rotates a barrier that is never
// restarted. Once a value is rewritten, the epoch it left can go.
func TestRetireUnreferencedEpochs_WithoutRestart(t *testing.T) {
	ctx := context.Background()
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	for _, value := range []string{"one", "two", "three"} {
		if err := b.Put(ctx, "a/key", []byte(value)); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if value != "one" {
			wantRetired(t, b, 1)
		}
		rotateEpoch(t, b)
		wantRetired(t, b, 0)
		if got, err := b.Get(ctx, "a/key"); err != nil || string(got) != value {
			t.Fatalf("Get = (%q, %v), want %q", got, err, value)
		}
	}
}

// TestRetireUnreferencedEpochs_LandsDuringScan has a record that was in flight
// when the retirement began land, and give its pin back, after its place was
// read. The epoch must stay until a scan that starts later.
func TestRetireUnreferencedEpochs_LandsDuringScan(t *testing.T) {
	store := NewMemoryBackend()
	b := openRetireTenant(t, store, "a")
	record, err := b.Encrypt([]byte("record"))
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	b = reopenRetireTenant(t, b, store, "a")
	rotateEpoch(t, b)
	b.EpochBarrier().RegisterInFlightEpoch(1)
	// Epoch 2 holds nothing and goes, so the scan runs.
	wantRetired(t, b, 1, func(context.Context, func(uint64)) error {
		b.EpochBarrier().DeregisterInFlightEpoch(1)
		return nil
	})
	if _, err := b.Decrypt(record); err != nil {
		t.Fatalf("epoch 1 was retired under a record that landed during the scan: %v", err)
	}
	wantRetired(t, b, 0, needsEpochs(1))
	wantRetired(t, b, 1)
}

// TestRetireUnreferencedEpochs_BesideReopened checks that a barrier another
// instance was reopened from retires nothing: it cannot see what the other
// one still writes.
func TestRetireUnreferencedEpochs_BesideReopened(t *testing.T) {
	ctx := context.Background()
	b := openRetireTenant(t, NewMemoryBackend(), "a")
	rotateEpoch(t, b)
	strategy, err := NewSoftwareStrategy(ctx, []byte("pass-a"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	reopened, err := b.ReopenKeyed(ctx, strategy, Credentials{})
	if err != nil {
		t.Fatalf("ReopenKeyed: %v", err)
	}
	wantRetired(t, b, 0)
	wantRetired(t, reopened, 0)
}
