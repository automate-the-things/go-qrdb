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
