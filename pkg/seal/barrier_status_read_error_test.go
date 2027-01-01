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
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// mustStatus returns b's status, failing the test when it cannot be read.
func mustStatus(t testing.TB, b interface {
	Status() (*BarrierStatus, error)
}) *BarrierStatus {
	t.Helper()
	status, err := b.Status()
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	return status
}

// initializedStore returns a store an initialized barrier left behind, and
// the time that barrier recorded.
func initializedStore(t *testing.T) (*MemoryBackend, time.Time) {
	t.Helper()
	base := NewMemoryBackend()
	b := markerTestBarrier(t, base)
	if err := b.Initialize(context.Background(), Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	at := mustStatus(t, b).InitializedAt
	if at.IsZero() {
		t.Fatal("an initialized barrier reports no initialization time")
	}
	return base, at
}

// assertInitializedNoTime: b is initialized, and the time is not known.
func assertInitializedNoTime(t *testing.T, b *StorageBarrier, sealed bool) {
	t.Helper()
	status := mustStatus(t, b)
	if status.Sealed != sealed || status.Strategy != StrategyPassphrase || !status.InitializedAt.IsZero() {
		t.Fatalf("status = %+v, want sealed=%v, strategy passphrase and no time", status, sealed)
	}
	if got, err := b.Initialized(context.Background()); err != nil || !got {
		t.Fatalf("Initialized = (%v, %v), want (true, nil)", got, err)
	}
	if got, known := b.InitializedCached(); !got || !known {
		t.Fatalf("InitializedCached = (%v, %v), want (true, true)", got, known)
	}
}

// TestStatus_NewBarrierOverInitializedStore: a restarted barrier reports it is
// sealed and when it was initialized, or the error that keeps it from reading
// so -- never that it was not initialized.
func TestStatus_NewBarrierOverInitializedStore(t *testing.T) {
	ctx := context.Background()
	put := func(suffix, value string) func(*testing.T, *MemoryBackend) StorageBackend {
		return func(t *testing.T, base *MemoryBackend) StorageBackend {
			t.Helper()
			if err := base.Put(ctx, "root-key"+suffix, []byte(value)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			return base
		}
	}
	failRead := func(suffix string) func(*testing.T, *MemoryBackend) StorageBackend {
		return func(_ *testing.T, base *MemoryBackend) StorageBackend {
			return &markerReadFailBackend{StorageBackend: base, suffix: "root-key" + suffix}
		}
	}
	isErr := func(want error) func(error) bool {
		return func(err error) bool { return errors.Is(err, want) }
	}
	isSyntax := func(err error) bool {
		var syntax *json.SyntaxError
		return errors.As(err, &syntax)
	}

	base, at := initializedStore(t)
	status := mustStatus(t, markerTestBarrier(t, base))
	if !status.Sealed || status.Strategy != StrategyPassphrase || !status.InitializedAt.Equal(at) {
		t.Fatalf("status = %+v, want sealed, strategy passphrase, initialized at %v", status, at)
	}

	cases := map[string]struct {
		store func(*testing.T, *MemoryBackend) StorageBackend
		want  func(error) bool
	}{
		"metadata read fails":            {failRead(metadataPathSuffix), isErr(errMarkerRead)},
		"root key read fails":            {failRead(""), isErr(errMarkerRead)},
		"metadata does not parse":        {put(metadataPathSuffix, "not-json"), isSyntax},
		"root key does not parse":        {put("", "not-json"), isErr(ErrCorruptRootKey)},
		"root key names no strategy":     {put("", "{}"), isErr(ErrCorruptRootKey)},
		"root key record holds no bytes": {put("", ""), isErr(ErrCorruptRootKey)},
		"root key field of a wrong type": {put("", `{"strategy":"passphrase","epoch":"one"}`), isErr(ErrCorruptRootKey)},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			base, _ := initializedStore(t)
			b := markerTestBarrier(t, tc.store(t, base))
			// Asked twice: a half-read record is not remembered as an answer.
			for range 2 {
				if status, err := b.Status(); !tc.want(err) || status != nil {
					t.Fatalf("Status = (%+v, %v), want no status and the read's error", status, err)
				}
				if got, err := b.Initialized(ctx); !tc.want(err) || got {
					t.Fatalf("Initialized = (%v, %v), want the read's error", got, err)
				}
				if got, known := b.InitializedCached(); got || known {
					t.Fatalf("InitializedCached = (%v, %v), want (false, false)", got, known)
				}
			}
		})
	}
}

// TestStatus_RootKeyWithoutMetadata: a sealed root key with no metadata beside
// it is an initialized barrier whose time is not known. It is not initialized
// again, and the unseal records a time that later reads keep.
func TestStatus_RootKeyWithoutMetadata(t *testing.T) {
	ctx := context.Background()
	base, _ := initializedStore(t)
	if err := base.Delete(ctx, "root-key"+metadataPathSuffix); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	b := markerTestBarrier(t, base)
	assertInitializedNoTime(t, b, true)
	if err := b.Initialize(ctx, Credentials{}); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("Initialize = %v, want ErrAlreadyInitialized", err)
	}
	if err := b.Unseal(ctx, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	at := mustStatus(t, b).InitializedAt
	if at.IsZero() {
		t.Fatal("the unseal recorded no time")
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	for name, sealed := range map[string]*StorageBarrier{"same process": b, "after a restart": markerTestBarrier(t, base)} {
		if got := mustStatus(t, sealed).InitializedAt; !got.Equal(at) {
			t.Errorf("%s: InitializedAt = %v, want %v", name, got, at)
		}
	}
}

// TestStatus_UnsealedOverUnreadableMetadata: an unseal does not need the
// metadata, but the status of the barrier it opened still reports that it
// cannot be read, and the original time once it can.
func TestStatus_UnsealedOverUnreadableMetadata(t *testing.T) {
	ctx := context.Background()
	base, at := initializedStore(t)
	failing := &markerReadFailBackend{StorageBackend: base, suffix: metadataPathSuffix}
	b := markerTestBarrier(t, failing)
	if err := b.Unseal(ctx, Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if status, err := b.Status(); !errors.Is(err, errMarkerRead) {
		t.Fatalf("Status = (%+v, %v), want the read failure", status, err)
	}
	failing.suffix = "no such key"
	if got := mustStatus(t, b).InitializedAt; !got.Equal(at) {
		t.Fatalf("InitializedAt = %v, want the original %v", got, at)
	}
}

// TestInitializedCached_ForgetsAReadBeforeAnAmbiguousInit: a store that kept
// the root key and still reported an error leaves an initialized barrier, so
// an earlier "not initialized" read no longer answers for it.
func TestInitializedCached_ForgetsAReadBeforeAnAmbiguousInit(t *testing.T) {
	ctx := context.Background()
	b := newInitRetryBarrier(t, &failOnceBackend{StorageBackend: NewMemoryBackend(), key: initRetryRootKey, keep: true},
		NewDeferredSoftwareStrategy())
	if got := mustStatus(t, b); got.Strategy != "" || !got.InitializedAt.IsZero() {
		t.Fatalf("status before initialization = %+v, want uninitialized", got)
	}
	assertInitWriteFailed(t, b)
	if got, known := b.InitializedCached(); known {
		t.Fatalf("InitializedCached = (%v, %v), want unknown", got, known)
	}
	if got, err := b.Initialized(ctx); err != nil || !got {
		t.Fatalf("Initialized = (%v, %v), want (true, nil)", got, err)
	}
}

// TestTenantStatus_UnreadableRecord: the registry and the seal store return
// the barrier's read error, and sealing the tenants does not depend on it.
func TestTenantStatus_UnreadableRecord(t *testing.T) {
	base, _ := initializedStore(t)
	b := markerTestBarrier(t, &markerReadFailBackend{StorageBackend: base, suffix: metadataPathSuffix})
	if err := b.Unseal(context.Background(), Credentials{}); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	r := &BarrierRegistry{nodeSealed: map[string]error{}}
	r.tenants.Store("acme", &TenantBarrier{tenantID: "acme", barrier: b})
	if status, err := r.TenantStatus("acme"); !errors.Is(err, errMarkerRead) || status != nil {
		t.Fatalf("TenantStatus = (%+v, %v), want the read failure", status, err)
	}
	store := &SealStore{barrier: b}
	var storeErr *SealStoreError
	if _, err := store.Status(context.Background()); !errors.As(err, &storeErr) || !errors.Is(err, errMarkerRead) {
		t.Fatalf("SealStore.Status = %v, want a SealStoreError wrapping the read failure", err)
	}
	if err := r.SealTenants(); err != nil {
		t.Fatalf("SealTenants: %v", err)
	}
	if !b.IsSealed() {
		t.Fatal("the tenant barrier stayed unsealed")
	}
}
