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
	"time"
)

// withRecoveryHolders wires a capture distributor and a test verifier with
// three recovery holders onto b and returns the distributor.
func withRecoveryHolders(b *StorageBarrier) *captureDistributor {
	dist := newCaptureDistributor()
	b.SetCeremonyDistributor(dist)
	b.SetHolderVerifier(newTestVerifier())
	dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	return dist
}

// TestGenerateRecoveryKeys_RefusedAfterAdoption pins that a barrier whose
// root key a migration target adopted makes no recovery keys: it still holds
// the pre-migration key, which the canonical blob no longer names.
func TestGenerateRecoveryKeys_RefusedAfterAdoption(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	src, _ := newNoneBarrier(t)
	withRecoveryHolders(src)
	sib, err := src.MintKeyedSibling(ctx, ".migrating", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("MintKeyedSibling: %v", err)
	}
	defer func() { _ = sib.Close() }()
	if err := src.AdoptMigratedRootKey(ctx, sib); err != nil {
		t.Fatalf("AdoptMigratedRootKey: %v", err)
	}
	if _, err := src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled); !errors.Is(err, ErrRootKeyAdopted) {
		t.Fatalf("GenerateRecoveryKeys after the adoption = %v, want ErrRootKeyAdopted", err)
	}
	if has, err := src.HasRecoveryKeys(ctx); err != nil || has {
		t.Fatalf("HasRecoveryKeys = %v, %v; want false", has, err)
	}
}

// TestAdoptMigratedRootKey_EarlierReopenAfterAnotherAdoptionIsRefused drives
// the stale-reopen sequence: a target reopened over the source holds the
// source's key K1; the source then adopts a minted key K2 and recovery keys
// are generated over K2 by the barrier now serving it. Adopting the early
// reopen would put K1 back over that barrier: it is refused, and the
// recovery keys over K2 stay.
func TestAdoptMigratedRootKey_EarlierReopenAfterAnotherAdoptionIsRefused(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	src, creds, _ := newUnsealedTestBarrier(t)
	if err := src.Unseal(ctx, creds); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	early, err := src.ReopenKeyed(ctx, testSoftwareStrategy(t), creds)
	if err != nil {
		t.Fatalf("ReopenKeyed: %v", err)
	}
	defer func() { _ = early.Close() }()
	if !src.rootKeyUnchangedBy(early) {
		t.Fatal("a reopen made before any adoption does not count as the source's own key")
	}

	sib, err := src.MintKeyedSibling(ctx, ".migrating", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("MintKeyedSibling: %v", err)
	}
	defer func() { _ = sib.Close() }()
	if err := src.AdoptMigratedRootKey(ctx, sib); err != nil {
		t.Fatalf("AdoptMigratedRootKey(minted): %v", err)
	}
	migrated, err := src.ReopenKeyed(ctx, NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("ReopenKeyed(migrated): %v", err)
	}
	defer func() { _ = migrated.Close() }()
	withRecoveryHolders(migrated)
	if _, err := migrated.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled); err != nil {
		t.Fatalf("GenerateRecoveryKeys over the migrated key: %v", err)
	}

	if src.rootKeyUnchangedBy(early) {
		t.Fatal("a reopen made before an adoption still counts as the source's own key after it")
	}
	if err := src.AdoptMigratedRootKey(ctx, early); !errors.Is(err, ErrRootKeyAdopted) {
		t.Fatalf("AdoptMigratedRootKey(early reopen) = %v, want ErrRootKeyAdopted", err)
	}
	if has, err := migrated.HasRecoveryKeys(ctx); err != nil || !has {
		t.Fatalf("HasRecoveryKeys over the migrated key after the refused adoption = %v, %v; want true", has, err)
	}
}

// TestAdoptMigratedRootKey_PersisterAdoptionAlongsideRecoveryGeneration runs
// a recovery-key generation while an adoption runs inside a source
// rotation's persister, which holds the source's EpochBarrier lock. Neither
// may wait on the other: the generation reads the root key before it takes
// the recovery slot the adoption waits for. Whichever finishes first, no
// recovery keys over the pre-migration key survive the adoption.
func TestAdoptMigratedRootKey_PersisterAdoptionAlongsideRecoveryGeneration(t *testing.T) {
	ctx := t.Context()
	src, sib := newAdoptingPassphraseMigration(t)
	withRecoveryHolders(src)

	genErr := make(chan error, 1)
	var adoptErr error
	*src.rootKeyPersisting = func() {
		*src.rootKeyPersisting = nil
		go func() {
			_, err := src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
			genErr <- err
		}()
		// This sleep stays: it gives the generation time to reach the root-key
		// read, where it waits for the lock this persister holds, and nothing
		// signals that it is waiting there. A generation that took the recovery
		// slot first would hold it by then, and the adoption below would
		// deadlock.
		time.Sleep(100 * time.Millisecond)
		adoptErr = src.AdoptMigratedRootKey(ctx, sib)
	}

	rotated := make(chan struct{})
	go func() {
		defer close(rotated)
		_, _ = src.barrier.Rotate(ctx)
	}()
	select {
	case <-rotated:
	case <-time.After(10 * time.Second):
		t.Fatal("the persister-driven adoption and the recovery generation deadlocked")
	}
	if adoptErr != nil {
		t.Fatalf("AdoptMigratedRootKey inside the persister: %v", adoptErr)
	}
	select {
	case err := <-genErr:
		if err != nil && !errors.Is(err, ErrRootKeyAdopted) {
			t.Fatalf("GenerateRecoveryKeys = %v, want success before the adoption or ErrRootKeyAdopted after it", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("GenerateRecoveryKeys never returned")
	}
	if has, err := src.HasRecoveryKeys(ctx); err != nil || has {
		t.Fatalf("HasRecoveryKeys after the adoption = %v, %v; want false", has, err)
	}
	requireAdoptedAndReopens(t, src)
}
