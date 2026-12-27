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
	"testing"
	"time"
)

// TestGenerateRecoveryKeys_NoEncryptionBarrierRecovers pins recovery over a
// barrier in no-encryption mode, which holds no root key: generation wraps a
// key the recovery quorum can reconstruct, and a recover by a threshold of
// the recovery holders unseals the sealed barrier with its data readable.
func TestGenerateRecoveryKeys_NoEncryptionBarrierRecovers(t *testing.T) {
	ctx := context.Background()
	b, _ := newNoneBarrier(t)
	f := &holderFixture{t: t, b: b, dist: newCaptureDistributor(), verifier: newTestVerifier()}
	b.SetCeremonyDistributor(f.dist)
	b.SetHolderVerifier(f.verifier)
	f.dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	if err := b.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	res, err := b.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled)
	if err != nil {
		t.Fatalf("GenerateRecoveryKeys on a no-encryption barrier: %v", err)
	}
	if res.Threshold != 2 || res.TotalShares != 3 || !res.NoEncryption {
		t.Fatalf("recovery result = %+v; want 2 of 3 marked NoEncryption", res)
	}

	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	if o := f.quorum(DomainRecovery, OpRecover, "r1", "r3"); !o.Complete {
		t.Fatalf("recovery incomplete: %+v", o)
	}
	if b.IsSealed() {
		t.Fatal("recovery quorum did not unseal the no-encryption barrier")
	}
	got, err := b.Get(ctx, "k")
	if err != nil || string(got) != "v" {
		t.Fatalf("Get after recovery = %q, %v; want \"v\"", got, err)
	}
}

// TestAdoptMigratedRootKey_DeletesRecoveryKeys pins what an encryption
// migration does to recovery keys generated while the barrier was
// unencrypted: they wrap a key the migrated barrier never holds, so the
// adoption deletes them, HasRecoveryKeys answers false, and recovery keys
// generated again on the encrypted barrier wrap its root key and recover it.
func TestAdoptMigratedRootKey_DeletesRecoveryKeys(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	src, _ := newNoneBarrier(t)
	dist := newCaptureDistributor()
	verifier := newTestVerifier()
	src.SetCeremonyDistributor(dist)
	src.SetHolderVerifier(verifier)
	dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	if _, err := src.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled); err != nil {
		t.Fatalf("GenerateRecoveryKeys on the no-encryption barrier: %v", err)
	}

	sib, err := src.MintKeyedSibling(ctx, ".migrating", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("MintKeyedSibling: %v", err)
	}
	defer func() { _ = sib.Close() }()
	if err := src.AdoptMigratedRootKey(ctx, sib); err != nil {
		t.Fatalf("AdoptMigratedRootKey: %v", err)
	}
	if has, err := src.HasRecoveryKeys(ctx); err != nil || has {
		t.Fatalf("HasRecoveryKeys after the migration = %v, %v; want false", has, err)
	}

	keyed, err := src.ReopenKeyed(ctx, NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("ReopenKeyed: %v", err)
	}
	defer func() { _ = keyed.Close() }()
	keyed.SetCeremonyDistributor(dist)
	keyed.SetHolderVerifier(verifier)
	if _, err := keyed.GenerateRecoveryKeys(ctx, 2, FactorPolicyAnyEnrolled); err != nil {
		t.Fatalf("GenerateRecoveryKeys on the migrated barrier: %v", err)
	}
	if err := keyed.Seal(); err != nil {
		t.Fatal(err)
	}
	f := &holderFixture{t: t, b: keyed, dist: dist, verifier: verifier}
	if o := f.quorum(DomainRecovery, OpRecover, "r1", "r2"); !o.Complete {
		t.Fatalf("recovery on the migrated barrier incomplete: %+v", o)
	}
	if keyed.IsSealed() {
		t.Fatal("recovery keys generated after the migration did not unseal the encrypted barrier")
	}
}

// TestAdoptMigratedRootKey_WaitsForRecoveryGeneration pins the ordering of a
// recovery-key generation against the migration that deletes recovery keys:
// the adoption waits for the recovery domain's redistribution slot, so a
// generation in progress finishes (and its keys are then deleted) before the
// new root key is put in force.
func TestAdoptMigratedRootKey_WaitsForRecoveryGeneration(t *testing.T) {
	ctx := context.Background()
	src, _ := newNoneBarrier(t)
	sib, err := src.MintKeyedSibling(ctx, ".migrating", NewDeferredSoftwareStrategy(), MustCredentials(ctx, []byte("pw")))
	if err != nil {
		t.Fatalf("MintKeyedSibling: %v", err)
	}
	defer func() { _ = sib.Close() }()

	release, err := src.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- src.AdoptMigratedRootKey(ctx, sib) }()
	select {
	case err := <-done:
		release()
		t.Fatalf("AdoptMigratedRootKey returned %v while a recovery generation held the slot", err)
	case <-time.After(100 * time.Millisecond):
	}
	if got := mustStatus(t, src).Strategy; got != StrategyNone {
		release()
		t.Fatalf("strategy = %q while the adoption waits, want none", got)
	}
	release()
	if err := <-done; err != nil {
		t.Fatalf("AdoptMigratedRootKey after the slot is free: %v", err)
	}
	if got := mustStatus(t, src).Strategy; got != StrategyPassphrase {
		t.Fatalf("strategy after the adoption = %q, want passphrase", got)
	}
}
