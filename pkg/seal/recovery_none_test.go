// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package seal

import (
	"context"
	"testing"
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
	if res.Threshold != 2 || res.TotalShares != 3 {
		t.Fatalf("recovery result = %+v", res)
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
