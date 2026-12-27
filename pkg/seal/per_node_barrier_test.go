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
	"bytes"
	"context"
	"crypto/rand"
	"testing"
)

// newSoftwareBarrierWithPass builds an initialized software (passphrase) barrier
// over its own in-memory backend, sealed under the given passphrase. Each call
// generates an independent random root key + HKDF salt — modeling a per-node
// barrier.
func newSoftwareBarrierWithPass(t *testing.T, pass string) *StorageBarrier {
	t.Helper()
	strategy, err := NewSoftwareStrategy(context.Background(), []byte(pass))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	b, err := NewStorageBarrier(testLogger(), NewMemoryBackend(),
		BarrierConfig{RootKeyPath: "node/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(context.Background(), MustCredentials(context.Background(), []byte(pass))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return b
}

// TestPerNodeSaltIsolation_SamePassphraseDistinctDEKs proves the per-node
// foundation: two barriers initialized with the SAME passphrase derive DIFFERENT
// data-encryption keys (each Initialize mints an independent random root key +
// HKDF salt), so one node's at-rest ciphertext is undecryptable by another even
// though the operator-supplied secret is identical. This is what makes the
// per-node model safe without a shared, resident cluster key.
func TestPerNodeSaltIsolation_SamePassphraseDistinctDEKs(t *testing.T) {
	parallelUnderFIPS(t)
	const pass = "shared-operator-passphrase"
	a := newSoftwareBarrierWithPass(t, pass)
	b := newSoftwareBarrierWithPass(t, pass)

	// Master (root) keys are independent per node.
	ak, err := a.GetMasterKey(context.Background())
	if err != nil {
		t.Fatalf("GetMasterKey(a): %v", err)
	}
	bk, err := b.GetMasterKey(context.Background())
	if err != nil {
		t.Fatalf("GetMasterKey(b): %v", err)
	}
	if bytes.Equal(ak, bk) {
		t.Fatal("two barriers with the same passphrase produced identical root keys; expected per-node keys")
	}

	// Node A's ciphertext is NOT decryptable by node B: distinct DEKs.
	pt := []byte("per-node-secret-payload")
	ct, err := a.Encrypt(pt)
	if err != nil {
		t.Fatalf("Encrypt(a): %v", err)
	}
	if _, err := b.Decrypt(ct); err == nil {
		t.Fatal("node B decrypted node A's ciphertext despite distinct per-node DEKs (data-key isolation broken)")
	}
	// Sanity: A can decrypt its own.
	if got, err := a.Decrypt(ct); err != nil || !bytes.Equal(got, pt) {
		t.Fatalf("self-decrypt: got %q err %v, want %q", got, err, pt)
	}
}

// TestShamirOption3_SharedUnsealKeyPerNodeRootKeys proves the Shamir "Option 3"
// cluster property at the seal layer: a SINGLE unseal key U (the secret that is
// Shamir-split to officers — one quorum, one share set) can unwrap a DIFFERENT
// per-node root key on each node, and those per-node root keys yield DISTINCT
// DEKs. Thus one quorum unlocks every replica while each replica keeps its own
// data key — no shared resident encryption key.
func TestShamirOption3_SharedUnsealKeyPerNodeRootKeys(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()

	// Two independent per-node barriers (distinct random root keys + salts).
	a := newSoftwareBarrierWithPass(t, "node-a-pass")
	b := newSoftwareBarrierWithPass(t, "node-b-pass")

	// ONE shared unseal key U — in a cluster this is the secret split via Shamir
	// to the officers (one quorum). Here we model it directly.
	u := make([]byte, unsealKeySize)
	if _, err := rand.Read(u); err != nil {
		t.Fatalf("rand: %v", err)
	}

	// Each node wraps ITS OWN root key under the shared U, bound to the same
	// holder roster, and persists the blob, so resolveDomainKey(U) unwraps
	// that node's own root key.
	roster, err := newCaptureDistributor("h1", "h2", "h3").PrepareRoster(ctx, DomainUnseal, 2, "", nil)
	if err != nil {
		t.Fatalf("PrepareRoster: %v", err)
	}
	wrapUnder := func(bar *StorageBarrier) []byte {
		rk, err := bar.GetMasterKey(context.Background())
		if err != nil {
			t.Fatalf("GetMasterKey: %v", err)
		}
		blob, _, err := bar.wrapRootKey(DomainUnseal, u, rk, roster)
		if err != nil {
			t.Fatalf("wrapRootKey: %v", err)
		}
		if err := bar.base.Put(ctx, bar.wrappedKeyPath(DomainUnseal), blob); err != nil {
			t.Fatalf("persist wrapped blob: %v", err)
		}
		return rk
	}
	rkA := wrapUnder(a)
	rkB := wrapUnder(b)

	// The single U unwraps each node's OWN distinct root key.
	bufA, err := a.resolveDomainKey(ctx, DomainUnseal, u)
	if err != nil {
		t.Fatalf("resolveDomainKey(a): %v", err)
	}
	bufB, err := b.resolveDomainKey(ctx, DomainUnseal, u)
	if err != nil {
		t.Fatalf("resolveDomainKey(b): %v", err)
	}
	gotA, gotB := protectedBytes(t, bufA), protectedBytes(t, bufB)
	if !bytes.Equal(gotA, rkA) || !bytes.Equal(gotB, rkB) {
		t.Fatal("shared U did not unwrap each node's own root key")
	}
	if bytes.Equal(rkA, rkB) {
		t.Fatal("per-node root keys are identical; Option 3 must keep them distinct")
	}

	// Distinct root keys ⇒ distinct DEKs: A's ciphertext is undecryptable by B,
	// even though both are unlocked by the same quorum secret U.
	ct, err := a.Encrypt([]byte("tenant-replica-A-data"))
	if err != nil {
		t.Fatalf("Encrypt(a): %v", err)
	}
	if _, err := b.Decrypt(ct); err == nil {
		t.Fatal("replica B decrypted replica A's data under a shared quorum; per-node DEK isolation broken")
	}
}
