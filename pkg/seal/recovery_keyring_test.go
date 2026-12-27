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
	"encoding/json"
	"errors"
	"testing"
)

// newRecoveryKeyringSource initializes a software-strategy barrier (the
// stand-in for a node-sealed, system-managed tenant barrier) with holders
// r1..r3 wired for the recovery domain.
func newRecoveryKeyringSource(t *testing.T) *holderFixture {
	t.Helper()
	b, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), BarrierConfig{RootKeyPath: "tenant/root-key"}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatal(err)
	}
	f := &holderFixture{t: t, b: b, dist: newCaptureDistributor(), verifier: newTestVerifier()}
	f.dist.setHolders(DomainRecovery, "r1", "r2", "r3")
	b.SetCeremonyDistributor(f.dist)
	b.SetHolderVerifier(f.verifier)
	if err := b.Initialize(context.Background(), MustCredentials(context.Background(), []byte("node-password"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	return f
}

// TestRecoveryKeyring_RecoverySharesOpenTheCarriedKeyring: a fresh barrier
// that imports the recovery keyring stays sealed, the node's strategy
// cannot unseal it, and a recovery quorum of the holders' shares opens it
// to the data the source wrote. The blob carries no strategy wrap.
func TestRecoveryKeyring_RecoverySharesOpenTheCarriedKeyring(t *testing.T) {
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	if _, err := src.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	ct, err := src.b.Encrypt([]byte("tenant row"))
	if err != nil {
		t.Fatal(err)
	}
	blob, err := src.b.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	if !IsRecoveryKeyring(blob) {
		t.Fatal("IsRecoveryKeyring = false on an exported keyring")
	}
	raw, err := src.b.ExportSealedBlob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if IsRecoveryKeyring(raw) {
		t.Fatal("IsRecoveryKeyring = true on a sealed root-key blob")
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(raw, &sealed); err != nil || len(sealed.Ciphertext) == 0 {
		t.Fatalf("source sealed record: ciphertext of %d bytes, %v", len(sealed.Ciphertext), err)
	}
	enc, err := json.Marshal(sealed.Ciphertext)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, enc) {
		t.Fatal("test precondition: the sealed blob holds the encoded wrap")
	}
	if bytes.Contains(blob, enc) {
		t.Fatal("the recovery keyring carries the strategy's wrap of the root key")
	}

	dst := newKeyringDestination(t)
	dst.SetHolderVerifier(src.verifier)
	if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("ImportRecoveryKeyring: %v", err)
	}
	if !dst.IsSealed() {
		t.Fatal("an imported recovery keyring left the barrier unsealed")
	}
	if at, err := dst.loadInitializedAt(ctx); err != nil || at.IsZero() {
		t.Fatalf("persisted initialization time after the import = %v, %v", at, err)
	}
	if err := dst.Unseal(ctx, MustCredentials(ctx, []byte("node-password"))); err == nil {
		t.Fatal("the node's strategy unsealed a recovery keyring")
	}
	if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("second import = %v, want ErrAlreadyInitialized", err)
	}

	rf := &holderFixture{t: t, b: dst, dist: src.dist, verifier: src.verifier}
	if o := rf.quorum(DomainRecovery, OpRecover, "r1", "r3"); !o.Complete {
		t.Fatalf("recovery incomplete: %+v", o)
	}
	if dst.IsSealed() {
		t.Fatal("the recovery quorum did not unseal the imported barrier")
	}
	pt, err := dst.Decrypt(ct)
	if err != nil || string(pt) != "tenant row" {
		t.Fatalf("Decrypt after recovery = %q, %v", pt, err)
	}
}

// TestRecoveryKeyring_WithoutRecoveryKeysNothingIsExported: a barrier with
// no recovery keys has no recovery keyring.
func TestRecoveryKeyring_WithoutRecoveryKeysNothingIsExported(t *testing.T) {
	src := newRecoveryKeyringSource(t)
	if blob, err := src.b.ExportRecoveryKeyring(context.Background()); !errors.Is(err, ErrHolderRosterMissing) || blob != nil {
		t.Fatalf("ExportRecoveryKeyring without recovery keys = %d bytes, %v", len(blob), err)
	}
}

// TestRecoveryKeyring_ImportRefusesMalformedBlobs: a malformed keyring, or
// a sealed root-key blob, persists nothing.
func TestRecoveryKeyring_ImportRefusesMalformedBlobs(t *testing.T) {
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	raw, err := src.b.ExportSealedBlob(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for name, blob := range map[string][]byte{
		"garbage":     []byte("{"),
		"sealed-blob": raw,
		"no-recovery": []byte(`{"version":1,"root_key_path":"tenant/root-key","sealed":` + string(raw) + `,"recovery":{"version":1}}`),
	} {
		dst := newKeyringDestination(t)
		if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, ErrRecoveryKeyringInvalid) {
			t.Fatalf("%s: import = %v, want ErrRecoveryKeyringInvalid", name, err)
		}
		assertNothingImported(t, name, dst)
	}
}
