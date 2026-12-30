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

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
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
		"no-recovery": []byte(`{"version":1,"sealed":` + string(raw) + `,"recovery":{"version":1}}`),
	} {
		dst := newKeyringDestination(t)
		if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, ErrRecoveryKeyringInvalid) {
			t.Fatalf("%s: import = %v, want ErrRecoveryKeyringInvalid", name, err)
		}
		assertNothingImported(t, name, dst)
	}
}

// TestRecoveryKeyring_ReplaceInstallsOverAStaleSealedRecord covers the raft
// boot restore's path: a carried keyring replaces a sealed barrier's stale
// record, is refused while the barrier is unsealed, and a keyring the import
// refuses puts the stale record back untouched.
func TestRecoveryKeyring_ReplaceInstallsOverAStaleSealedRecord(t *testing.T) {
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

	// The stale record: a barrier initialised under another root key, with
	// its own recovery record, as the pool kept it.
	stale := newRecoveryKeyringSource(t)
	if _, err := stale.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	dst := stale.b
	paths := []string{dst.config.RootKeyPath, dst.wrappedKeyPath(DomainRecovery)}
	before := make(map[string][]byte, len(paths))
	for _, p := range paths {
		v, err := dst.base.Get(ctx, p)
		if err != nil {
			t.Fatalf("stale record %s: %v", p, err)
		}
		before[p] = v
	}

	if err := dst.ReplaceRecoveryKeyring(ctx, blob); !errors.Is(err, ErrRecoveryKeyringReplaceUnsealed) {
		t.Fatalf("replace on an unsealed barrier = %v, want ErrRecoveryKeyringReplaceUnsealed", err)
	}
	if err := dst.Seal(); err != nil {
		t.Fatal(err)
	}

	assertStale := func(what string) {
		t.Helper()
		for _, p := range paths {
			v, err := dst.base.Get(ctx, p)
			if err != nil || !bytes.Equal(v, before[p]) {
				t.Fatalf("%s: record %s changed (err %v)", what, p, err)
			}
		}
	}
	if err := dst.ReplaceRecoveryKeyring(ctx, []byte(`{"version":1}`)); !errors.Is(err, ErrRecoveryKeyringInvalid) {
		t.Fatalf("replace with a non-keyring = %v, want ErrRecoveryKeyringInvalid", err)
	}
	assertStale("non-keyring")
	bad := []byte(`{"version":1,"sealed":{"epoch":0},"recovery":{}}`)
	if !IsRecoveryKeyring(bad) {
		t.Fatal("test keyring must pass IsRecoveryKeyring to reach the import")
	}
	if err := dst.ReplaceRecoveryKeyring(ctx, bad); !errors.Is(err, ErrRecoveryKeyringInvalid) {
		t.Fatalf("replace with a bad keyring = %v, want ErrRecoveryKeyringInvalid", err)
	}
	assertStale("bad keyring")

	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("ReplaceRecoveryKeyring: %v", err)
	}
	if !dst.IsSealed() {
		t.Fatal("a replaced keyring left the barrier unsealed")
	}
	if v, err := dst.base.Get(ctx, dst.config.RootKeyPath); err != nil || bytes.Equal(v, before[dst.config.RootKeyPath]) {
		t.Fatalf("the stale root-key record was not replaced (err %v)", err)
	}

	rf := &holderFixture{t: t, b: dst, dist: src.dist, verifier: src.verifier}
	dst.SetHolderVerifier(src.verifier)
	if o := rf.quorum(DomainRecovery, OpRecover, "r1", "r2"); !o.Complete {
		t.Fatalf("recovery incomplete: %+v", o)
	}
	if dst.IsSealed() {
		t.Fatal("the recovery quorum did not unseal the replaced barrier")
	}
	pt, err := dst.Decrypt(ct)
	if err != nil || string(pt) != "tenant row" {
		t.Fatalf("Decrypt after recovery = %q, %v", pt, err)
	}
}

// putFailingBackend refuses every single-key write while its guarded batch
// still applies: a storage failure at the point the old replace re-wrote
// the records one at a time.
type putFailingBackend struct {
	StorageBackend
	batch guardedBatchBackend
}

var errPutRefused = errors.New("put refused")

func (p putFailingBackend) Put(context.Context, string, []byte) error { return errPutRefused }

func (p putFailingBackend) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, errPutRefused
}

func (p putFailingBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return p.batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

// A replacement never passes through a state without the barrier's key
// records: a write failure leaves a complete set, the old or the new.
func TestRecoveryKeyring_ReplaceNeverLeavesTheBarrierWithoutItsRecords(t *testing.T) {
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	if _, err := src.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	blob, err := src.b.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	stale := newRecoveryKeyringSource(t)
	if _, err := stale.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	dst := stale.b
	if err := dst.Seal(); err != nil {
		t.Fatal(err)
	}
	batch, ok := dst.base.(guardedBatchBackend)
	if !ok {
		t.Fatal("test precondition: the fixture's backend applies guarded batches")
	}
	dst.base = putFailingBackend{StorageBackend: dst.base, batch: batch}
	_ = dst.ReplaceRecoveryKeyring(ctx, blob)
	for _, p := range []string{dst.config.RootKeyPath, dst.wrappedKeyPath(DomainRecovery)} {
		if exists, err := dst.base.Exists(ctx, p); err != nil || !exists {
			t.Fatalf("record %s after a failed write: exists=%v, %v", p, exists, err)
		}
	}
}
