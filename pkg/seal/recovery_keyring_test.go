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
	"maps"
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

// TestRecoveryKeyring_ReplaceInstallsOverAStaleSealedRecord: a carried
// keyring replaces a sealed barrier's stale record and a recovery quorum of
// the carried holders opens it to the source's data. It is refused while the
// barrier is unsealed, and a malformed keyring leaves the stale record.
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

	dst := keyringSourceWithKeys(t)
	before := keyRecords(t, dst)
	if err := dst.ReplaceRecoveryKeyring(ctx, blob); !errors.Is(err, ErrRecoveryKeyringReplaceUnsealed) {
		t.Fatalf("replace on an unsealed barrier = %v, want ErrRecoveryKeyringReplaceUnsealed", err)
	}
	assertKeyRecords(t, "unsealed", dst, before)
	if err := dst.Seal(); err != nil {
		t.Fatal(err)
	}
	for name, bad := range map[string]string{
		"nil":         "",
		"non-keyring": `{"version":1}`,
		"bad keyring": `{"version":1,"sealed":{"epoch":0},"recovery":{}}`,
	} {
		if err := dst.ReplaceRecoveryKeyring(ctx, []byte(bad)); !errors.Is(err, ErrRecoveryKeyringInvalid) {
			t.Fatalf("%s: replace = %v, want ErrRecoveryKeyringInvalid", name, err)
		}
		assertKeyRecords(t, name, dst, before)
	}

	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("ReplaceRecoveryKeyring: %v", err)
	}
	if !dst.IsSealed() {
		t.Fatal("a replaced keyring left the barrier unsealed")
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

// guardedBatchCall is one guarded batch a backend was asked to apply.
type guardedBatchCall struct {
	guards []kvstore.Guard
	writes []kvstore.KV
}

// putFailingBackend refuses every single-key write and delete, while its
// guarded batch still applies. calls records each batch.
type putFailingBackend struct {
	StorageBackend
	batch guardedBatchBackend
	calls *[]guardedBatchCall
}

var errPutRefused = errors.New("single-key write refused")

func (p putFailingBackend) Put(context.Context, string, []byte) error { return errPutRefused }

func (p putFailingBackend) PutIfAbsent(context.Context, string, []byte) (bool, error) {
	return false, errPutRefused
}

func (p putFailingBackend) Delete(context.Context, string) error { return errPutRefused }

func (p putFailingBackend) HasGuardedBatch() bool { return true }

func (p putFailingBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	*p.calls = append(*p.calls, guardedBatchCall{guards: guards, writes: writes})
	return p.batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

// A replacement never passes through a state without the barrier's key
// records: both guards, the three puts and the two deletes are in the one
// guarded batch, and there is no other write.
func TestRecoveryKeyring_ReplaceNeverLeavesTheBarrierWithoutItsRecords(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	record, recovery, _, err := parseRecoveryKeyring(blob)
	if err != nil {
		t.Fatal(err)
	}
	dst := staleSealedBarrier(t)
	real := dst.base
	batch, ok := real.(guardedBatchBackend)
	if !ok {
		t.Fatal("test precondition: the fixture's backend applies guarded batches")
	}
	old := keyRecords(t, dst)
	var calls []guardedBatchCall
	dst.base = putFailingBackend{StorageBackend: real, batch: batch, calls: &calls}
	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("ReplaceRecoveryKeyring without single-key writes: %v", err)
	}
	got := keyRecords(t, dst)
	if got[dst.config.RootKeyPath] != string(record) || got[dst.wrappedKeyPath(DomainRecovery)] != string(recovery) {
		t.Fatalf("stored records are not the keyring's: %v", got)
	}
	if got[dst.metadataPath()] == old[dst.metadataPath()] {
		t.Fatal("the replaced root key's metadata was kept")
	}

	if len(calls) != 1 {
		t.Fatalf("the replacement used %d guarded batches, want exactly 1", len(calls))
	}
	rootPath, recoveryPath := dst.config.RootKeyPath, dst.wrappedKeyPath(DomainRecovery)
	guards := make(map[string]string)
	for _, g := range calls[0].guards {
		guards[g.Key] = string(g.Value)
	}
	if want := map[string]string{rootPath: old[rootPath], recoveryPath: old[recoveryPath]}; !maps.Equal(guards, want) {
		t.Fatalf("batch guards = %v, want %v", guards, want)
	}
	deletes := make(map[string]bool)
	for _, w := range calls[0].writes {
		deletes[w.Key] = w.Delete
	}
	if want := map[string]bool{
		rootPath:                          false,
		recoveryPath:                      false,
		dst.metadataPath():                false,
		dst.wrappedKeyPath(DomainUnseal):  true,
		dst.recoveryDeletionPendingPath(): true,
		dst.bootstrapRecordPath():         true,
		dst.bootstrapRecordPendingPath():  true,
	}; len(calls[0].writes) != len(want) || !maps.Equal(deletes, want) {
		t.Fatalf("batch writes (true is a delete) = %v, want %v", deletes, want)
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
