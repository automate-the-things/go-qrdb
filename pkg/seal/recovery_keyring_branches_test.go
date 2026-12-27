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
	"maps"
	"sync"
	"testing"
	"time"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

var (
	errKeyringGet   = errors.New("get refused")
	errKeyringBatch = errors.New("guarded batch refused")
)

// keyringFaultBackend fails the one backend step of a recovery keyring
// export or import its fields name, and otherwise passes through to the
// barrier's real backend.
type keyringFaultBackend struct {
	StorageBackend

	getErrKey  string // Get of this key fails
	batchErr   error  // the guarded batch fails
	notSwapped bool   // the guarded batch reports a guard that does not hold
}

func (k keyringFaultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if k.getErrKey != "" && key == k.getErrKey {
		return nil, errKeyringGet
	}
	return k.StorageBackend.Get(ctx, key)
}

func (k keyringFaultBackend) PutAllIfAllUnchanged(context.Context, []kvstore.Guard, []kvstore.KV) (bool, error) {
	return !k.notSwapped, k.batchErr
}

func (k keyringFaultBackend) HasGuardedBatch() bool { return true }

// keyringSourceWithKeys returns an unsealed source barrier with recovery keys.
func keyringSourceWithKeys(t *testing.T) *StorageBarrier {
	t.Helper()
	src := newRecoveryKeyringSource(t)
	if _, err := src.b.GenerateRecoveryKeys(context.Background(), 2, ""); err != nil {
		t.Fatal(err)
	}
	return src.b
}

// exportedRecoveryKeyring returns a valid recovery keyring exported from a
// fresh source barrier with recovery keys.
func exportedRecoveryKeyring(t *testing.T) []byte {
	t.Helper()
	blob, err := keyringSourceWithKeys(t).ExportRecoveryKeyring(context.Background())
	if err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	return blob
}

// decodeKeyring decodes blob and its two parts.
func decodeKeyring(t *testing.T, blob []byte) (k recoveryKeyring, sealed SealedRootKey, wrapped wrappedRootKey) {
	t.Helper()
	if err := json.Unmarshal(blob, &k); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(k.Sealed, &sealed); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(k.Recovery, &wrapped); err != nil {
		t.Fatal(err)
	}
	return k, sealed, wrapped
}

// mutateKeyring decodes blob, lets edit change its sealed record and its
// recovery wrap, and encodes the result.
func mutateKeyring(t *testing.T, blob []byte, edit func(sealed *SealedRootKey, wrapped *wrappedRootKey)) []byte {
	t.Helper()
	k, sealed, wrapped := decodeKeyring(t, blob)
	edit(&sealed, &wrapped)
	var err error
	if k.Sealed, err = json.Marshal(&sealed); err != nil {
		t.Fatal(err)
	}
	if k.Recovery, err = json.Marshal(&wrapped); err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(&k)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// editStoredRecord lets edit change b's stored root-key record. With restamp
// the changed record gets a genuine MAC under b's root key.
func editStoredRecord(t *testing.T, b *StorageBarrier, restamp bool, edit func(sealed *SealedRootKey)) {
	t.Helper()
	ctx := context.Background()
	raw, err := b.base.Get(ctx, b.config.RootKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(raw, &sealed); err != nil {
		t.Fatal(err)
	}
	edit(&sealed)
	if restamp {
		key, err := b.masterKeyBuffer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer key.Destroy()
		sealed.StateMAC = nil
		if err := key.WithBytes(func(k []byte) error {
			return quicraftseal.StampSealedStateMACWithRootKey(k, b.config.DeploymentID, &sealed)
		}); err != nil {
			t.Fatal(err)
		}
	}
	if raw, err = json.Marshal(&sealed); err != nil {
		t.Fatal(err)
	}
	if err := b.base.Put(ctx, b.config.RootKeyPath, raw); err != nil {
		t.Fatal(err)
	}
}

func newKeyringDestination(t *testing.T) *StorageBarrier {
	t.Helper()
	dst, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), BarrierConfig{RootKeyPath: "tenant/root-key"}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

// assertNothingImported fails when dst holds any record a keyring import
// writes, or remembers an initialization.
func assertNothingImported(t *testing.T, name string, dst *StorageBarrier) {
	t.Helper()
	ctx := context.Background()
	for _, p := range []string{dst.config.RootKeyPath, dst.wrappedKeyPath(DomainRecovery), dst.metadataPath()} {
		if ok, err := dst.base.Exists(ctx, p); err != nil || ok {
			t.Fatalf("%s: record %s persisted by a refused import (exists=%v, err %v)", name, p, ok, err)
		}
	}
	if v := dst.initializedAt.Load(); v != nil {
		t.Fatalf("%s: a refused import set the initialization time %v", name, v)
	}
}

// Every malformed part of a keyring is refused by the import with nothing
// written: a sealed record or recovery wrap that does not decode, a record
// that is unauthenticated, of a strategy a keyring never has or with a
// strategy's wrap, and a wrap that no recovery key could open or whose roster
// is unreadable or belongs to another quorum domain.
func TestRecoveryKeyring_ImportRefusesEachMalformedPart(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	unsealRoster, _, err := encodeRoster(fixtureRoster(t, DomainUnseal))
	if err != nil {
		t.Fatal(err)
	}
	k, _, _ := decodeKeyring(t, blob)
	sealedEdit := func(edit func(s *SealedRootKey)) []byte {
		return mutateKeyring(t, blob, func(s *SealedRootKey, _ *wrappedRootKey) { edit(s) })
	}
	wrapEdit := func(edit func(w *wrappedRootKey)) []byte {
		return mutateKeyring(t, blob, func(_ *SealedRootKey, w *wrappedRootKey) { edit(w) })
	}
	cases := []struct {
		name string
		blob []byte
		want error
	}{
		{"nil", nil, ErrImportSealedBlobNil},
		{"wrong-version", []byte(`{"version":2,"root_key_path":"tenant/root-key","sealed":` + string(k.Sealed) + `,"recovery":` + string(k.Recovery) + `}`), ErrRecoveryKeyringInvalid},
		{"sealed-not-object", []byte(`{"version":1,"root_key_path":"tenant/root-key","sealed":"x","recovery":` + string(k.Recovery) + `}`), ErrRecoveryKeyringInvalid},
		{"recovery-not-object", []byte(`{"version":1,"root_key_path":"tenant/root-key","sealed":` + string(k.Sealed) + `,"recovery":"x"}`), ErrRecoveryKeyringInvalid},
		{"epoch-zero", sealedEdit(func(s *SealedRootKey) { s.Epoch = 0 }), ErrRecoveryKeyringInvalid},
		{"epoch-unknown", sealedEdit(func(s *SealedRootKey) { s.KnownEpochs = nil }), ErrRecoveryKeyringInvalid},
		{"short-salt", sealedEdit(func(s *SealedRootKey) { s.Salt = s.Salt[:8] }), ErrRecoveryKeyringInvalid},
		{"shamir", sealedEdit(func(s *SealedRootKey) { s.Strategy = StrategyShamir }), ErrImportSealedBlobShamir},
		{"no-strategy", sealedEdit(func(s *SealedRootKey) { s.Strategy = "" }), ErrRecoveryKeyringInvalid},
		{"none-strategy", sealedEdit(func(s *SealedRootKey) { s.Strategy = StrategyNone }), ErrRecoveryKeyringInvalid},
		{"no-mac", sealedEdit(func(s *SealedRootKey) { s.StateMAC = nil }), ErrRecoveryKeyringInvalid},
		{"strategy-ciphertext", sealedEdit(func(s *SealedRootKey) { s.Ciphertext = []byte("w") }), ErrRecoveryKeyringInvalid},
		{"strategy-nonce", sealedEdit(func(s *SealedRootKey) { s.Nonce = []byte("w") }), ErrRecoveryKeyringInvalid},
		{"strategy-payload", sealedEdit(func(s *SealedRootKey) { s.HardwarePayload = []byte("w") }), ErrRecoveryKeyringInvalid},
		{"strategy-metadata", sealedEdit(func(s *SealedRootKey) { s.Metadata = []byte("w") }), ErrRecoveryKeyringInvalid},
		{"wrap-version", wrapEdit(func(w *wrappedRootKey) { w.Version++ }), ErrRecoveryKeyringInvalid},
		{"wrap-algorithm", wrapEdit(func(w *wrappedRootKey) { w.Algorithm++ }), ErrRecoveryKeyringInvalid},
		{"wrap-short-nonce", wrapEdit(func(w *wrappedRootKey) { w.Nonce = w.Nonce[1:] }), ErrRecoveryKeyringInvalid},
		{"wrap-no-ciphertext", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = nil }), ErrRecoveryKeyringInvalid},
		{"wrap-ciphertext-below-tag", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[:15] }), ErrRecoveryKeyringInvalid},
		{"wrap-short-ciphertext", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[1:] }), ErrRecoveryKeyringInvalid},
		{"wrap-long-ciphertext", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = append(w.Ciphertext, 0) }), ErrRecoveryKeyringInvalid},
		{"other-domain-roster", wrapEdit(func(w *wrappedRootKey) { w.Roster = unsealRoster }), ErrRecoveryKeyringInvalid},
	}
	for _, c := range cases {
		dst := newKeyringDestination(t)
		if err := dst.ImportRecoveryKeyring(ctx, c.blob); !errors.Is(err, c.want) {
			t.Fatalf("%s: import = %v, want %v", c.name, err, c.want)
		}
		assertNothingImported(t, c.name, dst)
	}

	// A roster that is not a roster object is the roster's own error.
	dst := newKeyringDestination(t)
	junk := wrapEdit(func(w *wrappedRootKey) { w.Roster = json.RawMessage(`"junk"`) })
	var rerr *InvalidRosterError
	if err := dst.ImportRecoveryKeyring(ctx, junk); !errors.As(err, &rerr) {
		t.Fatalf("junk roster: import = %v, want *InvalidRosterError", err)
	}
	assertNothingImported(t, "junk roster", dst)
}

// backendRecords returns every record b's backend holds.
func backendRecords(t *testing.T, b *StorageBarrier) map[string]string {
	t.Helper()
	ctx := context.Background()
	keys, err := b.base.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]string, len(keys))
	for _, key := range keys {
		v, err := b.base.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		out[key] = string(v)
	}
	return out
}

// refuseImport imports blob into dst, which must refuse it with want and
// leave dst's storage exactly as it was.
func refuseImport(t *testing.T, name string, dst *StorageBarrier, blob []byte, want error) {
	t.Helper()
	before := backendRecords(t, dst)
	if err := dst.ImportRecoveryKeyring(context.Background(), blob); !errors.Is(err, want) {
		t.Fatalf("%s: import = %v, want %v", name, err, want)
	}
	if after := backendRecords(t, dst); !maps.Equal(before, after) {
		t.Fatalf("%s: a refused import changed the storage from %d to %d records or altered one", name, len(before), len(after))
	}
}

// A barrier whose earlier root key is still in memory is no destination,
// though its records are gone: it would go on serving, and could persist, a
// key the imported record does not name. Sealed, it is one.
func TestRecoveryKeyring_ImportRequiresASealedDestination(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	dst := newKeyringDestination(t)
	if err := dst.Initialize(ctx, MustCredentials(ctx, []byte("node-password"))); err != nil {
		t.Fatal(err)
	}
	if err := dst.DeleteRootKey(ctx); err != nil {
		t.Fatal(err)
	}
	refuseImport(t, "unsealed", dst, blob, ErrAlreadyUnsealed)
	if err := dst.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("import once sealed: %v", err)
	}

	// An initialization in progress already holds a key in the epoch barrier.
	dst = newKeyringDestination(t)
	if err := dst.barrier.Initialize(ctx, testSoftwareStrategy(t), MustCredentials(ctx, []byte("node-password"))); err != nil {
		t.Fatal(err)
	}
	refuseImport(t, "initializing", dst, blob, ErrAlreadyUnsealed)
}

// The import runs alone against the other changes of the root-key record and
// of the recovery wrap: it waits for both of their locks.
func TestRecoveryKeyring_ImportWaitsForOtherLifecycleChanges(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	dst := newKeyringDestination(t)

	release, err := dst.lockRedistribution(ctx, DomainRecovery)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := dst.ImportRecoveryKeyring(canceled, blob); !errors.Is(err, context.Canceled) {
		t.Fatalf("import while the recovery domain is held = %v, want context.Canceled", err)
	}
	release()
	assertNothingImported(t, "recovery domain held", dst)

	dst.rootKeyRewrap.Lock()
	done := make(chan error, 1)
	go func() { done <- dst.ImportRecoveryKeyring(ctx, blob) }()
	select {
	case err := <-done:
		t.Fatalf("the import did not wait for a root-key rewrite: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	assertNothingImported(t, "root-key rewrite running", dst)
	dst.rootKeyRewrap.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("import after the rewrite: %v", err)
	}
}

// A keyring opens only on a barrier with the root key path and deployment id
// it was exported under, so any other destination refuses it.
func TestRecoveryKeyring_ImportRefusesAnotherBarriersKeyring(t *testing.T) {
	blob := exportedRecoveryKeyring(t)
	for name, cfg := range map[string]BarrierConfig{
		"root key path": {RootKeyPath: "other/root-key"},
		"deployment id": {RootKeyPath: "tenant/root-key", DeploymentID: 7},
	} {
		dst, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), cfg, testSoftwareStrategy(t))
		if err != nil {
			t.Fatal(err)
		}
		refuseImport(t, name, dst, blob, ErrRecoveryKeyringInvalid)
		assertNothingImported(t, name, dst)
	}
}

// A keyring whose strategy the destination has not registered could not be
// recovered there. The refusal leaves the destination free, so the import
// succeeds once the strategy is registered.
func TestRecoveryKeyring_ImportRefusesAnUnregisteredStrategy(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	dst, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), BarrierConfig{RootKeyPath: "tenant/root-key"}, NewNoneStrategy())
	if err != nil {
		t.Fatal(err)
	}
	refuseImport(t, "unregistered strategy", dst, blob, ErrStrategyNotFound)
	assertNothingImported(t, "unregistered strategy", dst)

	strategy := testSoftwareStrategy(t)
	dst.setStrategy(strategy.ID(), strategy)
	if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("import with the strategy registered: %v", err)
	}
}

// The export refuses a stored recovery wrap no key could open.
func TestRecoveryKeyring_ExportRefusesAnUnopenableWrap(t *testing.T) {
	ctx := context.Background()
	for name, edit := range map[string]func(w *wrappedRootKey){
		"algorithm":        func(w *wrappedRootKey) { w.Algorithm++ },
		"short nonce":      func(w *wrappedRootKey) { w.Nonce = w.Nonce[1:] },
		"long nonce":       func(w *wrappedRootKey) { w.Nonce = append(w.Nonce, 0) },
		"below the tag":    func(w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[:15] },
		"short ciphertext": func(w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[1:] },
		"long ciphertext":  func(w *wrappedRootKey) { w.Ciphertext = append(w.Ciphertext, 0) },
	} {
		src := keyringSourceWithKeys(t)
		wrapped, _, _, err := src.loadWrapped(ctx, DomainRecovery)
		if err != nil {
			t.Fatal(err)
		}
		edit(wrapped)
		raw, err := json.Marshal(wrapped)
		if err != nil {
			t.Fatal(err)
		}
		if err := src.base.Put(ctx, src.wrappedKeyPath(DomainRecovery), raw); err != nil {
			t.Fatal(err)
		}
		before := backendRecords(t, src)
		if blob, err := src.ExportRecoveryKeyring(ctx); !errors.Is(err, ErrWrappedRootKeyCorrupt) || blob != nil {
			t.Fatalf("%s: export = %d bytes, %v; want ErrWrappedRootKeyCorrupt", name, len(blob), err)
		}
		if !maps.Equal(before, backendRecords(t, src)) {
			t.Fatalf("%s: a refused export changed the storage", name)
		}
	}
}

// After an import the recovery wrap is the only one that opens the root key,
// so it cannot be deleted until the root-key record holds a strategy's wrap
// again; deleting it would lose the barrier at the next seal.
func TestRecoveryKeyring_RecoveryKeysStayUntilAStrategyWrapIsStored(t *testing.T) {
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	if _, err := src.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	blob, err := src.b.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dst := newKeyringDestination(t)
	base := dst.base
	if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
		t.Fatal(err)
	}
	open := func(b *StorageBarrier) {
		t.Helper()
		b.SetHolderVerifier(src.verifier)
		rf := &holderFixture{t: t, b: b, dist: src.dist, verifier: src.verifier}
		if o := rf.quorum(DomainRecovery, OpRecover, "r1", "r3"); !o.Complete || b.IsSealed() {
			t.Fatalf("the recovery quorum did not open the barrier: %+v", o)
		}
	}
	open(dst)

	before := backendRecords(t, dst)
	if err := dst.DeleteRecoveryKeys(ctx); !errors.Is(err, ErrStrategyMismatch) {
		t.Fatalf("delete of the only usable wrap = %v, want ErrStrategyMismatch", err)
	}
	if !maps.Equal(before, backendRecords(t, dst)) {
		t.Fatal("a refused delete changed the storage")
	}

	// The barrier still reopens with the recovery shares.
	reopened, err := NewStorageBarrier(testLogger(), base, dst.config, testSoftwareStrategy(t))
	if err != nil {
		t.Fatal(err)
	}
	open(reopened)

	// With a strategy's wrap stored the recovery keys are deletable again.
	key, err := reopened.GetMasterKey(ctx)
	if err != nil {
		t.Fatal(err)
	}
	creds := MustCredentials(ctx, []byte(testMasterPassword))
	resealed, err := testSoftwareStrategy(t).SealRootKey(ctx, key, creds)
	if err != nil {
		t.Fatal(err)
	}
	editStoredRecord(t, reopened, true, func(s *SealedRootKey) {
		s.Ciphertext, s.Nonce, s.Metadata, s.KDFVersion = resealed.Ciphertext, resealed.Nonce, resealed.Metadata, resealed.KDFVersion
	})
	if err := reopened.DeleteRecoveryKeys(ctx); err != nil {
		t.Fatalf("delete with a strategy wrap stored: %v", err)
	}
	last, err := NewStorageBarrier(testLogger(), base, reopened.config, testSoftwareStrategy(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := last.Unseal(ctx, creds); err != nil {
		t.Fatalf("unseal with the stored strategy wrap: %v", err)
	}
}

// A barrier that was not restored deletes its recovery keys as ever, also
// when its root-key record is gone. A record that cannot be read or decoded
// may be a restored barrier's, so the delete is refused.
func TestDeleteRecoveryKeys_ReadsTheRootKeyRecord(t *testing.T) {
	ctx := context.Background()
	put := func(b *StorageBarrier) {
		if err := b.base.Put(ctx, b.config.RootKeyPath, []byte("{")); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name string
		edit func(b *StorageBarrier)
		want error
	}{
		{"not restored", func(*StorageBarrier) {}, nil},
		{"record missing", func(b *StorageBarrier) {
			if err := b.DeleteRootKey(ctx); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"record corrupt", put, ErrCorruptRootKey},
		{"record read fails", func(b *StorageBarrier) {
			b.base = keyringFaultBackend{StorageBackend: b.base, getErrKey: b.config.RootKeyPath}
		}, errKeyringGet},
	} {
		b := keyringSourceWithKeys(t)
		real := b.base
		c.edit(b)
		err := b.DeleteRecoveryKeys(ctx)
		if !errors.Is(err, c.want) {
			t.Fatalf("%s: delete = %v, want %v", c.name, err, c.want)
		}
		b.base = real
		exists, err := real.Exists(ctx, b.wrappedKeyPath(DomainRecovery))
		if err != nil || exists != (c.want != nil) {
			t.Fatalf("%s: recovery wrap exists = %v, %v", c.name, exists, err)
		}
	}

	// A seal that lands while the delete waits is honoured.
	b := keyringSourceWithKeys(t)
	b.rootKeyRewrap.Lock()
	done := make(chan error, 1)
	go func() { done <- b.DeleteRecoveryKeys(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("the delete did not wait for a root-key rewrite: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	b.rootKeyRewrap.Unlock()
	if err := <-done; !errors.Is(err, ErrSealed) {
		t.Fatalf("delete on a barrier sealed meanwhile = %v, want ErrSealed", err)
	}
}

// The failed-unseal backoff state is not authenticated, so a keyring cannot
// bring one that would delay the recovery.
func TestRecoveryKeyring_ImportDropsTheUnsealBackoff(t *testing.T) {
	ctx := context.Background()
	blob := mutateKeyring(t, exportedRecoveryKeyring(t), func(s *SealedRootKey, _ *wrappedRootKey) {
		s.FailedAttempts = 1000
		s.LastFailedUnixNano = time.Now().UnixNano()
	})
	dst := newKeyringDestination(t)
	if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
		t.Fatalf("ImportRecoveryKeyring: %v", err)
	}
	editStoredRecord(t, dst, false, func(s *SealedRootKey) {
		if s.FailedAttempts != 0 || s.LastFailedUnixNano != 0 {
			t.Fatalf("imported backoff state = %d attempts at %d, want none", s.FailedAttempts, s.LastFailedUnixNano)
		}
	})
}

// A barrier that already holds a recovery wrap, though no root key, is
// initialized: the import refuses rather than pairing a new root key with a
// wrap it did not write, and so is one with only an unseal-domain wrap. The
// marker of an unfinished recovery-key deletion is
// refused too: it would delete the imported wrap.
func TestRecoveryKeyring_ImportRefusesAnExistingRecoveryWrap(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	for name, path := range map[string]func(b *StorageBarrier) string{
		"recovery wrap":   func(b *StorageBarrier) string { return b.wrappedKeyPath(DomainRecovery) },
		"unseal wrap":     func(b *StorageBarrier) string { return b.wrappedKeyPath(DomainUnseal) },
		"deletion marker": (*StorageBarrier).recoveryDeletionPendingPath,
	} {
		dst := newKeyringDestination(t)
		if err := dst.base.Put(ctx, path(dst), []byte("existing")); err != nil {
			t.Fatal(err)
		}
		refuseImport(t, name, dst, blob, ErrAlreadyInitialized)
		if v, err := dst.base.Get(ctx, path(dst)); err != nil || string(v) != "existing" {
			t.Fatalf("%s = %q, %v; want it untouched", name, v, err)
		}
		if err := dst.base.Delete(ctx, path(dst)); err != nil {
			t.Fatal(err)
		}
		assertNothingImported(t, name, dst)
	}
}

// The import writes its records in one guarded batch: a batch that fails or
// loses a race, and a backend that has none, leave nothing behind, and the
// same import then succeeds.
func TestRecoveryKeyring_ImportStorageFailures(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	cases := []struct {
		name string
		wrap func(real StorageBackend) StorageBackend
		want error
	}{
		{"batch fails", func(r StorageBackend) StorageBackend {
			return keyringFaultBackend{StorageBackend: r, batchErr: errKeyringBatch}
		}, errKeyringBatch},
		{"lost race", func(r StorageBackend) StorageBackend {
			return keyringFaultBackend{StorageBackend: r, notSwapped: true}
		}, ErrAlreadyInitialized},
		{"no batch", func(r StorageBackend) StorageBackend {
			return noBatchBackend{r}
		}, ErrGuardedBatchUnsupported},
		{"no batch under a namespace", func(r StorageBackend) StorageBackend {
			return NewNamespacedBackend("t1/", noBatchBackend{r})
		}, ErrGuardedBatchUnsupported},
	}
	for _, c := range cases {
		dst := newKeyringDestination(t)
		real := dst.base
		dst.base = c.wrap(real)
		err := dst.ImportRecoveryKeyring(ctx, blob)
		if !errors.Is(err, c.want) {
			t.Fatalf("%s: import = %v, want %v", c.name, err, c.want)
		}
		var ue *kvstore.GuardedBatchUnsupportedError
		if c.want == ErrGuardedBatchUnsupported && !errors.As(err, &ue) {
			t.Fatalf("%s: import = %T, want *kvstore.GuardedBatchUnsupportedError", c.name, err)
		}
		dst.base = real
		assertNothingImported(t, c.name, dst)
		if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
			t.Fatalf("%s: import after the failure: %v", c.name, err)
		}
	}
}

// Both outcomes of an import are on the barrier's audit log.
func TestRecoveryKeyring_ImportIsAudited(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	dst := newKeyringDestination(t)
	audit := &mockAuditLogger{}
	dst.config.AuditLogger = audit
	if err := dst.ImportRecoveryKeyring(ctx, []byte("{")); err == nil {
		t.Fatal("a malformed keyring was imported")
	}
	if err := dst.ImportRecoveryKeyring(ctx, blob); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range audit.Events() {
		if e.Action == "import-recovery-keyring" {
			got = append(got, e.Outcome)
		}
	}
	if len(got) != 2 || got[0] != "deny" || got[1] != "allow" {
		t.Fatalf("audited import outcomes = %v, want [deny allow]", got)
	}
}

// The export refuses a sealed barrier, a root-key record that does not
// decode, is altered or is of the Shamir strategy, a barrier in no-encryption
// mode, and a failed read of either record.
func TestRecoveryKeyring_ExportRefusals(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		edit func(b *StorageBarrier)
		want error
	}{
		{"sealed", func(b *StorageBarrier) {
			if err := b.Seal(); err != nil {
				t.Fatal(err)
			}
		}, ErrSealed},
		{"corrupt record", func(b *StorageBarrier) {
			if err := b.base.Put(ctx, b.config.RootKeyPath, []byte("{")); err != nil {
				t.Fatal(err)
			}
		}, ErrCorruptRootKey},
		{"altered record", func(b *StorageBarrier) {
			editStoredRecord(t, b, false, func(s *SealedRootKey) { s.LoadGeneration++ })
		}, ErrCorruptRootKey},
		{"record without a MAC", func(b *StorageBarrier) {
			editStoredRecord(t, b, false, func(s *SealedRootKey) { s.StateMAC = nil })
		}, ErrCorruptRootKey},
		{"shamir record", func(b *StorageBarrier) {
			editStoredRecord(t, b, true, func(s *SealedRootKey) { s.Strategy = StrategyShamir })
		}, ErrImportSealedBlobShamir},
		{"record missing", func(b *StorageBarrier) {
			if err := b.base.Delete(ctx, b.config.RootKeyPath); err != nil {
				t.Fatal(err)
			}
		}, ErrNotInitialized},
		{"record read fails", func(b *StorageBarrier) {
			b.base = keyringFaultBackend{StorageBackend: b.base, getErrKey: b.config.RootKeyPath}
		}, errKeyringGet},
		{"wrap read fails", func(b *StorageBarrier) {
			b.base = keyringFaultBackend{StorageBackend: b.base, getErrKey: b.wrappedKeyPath(DomainRecovery)}
		}, errKeyringGet},
		{"root key adopted", func(b *StorageBarrier) { b.rootKeyAdopted.Store(true) }, ErrRootKeyAdopted},
	}
	for _, c := range cases {
		b := keyringSourceWithKeys(t)
		c.edit(b)
		if blob, err := b.ExportRecoveryKeyring(ctx); !errors.Is(err, c.want) || blob != nil {
			t.Fatalf("%s: export = %d bytes, %v; want %v", c.name, len(blob), err, c.want)
		}
	}

	none, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), BarrierConfig{RootKeyPath: "tenant/root-key"}, NewNoneStrategy())
	if err != nil {
		t.Fatal(err)
	}
	if err := none.Initialize(ctx, MustCredentials(ctx, []byte("unused"))); err != nil {
		t.Fatal(err)
	}
	if blob, err := none.ExportRecoveryKeyring(ctx); !errors.Is(err, quicraftseal.ErrNoRootKeyAvailable) || blob != nil {
		t.Fatalf("no-encryption barrier: export = %d bytes, %v; want ErrNoRootKeyAvailable", len(blob), err)
	}
}

// Nothing the sealing strategy stored for itself is in the keyring.
func TestRecoveryKeyring_ExportCarriesNoStrategyData(t *testing.T) {
	b := keyringSourceWithKeys(t)
	editStoredRecord(t, b, true, func(s *SealedRootKey) {
		s.Metadata = []byte("node key handle")
		s.HardwarePayload = []byte("node payload")
		s.Nonce = []byte("node nonce")
		s.FailedAttempts = 3
		s.LastFailedUnixNano = 7
	})
	blob, err := b.ExportRecoveryKeyring(context.Background())
	if err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	_, s, _ := decodeKeyring(t, blob)
	if len(s.Ciphertext)+len(s.Metadata)+len(s.HardwarePayload)+len(s.Nonce) != 0 ||
		s.FailedAttempts != 0 || s.LastFailedUnixNano != 0 {
		t.Fatalf("exported record keeps strategy data: %+v", s)
	}
}

// adoptOnWait is a context whose first wait lets an encryption migration
// finish: it marks the root key adopted and frees the recovery slot.
type adoptOnWait struct {
	context.Context
	once  *sync.Once
	adopt func()
}

func (c adoptOnWait) Done() <-chan struct{} {
	c.once.Do(c.adopt)
	return c.Context.Done()
}

// The export waits for the recovery domain's slot, which an encryption
// migration holds while it replaces the root key, and refuses when the
// migration replaced it: the key it read before is no longer in force.
func TestRecoveryKeyring_ExportWaitsForAnAdoption(t *testing.T) {
	b := keyringSourceWithKeys(t)
	release, err := b.lockRedistribution(context.Background(), DomainRecovery)
	if err != nil {
		t.Fatal(err)
	}
	ended, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if blob, err := b.ExportRecoveryKeyring(ended); !errors.Is(err, context.DeadlineExceeded) || blob != nil {
		t.Fatalf("export during an adoption = %d bytes, %v; want it to wait", len(blob), err)
	}

	ctx := adoptOnWait{Context: context.Background(), once: &sync.Once{}, adopt: func() {
		b.rootKeyAdopted.Store(true)
		release()
	}}
	if blob, err := b.ExportRecoveryKeyring(ctx); !errors.Is(err, ErrRootKeyAdopted) || blob != nil {
		t.Fatalf("export after an adoption = %d bytes, %v; want ErrRootKeyAdopted", len(blob), err)
	}
}
