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

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

var (
	errKeyringGet   = errors.New("get refused")
	errKeyringBatch = errors.New("guarded batch refused")
)

// keyringFaultBackend fails the one backend step of a recovery keyring
// export, import or replacement its fields name, and otherwise passes through to the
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
	// A well-formed algorithm header that names an AEAD no build has.
	unknownAEAD := []byte{0x01, 0x04, 'N', 'O', 'N', 'E', 0, 0, 0, 0}
	cases := []struct {
		name string
		blob []byte
		want error
	}{
		{"nil", nil, ErrImportSealedBlobNil},
		{"wrong-version", []byte(`{"version":2,"sealed":` + string(k.Sealed) + `,"recovery":` + string(k.Recovery) + `}`), ErrRecoveryKeyringInvalid},
		{"sealed-not-object", []byte(`{"version":1,"sealed":"x","recovery":` + string(k.Recovery) + `}`), ErrRecoveryKeyringInvalid},
		{"recovery-not-object", []byte(`{"version":1,"sealed":` + string(k.Sealed) + `,"recovery":"x"}`), ErrRecoveryKeyringInvalid},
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
		{"wrap-no-header", wrapEdit(func(w *wrappedRootKey) { w.Header = nil }), ErrRecoveryKeyringInvalid},
		{"wrap-algorithm", wrapEdit(func(w *wrappedRootKey) { w.Header = unknownAEAD }), ErrRecoveryKeyringInvalid},
		{"wrap-short-nonce", wrapEdit(func(w *wrappedRootKey) { w.Nonce = w.Nonce[1:] }), ErrRecoveryKeyringInvalid},
		{"wrap-no-ciphertext", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = nil }), ErrRecoveryKeyringInvalid},
		{"wrap-short-tag", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[:wrapTagSize-1] }), ErrRecoveryKeyringInvalid},
		{"wrap-tag-only", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[:wrapTagSize] }), ErrRecoveryKeyringInvalid},
		{"other-domain-roster", wrapEdit(func(w *wrappedRootKey) { w.Roster = unsealRoster }), ErrRecoveryKeyringInvalid},
	}
	for _, c := range cases {
		dst := newKeyringDestination(t)
		if err := dst.ImportRecoveryKeyring(ctx, c.blob); !errors.Is(err, c.want) {
			t.Fatalf("%s: import = %v, want %v", c.name, err, c.want)
		}
		assertNothingImported(t, c.name, dst)
	}

	// What the wrap's header is refused for stays readable in the error.
	var unsupported *algparams.UnsupportedAlgorithmError
	dst := newKeyringDestination(t)
	named := wrapEdit(func(w *wrappedRootKey) { w.Header = unknownAEAD })
	if err := dst.ImportRecoveryKeyring(ctx, named); !errors.As(err, &unsupported) || unsupported.Name != "NONE" {
		t.Fatalf("unknown algorithm: import = %v, want *UnsupportedAlgorithmError for NONE", err)
	}

	// A roster that is not a roster object is the roster's own error.
	dst = newKeyringDestination(t)
	junk := wrapEdit(func(w *wrappedRootKey) { w.Roster = json.RawMessage(`"junk"`) })
	var rerr *InvalidRosterError
	if err := dst.ImportRecoveryKeyring(ctx, junk); !errors.As(err, &rerr) {
		t.Fatalf("junk roster: import = %v, want *InvalidRosterError", err)
	}
	assertNothingImported(t, "junk roster", dst)
}

// The import takes a base64 string as the recovery wrap's algorithm header and
// nothing else, and its refusal says whether the header is missing or malformed.
func TestRecoveryKeyring_ImportTakesABase64HeaderOnly(t *testing.T) {
	blob := exportedRecoveryKeyring(t)
	for name, tc := range storedHeaderForms(t) {
		t.Run(name, func(t *testing.T) {
			k, _, wrapped := decodeKeyring(t, blob)
			k.Recovery = withHeaderForm(t, &wrapped, tc.form)
			dst := newKeyringDestination(t)
			if err := dst.ImportRecoveryKeyring(context.Background(), mustJSON(t, &k)); !errors.Is(err, ErrRecoveryKeyringInvalid) || !errors.As(err, tc.want) {
				t.Fatalf("import = %v, want ErrRecoveryKeyringInvalid with %T", err, tc.want)
			}
			assertNothingImported(t, name, dst)
		})
	}
}

// A barrier that a passphrase opens can hold recovery keys in the version 2
// form. The passphrase still opens it; those keys recover nothing, are not
// exported and are refused by an import. Deleting them and generating new ones,
// in that order, gives a recovery quorum and an export that imports again.
func TestRecoveryKeyring_Version2RecoveryKeysAreReplaced(t *testing.T) {
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	b := src.b
	if _, err := b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	exported, err := b.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatal(err)
	}
	k, _, wrapped := decodeKeyring(t, exported)
	fields := wrapFields(t, &wrapped)
	delete(fields, "header")
	fields["version"], fields["algorithm"] = json.RawMessage(`2`), json.RawMessage(`1`)
	k.Recovery = mustJSON(t, fields)
	if err := b.base.Put(ctx, b.wrappedKeyPath(DomainRecovery), k.Recovery); err != nil {
		t.Fatal(err)
	}

	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := src.submit(DomainRecovery, OpRecover, "r1"); !errors.Is(err, ErrWrappedRootKeyCorrupt) {
		t.Fatalf("recover with version 2 keys = %v, want ErrWrappedRootKeyCorrupt", err)
	}
	if err := b.Unseal(ctx, MustCredentials(ctx, []byte("node-password"))); err != nil {
		t.Fatalf("Unseal with the passphrase: %v", err)
	}
	if _, err := b.ExportRecoveryKeyring(ctx); !errors.Is(err, ErrWrappedRootKeyCorrupt) {
		t.Fatalf("export of version 2 keys = %v, want ErrWrappedRootKeyCorrupt", err)
	}
	dst := newKeyringDestination(t)
	if err := dst.ImportRecoveryKeyring(ctx, mustJSON(t, &k)); !errors.Is(err, ErrRecoveryKeyringInvalid) {
		t.Fatalf("import of version 2 keys = %v, want ErrRecoveryKeyringInvalid", err)
	}
	assertNothingImported(t, "version 2 keys", dst)
	if _, err := b.GenerateRecoveryKeys(ctx, 2, ""); !errors.Is(err, ErrRecoveryKeysExist) {
		t.Fatalf("generate beside version 2 keys = %v, want ErrRecoveryKeysExist", err)
	}
	if _, err := b.StartRekey(ctx, DomainRecovery, RekeyParams{}); !errors.Is(err, ErrWrappedRootKeyCorrupt) {
		t.Fatalf("rekey of version 2 keys = %v, want ErrWrappedRootKeyCorrupt", err)
	}

	if err := b.DeleteRecoveryKeys(ctx); err != nil {
		t.Fatalf("DeleteRecoveryKeys: %v", err)
	}
	if _, err := b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys after the deletion: %v", err)
	}
	if exported, err = b.ExportRecoveryKeyring(ctx); err != nil {
		t.Fatalf("export of the new keys: %v", err)
	}
	dst.SetHolderVerifier(src.verifier)
	if err := dst.ImportRecoveryKeyring(ctx, exported); err != nil {
		t.Fatalf("import of the new keys: %v", err)
	}
	for _, at := range []*StorageBarrier{b, dst} {
		if !at.IsSealed() {
			if err := at.Seal(); err != nil {
				t.Fatal(err)
			}
		}
		f := &holderFixture{t: t, b: at, dist: src.dist, verifier: src.verifier}
		if o := f.quorum(DomainRecovery, OpRecover, "r1", "r3"); !o.Complete || at.IsSealed() {
			t.Fatalf("recovery with the new keys: %+v, sealed=%v", o, at.IsSealed())
		}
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
// wrap it did not write. The marker of an unfinished recovery-key deletion is
// refused too: it would delete the imported wrap.
func TestRecoveryKeyring_ImportRefusesAnExistingRecoveryWrap(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	for name, path := range map[string]func(b *StorageBarrier) string{
		"recovery wrap":   func(b *StorageBarrier) string { return b.wrappedKeyPath(DomainRecovery) },
		"deletion marker": (*StorageBarrier).recoveryDeletionPendingPath,
	} {
		dst := newKeyringDestination(t)
		if err := dst.base.Put(ctx, path(dst), []byte("existing")); err != nil {
			t.Fatal(err)
		}
		if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, ErrAlreadyInitialized) {
			t.Fatalf("%s: import = %v, want ErrAlreadyInitialized", name, err)
		}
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

// staleSealedBarrier is a sealed barrier holding its own root-key record and
// recovery wrap.
func staleSealedBarrier(t *testing.T) *StorageBarrier {
	t.Helper()
	b := keyringSourceWithKeys(t)
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	return b
}

// keyRecords returns what the barrier's storage holds under each path a
// keyring replacement writes or deletes. An absent path has no entry.
func keyRecords(t *testing.T, b *StorageBarrier) map[string]string {
	t.Helper()
	got := make(map[string]string)
	for _, p := range []string{
		b.config.RootKeyPath, b.wrappedKeyPath(DomainRecovery), b.metadataPath(),
		b.wrappedKeyPath(DomainUnseal), b.recoveryDeletionPendingPath(),
	} {
		v, err := b.base.Get(context.Background(), p)
		if isSecretNotFound(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		got[p] = string(v)
	}
	return got
}

func assertKeyRecords(t *testing.T, name string, b *StorageBarrier, want map[string]string) {
	t.Helper()
	if got := keyRecords(t, b); !maps.Equal(got, want) {
		t.Fatalf("%s: key records = %v, want %v", name, got, want)
	}
}

// Every refused replacement leaves the stale records as they were and the
// barrier sealed.
func TestRecoveryKeyring_ReplaceRefusals(t *testing.T) {
	blob := exportedRecoveryKeyring(t)
	shamir := mutateKeyring(t, blob, func(s *SealedRootKey, _ *wrappedRootKey) { s.Strategy = StrategyShamir })
	tagOnly := mutateKeyring(t, blob, func(_ *SealedRootKey, w *wrappedRootKey) { w.Ciphertext = w.Ciphertext[:wrapTagSize] })
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	fault := func(k keyringFaultBackend) func(*StorageBarrier) {
		return func(b *StorageBarrier) {
			k.StorageBackend = b.base
			b.base = k
		}
	}
	recoveryPath := newKeyringDestination(t).wrappedKeyPath(DomainRecovery)
	cases := []struct {
		name string
		ctx  context.Context
		blob []byte
		edit func(b *StorageBarrier)
		want error
	}{
		{name: "no guarded batch", want: ErrGuardedBatchUnsupported,
			edit: func(b *StorageBarrier) { b.base = noBatchBackend{b.base} }},
		{name: "root-key read fails", want: errKeyringGet, edit: fault(keyringFaultBackend{getErrKey: "tenant/root-key"})},
		{name: "recovery-wrap read fails", want: errKeyringGet, edit: fault(keyringFaultBackend{getErrKey: recoveryPath})},
		{name: "batch fails", want: errKeyringBatch, edit: fault(keyringFaultBackend{batchErr: errKeyringBatch})},
		{name: "guards changed", want: ErrRecoveryKeyringReplaceConflict, edit: fault(keyringFaultBackend{notSwapped: true})},
		{name: "shamir keyring", want: ErrImportSealedBlobShamir, blob: shamir},
		{name: "recovery wrap without a key", want: ErrRecoveryKeyringInvalid, blob: tagOnly},
		{name: "adopted root key", want: ErrRootKeyAdopted, edit: func(b *StorageBarrier) { b.rootKeyAdopted.Store(true) }},
		{name: "recovery domain busy", want: context.Canceled, ctx: canceled, edit: func(b *StorageBarrier) {
			release, err := b.lockRedistribution(context.Background(), DomainRecovery)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(release)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := staleSealedBarrier(t)
			real, before := dst.base, keyRecords(t, dst)
			if tc.edit != nil {
				tc.edit(dst)
			}
			ctx, in := context.Background(), blob
			if tc.ctx != nil {
				ctx = tc.ctx
			}
			if tc.blob != nil {
				in = tc.blob
			}
			err := dst.ReplaceRecoveryKeyring(ctx, in)
			if !errors.Is(err, tc.want) {
				t.Fatalf("replace = %v, want %v", err, tc.want)
			}
			if errors.Is(tc.want, ErrGuardedBatchUnsupported) {
				var unsupported *kvstore.GuardedBatchUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Fatalf("replace = %v, want a GuardedBatchUnsupportedError", err)
				}
			}
			dst.base = real
			assertKeyRecords(t, tc.name, dst, before)
			if !dst.IsSealed() {
				t.Fatal("a refused replacement unsealed the barrier")
			}
		})
	}
}

// A namespace over a store without a guarded batch has the method but not the
// capability: the replacement is refused before the batch, so the barrier
// still remembers the record it keeps.
func TestRecoveryKeyring_ReplaceRefusesANamespaceWithoutGuardedBatch(t *testing.T) {
	dst := newKeyringDestination(t)
	dst.base = NewNamespacedBackend("t1/", noBatchBackend{NewMemoryBackend()})
	dst.activeStrategy.Store(StrategyShamir)
	err := dst.ReplaceRecoveryKeyring(context.Background(), exportedRecoveryKeyring(t))
	var unsupported *kvstore.GuardedBatchUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("replace = %v, want a GuardedBatchUnsupportedError", err)
	}
	assertNothingImported(t, "namespace without a batch", dst)
	if got := dst.strategyOrPersisted(); got != StrategyShamir {
		t.Fatalf("a refused replacement forgot the strategy: %q", got)
	}
}

// racingBackend lets another writer in between the read of the guarded
// records and the batch.
type racingBackend struct {
	*MemoryBackend
	race func()
}

func (r racingBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	r.race()
	return r.MemoryBackend.PutAllIfAllUnchanged(ctx, guards, writes)
}

// A record another writer changes after it was read is not overwritten,
// whichever of the two it is, and also when it was absent.
func TestRecoveryKeyring_ReplaceKeepsAConcurrentChange(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	for _, absent := range []bool{false, true} {
		for _, domain := range []string{"root", "recovery"} {
			dst := staleSealedBarrier(t)
			mem, ok := dst.base.(*MemoryBackend)
			if !ok {
				t.Fatal("test precondition: the fixture uses the memory backend")
			}
			path := dst.config.RootKeyPath
			if domain == "recovery" {
				path = dst.wrappedKeyPath(DomainRecovery)
			}
			if absent {
				if err := mem.Delete(ctx, path); err != nil {
					t.Fatal(err)
				}
			}
			want := keyRecords(t, dst)
			want[path] = "another writer's record"
			dst.base = racingBackend{mem, func() {
				if err := mem.Put(ctx, path, []byte(want[path])); err != nil {
					t.Error(err)
				}
			}}
			if err := dst.ReplaceRecoveryKeyring(ctx, blob); !errors.Is(err, ErrRecoveryKeyringReplaceConflict) {
				t.Fatalf("%s absent=%v: replace = %v, want ErrRecoveryKeyringReplaceConflict", domain, absent, err)
			}
			assertKeyRecords(t, domain, dst, want)
		}
	}
}

// An unseal opens the epoch barrier before the storage barrier reports itself
// unsealed. A replacement in between would leave a barrier serving one root
// key over the record of another, so it is refused.
func TestRecoveryKeyring_ReplaceRefusesAnUnsealNotYetReported(t *testing.T) {
	dst := keyringSourceWithKeys(t)
	before := keyRecords(t, dst)
	dst.state.Store(stateSealed)
	defer dst.state.Store(stateUnsealed)
	if err := dst.ReplaceRecoveryKeyring(context.Background(), exportedRecoveryKeyring(t)); !errors.Is(err, ErrRecoveryKeyringReplaceUnsealed) {
		t.Fatalf("replace = %v, want ErrRecoveryKeyringReplaceUnsealed", err)
	}
	assertKeyRecords(t, "opening", dst, before)
}

// A replacement waits for a root-key rewrite or unseal in progress.
func TestRecoveryKeyring_ReplaceWaitsForTheRewriteLock(t *testing.T) {
	blob := exportedRecoveryKeyring(t)
	dst := staleSealedBarrier(t)
	before := keyRecords(t, dst)
	dst.rootKeyRewrap.Lock()
	done := make(chan error, 1)
	go func() { done <- dst.ReplaceRecoveryKeyring(context.Background(), blob) }()
	select {
	case err := <-done:
		dst.rootKeyRewrap.Unlock()
		t.Fatalf("replace returned %v while the rewrite lock was held", err)
	case <-time.After(100 * time.Millisecond):
	}
	assertKeyRecords(t, "locked", dst, before)
	dst.rootKeyRewrap.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("replace after the lock was released: %v", err)
	}
}

// What belongs to the replaced root key goes with it: the marker of an
// unfinished recovery-key deletion, which would delete the new wrap, the old
// unseal wrap, the remembered strategy, and the shares of open rounds.
func TestRecoveryKeyring_ReplaceLeavesNothingOfTheOldKey(t *testing.T) {
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	if _, err := src.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	blob, err := src.b.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, carried, _ := decodeKeyring(t, blob)
	dst := staleSealedBarrier(t)
	if err := dst.markRecoveryDeletionPending(ctx, StrategyShamir, carried.Strategy); err != nil {
		t.Fatal(err)
	}
	if err := dst.base.Put(ctx, dst.wrappedKeyPath(DomainUnseal), []byte("old unseal wrap")); err != nil {
		t.Fatal(err)
	}
	dst.activeStrategy.Store(StrategyShamir)
	dst.persistedStrategyCache.Store(StrategyShamir)
	round := quorumRoundKey{domain: DomainRecovery, op: OpRecover}
	dst.quorumMu.Lock()
	if dst.rounds == nil {
		dst.rounds = make(map[quorumRoundKey]*quorumRound)
	}
	dst.rounds[round] = &quorumRound{domain: DomainRecovery, op: OpRecover}
	dst.quorumMu.Unlock()

	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err != nil {
		t.Fatal(err)
	}
	got := keyRecords(t, dst)
	for _, p := range []string{dst.wrappedKeyPath(DomainUnseal), dst.recoveryDeletionPendingPath()} {
		if v, ok := got[p]; ok {
			t.Fatalf("%s survived the replacement: %q", p, v)
		}
	}
	if s := dst.Status().Strategy; s != carried.Strategy {
		t.Fatalf("status strategy = %q, want the keyring's %q", s, carried.Strategy)
	}
	dst.quorumMu.Lock()
	open := len(dst.rounds)
	dst.quorumMu.Unlock()
	if open != 0 {
		t.Fatalf("%d rounds with shares of the old key are still open", open)
	}
	rf := &holderFixture{t: t, b: dst, dist: src.dist, verifier: src.verifier}
	dst.SetHolderVerifier(src.verifier)
	if o := rf.quorum(DomainRecovery, OpRecover, "r1", "r2"); !o.Complete || dst.IsSealed() {
		t.Fatalf("the carried holders cannot open the replaced barrier: %+v", o)
	}
}

// Both outcomes of a replacement are on the barrier's audit log.
func TestRecoveryKeyring_ReplaceIsAudited(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	dst := keyringSourceWithKeys(t)
	audit := &mockAuditLogger{}
	dst.config.AuditLogger = audit
	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err == nil {
		t.Fatal("an unsealed barrier's record was replaced")
	}
	if err := dst.Seal(); err != nil {
		t.Fatal(err)
	}
	if err := dst.ReplaceRecoveryKeyring(ctx, blob); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range audit.Events() {
		if e.Action == "replace-recovery-keyring" {
			got = append(got, e.Outcome)
		}
	}
	if len(got) != 2 || got[0] != "deny" || got[1] != "allow" {
		t.Fatalf("audited replace outcomes = %v, want [deny allow]", got)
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
