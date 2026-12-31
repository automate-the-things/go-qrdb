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
	"sync"
	"testing"
	"time"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

var (
	errKeyringExists = errors.New("exists refused")
	errKeyringGet    = errors.New("get refused")
	errKeyringBatch  = errors.New("guarded batch refused")
)

// keyringFaultBackend fails the one backend step of a recovery keyring
// export, import or replace its fields name, and otherwise passes through to the
// barrier's real backend.
type keyringFaultBackend struct {
	StorageBackend

	existsErr  error  // every Exists fails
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
		{"wrap-algorithm", wrapEdit(func(w *wrappedRootKey) { w.Algorithm++ }), ErrRecoveryKeyringInvalid},
		{"wrap-short-nonce", wrapEdit(func(w *wrappedRootKey) { w.Nonce = w.Nonce[1:] }), ErrRecoveryKeyringInvalid},
		{"wrap-no-ciphertext", wrapEdit(func(w *wrappedRootKey) { w.Ciphertext = nil }), ErrRecoveryKeyringInvalid},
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

func (k keyringFaultBackend) Exists(ctx context.Context, key string) (bool, error) {
	if k.existsErr != nil {
		return false, k.existsErr
	}
	return k.StorageBackend.Exists(ctx, key)
}

// plainBackend hides every optional capability of the backend it wraps, so
// the barrier sees a store with no guarded batch.
type plainBackend struct {
	StorageBackend
}

// staleSealedBarrier is a sealed barrier holding its own root-key record and
// recovery wrap, as a pool kept them.
func staleSealedBarrier(t *testing.T) *StorageBarrier {
	t.Helper()
	stale := newRecoveryKeyringSource(t)
	if _, err := stale.b.GenerateRecoveryKeys(context.Background(), 2, ""); err != nil {
		t.Fatal(err)
	}
	if err := stale.b.Seal(); err != nil {
		t.Fatal(err)
	}
	return stale.b
}

// A replacement that cannot be written as one guarded batch writes nothing:
// a backend without the batch, a failed read of the record it guards, a
// failed batch and a batch whose guards no longer hold each leave the stale
// records in place.
func TestRecoveryKeyring_ReplaceRefusals(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)

	check := func(name string, dst *StorageBarrier, real StorageBackend, match func(error) bool) {
		t.Helper()
		paths := []string{dst.config.RootKeyPath, dst.wrappedKeyPath(DomainRecovery)}
		before := make(map[string]string, len(paths))
		for _, p := range paths {
			v, err := real.Get(ctx, p)
			if err != nil {
				t.Fatalf("%s: stale record %s: %v", name, p, err)
			}
			before[p] = string(v)
		}
		err := dst.ReplaceRecoveryKeyring(ctx, blob)
		if !match(err) {
			t.Fatalf("%s: replace = %v", name, err)
		}
		for _, p := range paths {
			if v, err := real.Get(ctx, p); err != nil || string(v) != before[p] {
				t.Fatalf("%s: record %s changed (err %v)", name, p, err)
			}
		}
		if !dst.IsSealed() {
			t.Fatalf("%s: the barrier unsealed", name)
		}
	}

	dst := staleSealedBarrier(t)
	real := dst.base
	dst.base = plainBackend{StorageBackend: real}
	check("no guarded batch", dst, real, func(err error) bool {
		var ue *kvstore.GuardedBatchUnsupportedError
		return errors.As(err, &ue) && errors.Is(err, ErrGuardedBatchUnsupported)
	})

	faults := map[string]struct {
		edit func(k *keyringFaultBackend, dst *StorageBarrier)
		want error
	}{
		"exists fails":    {func(k *keyringFaultBackend, _ *StorageBarrier) { k.existsErr = errKeyringExists }, errKeyringExists},
		"guard get fails": {func(k *keyringFaultBackend, dst *StorageBarrier) { k.getErrKey = dst.config.RootKeyPath }, errKeyringGet},
		"batch fails":     {func(k *keyringFaultBackend, _ *StorageBarrier) { k.batchErr = errKeyringBatch }, errKeyringBatch},
		"guards changed":  {func(k *keyringFaultBackend, _ *StorageBarrier) { k.notSwapped = true }, ErrRecoveryKeyringReplaceConflict},
	}
	for name, f := range faults {
		dst := staleSealedBarrier(t)
		real := dst.base
		k := keyringFaultBackend{StorageBackend: real}
		f.edit(&k, dst)
		dst.base = k
		want := f.want
		check(name, dst, real, func(err error) bool { return errors.Is(err, want) })
	}

	// A keyring that passes IsRecoveryKeyring but whose record is of the
	// Shamir strategy is refused before anything is read.
	dst = staleSealedBarrier(t)
	shamir := mutateKeyring(t, blob, func(s *SealedRootKey, _ *wrappedRootKey) { s.Strategy = StrategyShamir })
	if err := dst.ReplaceRecoveryKeyring(ctx, shamir); !errors.Is(err, ErrImportSealedBlobShamir) {
		t.Fatalf("shamir keyring: replace = %v, want ErrImportSealedBlobShamir", err)
	}
}
