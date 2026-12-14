package seal

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

var (
	errKeyringExists = errors.New("exists refused")
	errKeyringGet    = errors.New("get refused")
	errKeyringPut    = errors.New("put-if-absent refused")
	errKeyringBatch  = errors.New("guarded batch refused")
)

// keyringFaultBackend fails the one backend step of a recovery keyring
// export, import or replace its fields name, and otherwise passes through to
// the barrier's real backend.
type keyringFaultBackend struct {
	StorageBackend
	batch guardedBatchBackend

	existsErr error
	getErrKey string // Get of this key fails
	// putIfAbsentKey names the key whose PutIfAbsent fails with putErr, or
	// reports not-stored when putErr is nil.
	putIfAbsentKey string
	putErr         error
	notSwapped     bool
	swapErr        error
}

func (k keyringFaultBackend) Exists(ctx context.Context, key string) (bool, error) {
	if k.existsErr != nil {
		return false, k.existsErr
	}
	return k.StorageBackend.Exists(ctx, key)
}

func (k keyringFaultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if k.getErrKey != "" && key == k.getErrKey {
		return nil, errKeyringGet
	}
	return k.StorageBackend.Get(ctx, key)
}

func (k keyringFaultBackend) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	if k.putIfAbsentKey != "" && key == k.putIfAbsentKey {
		return false, k.putErr
	}
	return k.StorageBackend.PutIfAbsent(ctx, key, value)
}

func (k keyringFaultBackend) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if k.swapErr != nil {
		return false, k.swapErr
	}
	if k.notSwapped {
		return false, nil
	}
	return k.batch.PutAllIfAllUnchanged(ctx, guards, writes)
}

// plainBackend hides every optional capability of the backend it wraps, so
// the barrier sees a store with no guarded batch.
type plainBackend struct {
	StorageBackend
}

// exportedRecoveryKeyring returns a valid recovery keyring exported from a
// fresh source barrier with recovery keys.
func exportedRecoveryKeyring(t *testing.T) []byte {
	t.Helper()
	ctx := context.Background()
	src := newRecoveryKeyringSource(t)
	if _, err := src.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatal(err)
	}
	blob, err := src.b.ExportRecoveryKeyring(ctx)
	if err != nil {
		t.Fatalf("ExportRecoveryKeyring: %v", err)
	}
	return blob
}

// mutateKeyring decodes blob, lets edit change its sealed record and its
// recovery wrap, and encodes the result.
func mutateKeyring(t *testing.T, blob []byte, edit func(sealed *SealedRootKey, wrapped *wrappedRootKey)) []byte {
	t.Helper()
	var k recoveryKeyring
	if err := json.Unmarshal(blob, &k); err != nil {
		t.Fatal(err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(k.Sealed, &sealed); err != nil {
		t.Fatal(err)
	}
	var wrapped wrappedRootKey
	if err := json.Unmarshal(k.Recovery, &wrapped); err != nil {
		t.Fatal(err)
	}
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

func newKeyringDestination(t *testing.T) *StorageBarrier {
	t.Helper()
	dst, err := NewStorageBarrier(testLogger(), NewMemoryBackend(), BarrierConfig{RootKeyPath: "tenant/root-key"}, testSoftwareStrategy(t))
	if err != nil {
		t.Fatal(err)
	}
	return dst
}

// assertNothingImported fails when dst's backend holds either record a
// keyring import writes.
func assertNothingImported(t *testing.T, name string, dst *StorageBarrier) {
	t.Helper()
	ctx := context.Background()
	for _, p := range []string{dst.config.RootKeyPath, dst.wrappedKeyPath(DomainRecovery)} {
		if ok, err := dst.base.Exists(ctx, p); err != nil || ok {
			t.Fatalf("%s: record %s persisted by a refused import (exists=%v, err %v)", name, p, ok, err)
		}
	}
}

// Every malformed part of a keyring is refused by the import with nothing
// written: a sealed record or recovery wrap that does not decode, a record of
// the Shamir strategy, and a wrap whose roster is unreadable or belongs to
// another quorum domain.
func TestRecoveryKeyring_ImportRefusesEachMalformedPart(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	unsealRoster, _, err := encodeRoster(fixtureRoster(t, DomainUnseal))
	if err != nil {
		t.Fatal(err)
	}
	var k recoveryKeyring
	if err := json.Unmarshal(blob, &k); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		blob []byte
		want error
	}{
		{"nil", nil, ErrImportSealedBlobNil},
		{"wrong-version", []byte(`{"version":2,"sealed":{},"recovery":{}}`), ErrRecoveryKeyringInvalid},
		{"sealed-not-object", []byte(`{"version":1,"sealed":"x","recovery":` + string(k.Recovery) + `}`), ErrRecoveryKeyringInvalid},
		{"recovery-not-object", []byte(`{"version":1,"sealed":` + string(k.Sealed) + `,"recovery":"x"}`), ErrRecoveryKeyringInvalid},
		{"epoch-unknown", mutateKeyring(t, blob, func(s *SealedRootKey, _ *wrappedRootKey) { s.KnownEpochs = nil }), ErrRecoveryKeyringInvalid},
		{"short-salt", mutateKeyring(t, blob, func(s *SealedRootKey, _ *wrappedRootKey) { s.Salt = s.Salt[:8] }), ErrRecoveryKeyringInvalid},
		{"shamir", mutateKeyring(t, blob, func(s *SealedRootKey, _ *wrappedRootKey) { s.Strategy = StrategyShamir }), ErrImportSealedBlobShamir},
		{"wrap-version", mutateKeyring(t, blob, func(_ *SealedRootKey, w *wrappedRootKey) { w.Version++ }), ErrRecoveryKeyringInvalid},
		{"other-domain-roster", mutateKeyring(t, blob, func(_ *SealedRootKey, w *wrappedRootKey) { w.Roster = unsealRoster }), ErrRecoveryKeyringInvalid},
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
	junk := mutateKeyring(t, blob, func(_ *SealedRootKey, w *wrappedRootKey) { w.Roster = json.RawMessage(`"junk"`) })
	var rerr *InvalidRosterError
	if err := dst.ImportRecoveryKeyring(ctx, junk); !errors.As(err, &rerr) {
		t.Fatalf("junk roster: import = %v, want *InvalidRosterError", err)
	}
	assertNothingImported(t, "junk roster", dst)
}

// A barrier that already holds a recovery wrap, though no root key, is
// initialized: the import refuses rather than pairing a new root key with a
// wrap it did not write.
func TestRecoveryKeyring_ImportRefusesAnExistingRecoveryWrap(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)
	dst := newKeyringDestination(t)
	if err := dst.base.Put(ctx, dst.wrappedKeyPath(DomainRecovery), []byte("existing wrap")); err != nil {
		t.Fatal(err)
	}
	if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("import over an existing wrap = %v, want ErrAlreadyInitialized", err)
	}
	if v, err := dst.base.Get(ctx, dst.wrappedKeyPath(DomainRecovery)); err != nil || string(v) != "existing wrap" {
		t.Fatalf("existing wrap = %q, %v; want it untouched", v, err)
	}
	if ok, _ := dst.base.Exists(ctx, dst.config.RootKeyPath); ok {
		t.Fatal("a refused import wrote a root key")
	}
}

// A storage failure at any step of the import returns that failure, and a
// root-key write that fails or loses a race takes back the recovery wrap
// written before it.
func TestRecoveryKeyring_ImportStorageFailures(t *testing.T) {
	ctx := context.Background()
	blob := exportedRecoveryKeyring(t)

	dst := newKeyringDestination(t)
	real := dst.base
	dst.base = keyringFaultBackend{StorageBackend: real, existsErr: errKeyringExists}
	if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, errKeyringExists) {
		t.Fatalf("exists failure: import = %v", err)
	}

	dst = newKeyringDestination(t)
	real = dst.base
	dst.base = keyringFaultBackend{StorageBackend: real, putIfAbsentKey: dst.wrappedKeyPath(DomainRecovery), putErr: errKeyringPut}
	if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, errKeyringPut) {
		t.Fatalf("wrap write failure: import = %v", err)
	}
	dst.base = real
	assertNothingImported(t, "wrap write failure", dst)

	dst = newKeyringDestination(t)
	real = dst.base
	dst.base = keyringFaultBackend{StorageBackend: real, putIfAbsentKey: dst.wrappedKeyPath(DomainRecovery)}
	if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, ErrAlreadyInitialized) {
		t.Fatalf("wrap lost a race: import = %v, want ErrAlreadyInitialized", err)
	}

	for name, putErr := range map[string]error{"failed": errKeyringPut, "lost-race": nil} {
		dst = newKeyringDestination(t)
		real = dst.base
		dst.base = keyringFaultBackend{StorageBackend: real, putIfAbsentKey: dst.config.RootKeyPath, putErr: putErr}
		want := putErr
		if want == nil {
			want = ErrAlreadyInitialized
		}
		if err := dst.ImportRecoveryKeyring(ctx, blob); !errors.Is(err, want) {
			t.Fatalf("root-key write %s: import = %v, want %v", name, err, want)
		}
		dst.base = real
		assertNothingImported(t, "root-key write "+name, dst)
	}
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
		"batch fails":     {func(k *keyringFaultBackend, _ *StorageBarrier) { k.swapErr = errKeyringBatch }, errKeyringBatch},
		"guards changed":  {func(k *keyringFaultBackend, _ *StorageBarrier) { k.notSwapped = true }, ErrRecoveryKeyringReplaceConflict},
	}
	for name, f := range faults {
		dst := staleSealedBarrier(t)
		real := dst.base
		batch, ok := real.(guardedBatchBackend)
		if !ok {
			t.Fatal("test precondition: the fixture's backend applies guarded batches")
		}
		k := keyringFaultBackend{StorageBackend: real, batch: batch}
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

// The export refuses a sealed barrier, a root-key record that does not
// decode or is of the Shamir strategy, and a failed read of either record.
func TestRecoveryKeyring_ExportRefusals(t *testing.T) {
	ctx := context.Background()
	withKeys := func() *StorageBarrier {
		src := newRecoveryKeyringSource(t)
		if _, err := src.b.GenerateRecoveryKeys(ctx, 2, ""); err != nil {
			t.Fatal(err)
		}
		return src.b
	}

	b := withKeys()
	if err := b.Seal(); err != nil {
		t.Fatal(err)
	}
	if blob, err := b.ExportRecoveryKeyring(ctx); err == nil || blob != nil {
		t.Fatalf("export from a sealed barrier = %d bytes, %v; want a refusal", len(blob), err)
	}

	b = withKeys()
	if err := b.base.Put(ctx, b.config.RootKeyPath, []byte("{")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.ExportRecoveryKeyring(ctx); !errors.Is(err, ErrCorruptRootKey) {
		t.Fatalf("corrupt root key: export = %v, want ErrCorruptRootKey", err)
	}

	b = withKeys()
	raw, err := b.base.Get(ctx, b.config.RootKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	var sealed SealedRootKey
	if err := json.Unmarshal(raw, &sealed); err != nil {
		t.Fatal(err)
	}
	sealed.Strategy = StrategyShamir
	if raw, err = json.Marshal(&sealed); err != nil {
		t.Fatal(err)
	}
	if err := b.base.Put(ctx, b.config.RootKeyPath, raw); err != nil {
		t.Fatal(err)
	}
	if _, err := b.ExportRecoveryKeyring(ctx); !errors.Is(err, ErrImportSealedBlobShamir) {
		t.Fatalf("shamir root key: export = %v, want ErrImportSealedBlobShamir", err)
	}

	b = withKeys()
	real := b.base
	b.base = keyringFaultBackend{StorageBackend: real, getErrKey: b.config.RootKeyPath}
	if _, err := b.ExportRecoveryKeyring(ctx); !errors.Is(err, errKeyringGet) {
		t.Fatalf("root-key read failure: export = %v", err)
	}
}
