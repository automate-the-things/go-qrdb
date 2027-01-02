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
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/stretchr/testify/require"
)

var (
	errRecordRefused = errors.New("record refused")
	errRecordStore   = errors.New("record store fault")
	// errRecordSwapLost makes recordStore's compare-and-swap report a guard
	// that no longer holds.
	errRecordSwapLost = errors.New("swap lost")
)

// recordKeeper is a small keeper for the tests of this package, which cannot
// import pkg/tenant's: its record is the digest and the MAC of tenant and
// digest.
type recordKeeper struct{}

type recordKeeperRecord struct{ Digest, MAC []byte }

func (recordKeeper) New(_ context.Context, tenantID string, prev []byte, prevMAC sealhook.RecordMAC, digest []byte, mac sealhook.RecordMAC) ([]byte, error) {
	if prev != nil {
		if _, err := openKeeperRecord(tenantID, prev, prevMAC); err != nil {
			return nil, err
		}
	}
	sum, err := mac(append([]byte(tenantID), digest...))
	if err != nil {
		return nil, err
	}
	return json.Marshal(recordKeeperRecord{Digest: digest, MAC: sum})
}

func (recordKeeper) Check(tenantID string, record, digest []byte, mac sealhook.RecordMAC) error {
	r, err := openKeeperRecord(tenantID, record, mac)
	if err != nil {
		return err
	}
	if !bytes.Equal(r.Digest, digest) {
		return errRecordRefused
	}
	return nil
}

func openKeeperRecord(tenantID string, record []byte, mac sealhook.RecordMAC) (r recordKeeperRecord, err error) {
	if err := json.Unmarshal(record, &r); err != nil {
		return r, errRecordRefused
	}
	want, err := mac(append([]byte(tenantID), r.Digest...))
	if err != nil {
		return r, err
	}
	if !bytes.Equal(want, r.MAC) {
		return r, errRecordRefused
	}
	return r, nil
}

// recordStore is a memory backend whose single calls a test can fail. fault is
// asked before each call; "swap-landed" is asked after a swap was applied.
type recordStore struct {
	*MemoryBackend
	fault atomic.Pointer[func(op, key string) error]
}

func (s *recordStore) ask(op, key string) error {
	if f := s.fault.Load(); f != nil {
		return (*f)(op, key)
	}
	return nil
}

// failOn fails every op on key with err until heal.
func (s *recordStore) failOn(op, key string, err error) {
	f := func(o, k string) error {
		if o == op && k == key {
			return err
		}
		return nil
	}
	s.fault.Store(&f)
}

func (s *recordStore) heal() { s.fault.Store(nil) }

func (s *recordStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := s.ask("get", key); err != nil {
		return nil, err
	}
	return s.MemoryBackend.Get(ctx, key)
}

func (s *recordStore) Exists(ctx context.Context, key string) (bool, error) {
	if err := s.ask("exists", key); err != nil {
		return false, err
	}
	return s.MemoryBackend.Exists(ctx, key)
}

func (s *recordStore) Put(ctx context.Context, key string, data []byte) error {
	if err := s.ask("put", key); err != nil {
		return err
	}
	return s.MemoryBackend.Put(ctx, key, data)
}

func (s *recordStore) Delete(ctx context.Context, key string) error {
	if err := s.ask("delete", key); err != nil {
		return err
	}
	return s.MemoryBackend.Delete(ctx, key)
}

func (s *recordStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := s.ask("swap", key); err != nil {
		if errors.Is(err, errRecordSwapLost) {
			return false, nil
		}
		return false, err
	}
	swapped, err := s.MemoryBackend.CompareAndSwap(ctx, key, expected, next)
	return swapped, errors.Join(err, s.ask("swap-landed", key))
}

const (
	recordRootKey = "root-key"
	recordPath    = recordRootKey + bootstrapRecordSuffix
	recordPending = recordRootKey + bootstrapRecordPendingSuffix
)

func keepTestRecords(b *StorageBarrier) {
	b.records.Store(&bootstrapRecords{tenantID: "acme", keeper: recordKeeper{}})
}

// openedRootKey returns the open barrier's root key in protected memory.
func openedRootKey(t *testing.T, b *StorageBarrier) *secure.Buffer {
	t.Helper()
	buf, err := b.masterKeyBuffer(t.Context())
	require.NoError(t, err)
	t.Cleanup(buf.Destroy)
	return buf
}

func recordCreds(t *testing.T, passphrase string) Credentials {
	t.Helper()
	return MustCredentials(t.Context(), []byte(passphrase))
}

// recordBarrier returns a barrier over store that keeps a record. A second one
// over the same store is the node after a restart.
func recordBarrier(t *testing.T, store *recordStore, strategy SealingStrategy) *StorageBarrier {
	t.Helper()
	b, err := NewStorageBarrier(testLogger(), store, BarrierConfig{RootKeyPath: recordRootKey}, strategy)
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	keepTestRecords(b)
	return b
}

// newRecordedBarrier returns a passphrase barrier initialized with "pw".
func newRecordedBarrier(t *testing.T) (*StorageBarrier, *recordStore) {
	t.Helper()
	store := &recordStore{MemoryBackend: NewMemoryBackend()}
	b := recordBarrier(t, store, NewDeferredSoftwareStrategy())
	require.NoError(t, b.Initialize(t.Context(), recordCreds(t, "pw")))
	requireStored(t, store, recordPath, true)
	return b, store
}

// storedValue returns what store holds at key.
func storedValue(t *testing.T, store StorageBackend, key string) []byte {
	t.Helper()
	v, err := store.Get(t.Context(), key)
	require.NoError(t, err)
	return v
}

// requireRecordSettled fails unless the store holds one record, no pending
// one, and that record matches the stored key under open barrier b.
func requireRecordSettled(t *testing.T, b *StorageBarrier, store StorageBackend) {
	t.Helper()
	ctx := t.Context()
	requireStored(t, store, recordPath, true)
	requireStored(t, store, recordPending, false)
	sealed, err := b.persistedRootKey(ctx)
	require.NoError(t, err)
	require.NotNil(t, sealed)
	digest, err := b.storedSealedKeyDigest(ctx, sealed)
	require.NoError(t, err)
	mac := func(data []byte) ([]byte, error) { return b.RecordMAC(ctx, data) }
	require.NoError(t, recordKeeper{}.Check("acme", storedValue(t, store, recordPath), digest, mac))
}

func requireStaysSealed(t *testing.T, b *StorageBarrier) {
	t.Helper()
	require.True(t, b.IsSealed())
	require.True(t, b.barrier.IsSealed(), "the epoch barrier was left open")
	_, err := b.RecordMAC(t.Context(), []byte("x"))
	require.ErrorIs(t, err, ErrSealed)
}

func TestStorageBarrier_RecordMAC_DiffersPerKey_RefusedWhileSealed(t *testing.T) {
	ctx := t.Context()
	a, other := newUnsealedStorageBarrier(t), newUnsealedStorageBarrier(t)

	macA, err := a.RecordMAC(ctx, []byte("record"))
	require.NoError(t, err)
	require.Len(t, macA, 32)
	again, err := a.RecordMAC(ctx, []byte("record"))
	require.NoError(t, err)
	require.Equal(t, macA, again)

	otherData, err := a.RecordMAC(ctx, []byte("record2"))
	require.NoError(t, err)
	require.NotEqual(t, macA, otherData)
	otherKey, err := other.RecordMAC(ctx, []byte("record"))
	require.NoError(t, err)
	require.NotEqual(t, macA, otherKey, "two barriers must not share a MAC key")
	fingerprint, err := a.KeyFingerprint(ctx)
	require.NoError(t, err)
	require.NotEqual(t, []byte(fingerprint), macA)

	require.NoError(t, a.Seal())
	_, err = a.RecordMAC(ctx, []byte("record"))
	require.ErrorIs(t, err, ErrSealed)

	require.NoError(t, a.Unseal(ctx, recordCreds(t, "pw")))
	again, err = a.RecordMAC(ctx, []byte("record"))
	require.NoError(t, err)
	require.Equal(t, macA, again, "the MAC key must survive a seal and an unseal")
}

// The digest covers what only a re-wrap changes. What an unseal, a failed
// unseal or a rotation rewrites is left out, or the record would not outlive
// the first of them.
func TestSealedKeyDigest_CoversTheWrappingOnly(t *testing.T) {
	base := func() *SealedRootKey {
		return &SealedRootKey{Strategy: StrategyPassphrase, Version: 1, Salt: []byte("salt"), Ciphertext: []byte("ct"),
			Metadata: []byte("md"), Nonce: []byte("nonce"), CreatedAt: time.Unix(100, 5)}
	}
	want := sealedKeyDigest(base(), []byte("wrapped"))
	require.Equal(t, want, sealedKeyDigest(base(), []byte("wrapped")))
	require.NotEqual(t, want, sealedKeyDigest(base(), []byte("wrappee")))
	require.NotEqual(t, want, sealedKeyDigest(base(), nil))

	for name, edit := range map[string]func(*SealedRootKey){
		"strategy":         func(s *SealedRootKey) { s.Strategy = StrategyShamir },
		"version":          func(s *SealedRootKey) { s.Version++ },
		"salt":             func(s *SealedRootKey) { s.Salt = []byte("tlas") },
		"ciphertext":       func(s *SealedRootKey) { s.Ciphertext = []byte("tc") },
		"metadata":         func(s *SealedRootKey) { s.Metadata = []byte("dm") },
		"nonce":            func(s *SealedRootKey) { s.Nonce = []byte("ecnon") },
		"hardware payload": func(s *SealedRootKey) { s.HardwarePayload = []byte("tpm") },
		"kdf version":      func(s *SealedRootKey) { s.KDFVersion++ },
		"hkdf version":     func(s *SealedRootKey) { s.HKDFVersion++ },
		"algorithm":        func(s *SealedRootKey) { s.Algorithm++ },
		"threshold":        func(s *SealedRootKey) { s.ShamirThreshold++ },
		"total":            func(s *SealedRootKey) { s.ShamirTotal++ },
		"created":          func(s *SealedRootKey) { s.CreatedAt = s.CreatedAt.Add(1) },
		"moved boundary":   func(s *SealedRootKey) { s.Ciphertext, s.Metadata = []byte("ctm"), []byte("d") },
	} {
		s := base()
		edit(s)
		require.NotEqual(t, want, sealedKeyDigest(s, []byte("wrapped")), name)
	}
	for name, edit := range map[string]func(*SealedRootKey){
		"epoch":           func(s *SealedRootKey) { s.Epoch++ },
		"load generation": func(s *SealedRootKey) { s.LoadGeneration++ },
		"state mac":       func(s *SealedRootKey) { s.StateMAC = []byte("mac") },
		"failed attempts": func(s *SealedRootKey) { s.FailedAttempts++ },
		"last failure":    func(s *SealedRootKey) { s.LastFailedUnixNano++ },
		"time zone":       func(s *SealedRootKey) { s.CreatedAt = s.CreatedAt.In(time.FixedZone("x", 3600)) },
	} {
		s := base()
		edit(s)
		require.Equal(t, want, sealedKeyDigest(s, []byte("wrapped")), name)
	}
}

func TestBootstrapRecord_OutlivesRotationsAndUnseals(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	record := storedValue(t, store, recordPath)

	_, err := b.barrier.Rotate(ctx)
	require.NoError(t, err)
	require.NoError(t, b.Seal())
	require.Error(t, b.Unseal(ctx, recordCreds(t, "wrong")))
	requireStaysSealed(t, b)

	b = recordBarrier(t, store, NewDeferredSoftwareStrategy())
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireRecordSettled(t, b, store)
	require.Equal(t, record, storedValue(t, store, recordPath))
}

func TestBootstrapRecord_ChangePassword(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	before := storedValue(t, store, recordPath)

	require.NoError(t, b.ChangePassword(ctx, recordCreds(t, "pw"), recordCreds(t, "pw2")))
	requireRecordSettled(t, b, store)
	require.NotEqual(t, before, storedValue(t, store, recordPath))

	// The record of the old wrapping is refused beside the new one.
	require.NoError(t, store.Put(ctx, recordPath, before))
	b = recordBarrier(t, store, NewDeferredSoftwareStrategy())
	require.ErrorIs(t, b.Unseal(ctx, recordCreds(t, "pw2")), errRecordRefused)
	requireStaysSealed(t, b)
}

// A change that fails leaves the old passphrase and its record in force.
func TestBootstrapRecord_ChangePasswordFails(t *testing.T) {
	for name, tc := range map[string]struct {
		op, key   string
		err, want error
	}{
		"swap lost":                  {"swap", recordRootKey, errRecordSwapLost, ErrPassphraseChangeConflict},
		"swap error":                 {"swap", recordRootKey, errRecordStore, errRecordStore},
		"pending record not written": {"put", recordPending, errRecordStore, errRecordStore},
		"pending record not read":    {"get", recordPending, errRecordStore, errRecordStore},
		"record not read":            {"get", recordPath, errRecordStore, errRecordStore},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			b, store := newRecordedBarrier(t)
			before := storedValue(t, store, recordPath)
			store.failOn(tc.op, tc.key, tc.err)
			require.ErrorIs(t, b.ChangePassword(ctx, recordCreds(t, "pw"), recordCreds(t, "pw2")), tc.want)
			store.heal()

			b = recordBarrier(t, store, NewDeferredSoftwareStrategy())
			require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
			requireRecordSettled(t, b, store)
			require.Equal(t, before, storedValue(t, store, recordPath))
		})
	}
}

// A tampered record is not signed again by a re-wrap.
func TestBootstrapRecord_ChangePasswordRefusesATamperedRecord(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	key := storedValue(t, store, recordRootKey)
	require.NoError(t, store.Put(ctx, recordPath, []byte(`{"Digest":"eA==","MAC":"eA=="}`)))

	require.ErrorIs(t, b.ChangePassword(ctx, recordCreds(t, "pw"), recordCreds(t, "pw2")), errRecordRefused)
	require.Equal(t, key, storedValue(t, store, recordRootKey))
	requireStored(t, store, recordPending, false)
}

// The write of the new key landed and its caller saw an error, or the process
// stopped before the record was moved: the next unseal settles the record.
func TestBootstrapRecord_PendingRecordSettledAtUnseal(t *testing.T) {
	for name, tc := range map[string]struct {
		op, key string
		want    error
	}{
		"swap landed behind an error": {"swap-landed", recordRootKey, errRecordStore},
		"record not moved into place": {"put", recordPath, nil},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			b, store := newRecordedBarrier(t)
			before := storedValue(t, store, recordPath)
			store.failOn(tc.op, tc.key, errRecordStore)
			require.ErrorIs(t, b.ChangePassword(ctx, recordCreds(t, "pw"), recordCreds(t, "pw2")), tc.want)
			store.heal()
			requireStored(t, store, recordPending, true)
			require.Equal(t, before, storedValue(t, store, recordPath))

			// A store that still refuses the move keeps the tenant sealed.
			b = recordBarrier(t, store, NewDeferredSoftwareStrategy())
			store.failOn("put", recordPath, errRecordStore)
			require.ErrorIs(t, b.Unseal(ctx, recordCreds(t, "pw2")), errRecordStore)
			requireStaysSealed(t, b)
			store.heal()

			b = recordBarrier(t, store, NewDeferredSoftwareStrategy())
			require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw2")))
			requireRecordSettled(t, b, store)
		})
	}
}

// A second re-wrap first settles the record the one before it left pending.
func TestBootstrapRecord_SecondRewrapSettlesThePendingRecord(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	store.failOn("put", recordPath, errRecordStore)
	require.NoError(t, b.ChangePassword(ctx, recordCreds(t, "pw"), recordCreds(t, "pw2")))
	require.ErrorIs(t, b.ChangePassword(ctx, recordCreds(t, "pw2"), recordCreds(t, "pw3")), errRecordStore)
	store.heal()
	requireStored(t, store, recordPending, true)

	// This swap is lost after the earlier record was settled.
	store.failOn("swap", recordRootKey, errRecordSwapLost)
	require.ErrorIs(t, b.ChangePassword(ctx, recordCreds(t, "pw2"), recordCreds(t, "pw3")), ErrPassphraseChangeConflict)
	store.heal()
	b2 := recordBarrier(t, store, NewDeferredSoftwareStrategy())
	require.NoError(t, b2.Unseal(ctx, recordCreds(t, "pw2")))
	requireRecordSettled(t, b2, store)

	require.NoError(t, b2.ChangePassword(ctx, recordCreds(t, "pw2"), recordCreds(t, "pw3")))
	requireRecordSettled(t, b2, store)
}

// A pending record that cannot be deleted does not fail the unseal: it is
// accepted only beside the key it names.
func TestBootstrapRecord_StalePendingRecordThatStays(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	require.NoError(t, b.Seal())
	require.NoError(t, store.Put(ctx, recordPending, []byte("{}")))
	store.failOn("delete", recordPending, errRecordStore)
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireStored(t, store, recordPending, true)
	store.heal()
	require.NoError(t, b.Seal())
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireRecordSettled(t, b, store)
}

// A pending record alone is checked as the record is: deleting the record
// beside it does not turn the check off.
func TestBootstrapRecord_LonePendingRecordRefused(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	require.NoError(t, b.Seal())
	require.NoError(t, store.Put(ctx, recordPending, []byte("{}")))
	require.NoError(t, store.Delete(ctx, recordPath))
	require.ErrorIs(t, b.Unseal(ctx, recordCreds(t, "pw")), errRecordRefused)
	requireStaysSealed(t, b)
}

func TestBootstrapRecord_MissingRecordWrittenAtUnseal(t *testing.T) {
	ctx := t.Context()
	b, store := newRecordedBarrier(t)
	require.NoError(t, b.Seal())
	require.NoError(t, store.Delete(ctx, recordPath))

	store.failOn("put", recordPath, errRecordStore)
	require.ErrorIs(t, b.Unseal(ctx, recordCreds(t, "pw")), errRecordStore)
	requireStaysSealed(t, b)
	store.heal()
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireRecordSettled(t, b, store)
}

// A record that cannot be read refuses the unseal, and the tenant opens once
// the store answers again.
func TestBootstrapRecord_UnreadableRecordRefusesUnseal(t *testing.T) {
	for _, key := range []string{recordPath, recordPending} {
		t.Run(key, func(t *testing.T) {
			ctx := t.Context()
			b, store := newRecordedBarrier(t)
			require.NoError(t, b.Seal())
			store.failOn("get", key, errRecordStore)
			require.ErrorIs(t, b.Unseal(ctx, recordCreds(t, "pw")), errRecordStore)
			requireStaysSealed(t, b)
			store.heal()
			require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
			requireRecordSettled(t, b, store)
		})
	}
}

// An initialization that could not write its record leaves the barrier
// initialized and sealed, and the next unseal writes it.
func TestBootstrapRecord_InitializeCannotWriteTheRecord(t *testing.T) {
	ctx := t.Context()
	store := &recordStore{MemoryBackend: NewMemoryBackend()}
	b := recordBarrier(t, store, NewDeferredSoftwareStrategy())
	store.failOn("put", recordPath, errRecordStore)
	require.ErrorIs(t, b.Initialize(ctx, recordCreds(t, "pw")), errRecordStore)
	requireStaysSealed(t, b)
	store.heal()
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireRecordSettled(t, b, store)
}

// A no-encryption barrier has no record. One beside it was left by a key the
// store no longer holds: an initialization removes it, an unseal refuses it.
func TestBootstrapRecord_NoEncryption(t *testing.T) {
	ctx := t.Context()
	store := &recordStore{MemoryBackend: NewMemoryBackend()}
	require.NoError(t, store.Put(ctx, recordPath, []byte("{}")))
	b := recordBarrier(t, store, NewNoneStrategy())
	require.NoError(t, b.Initialize(ctx, Credentials{}))
	requireStored(t, store, recordPath, false)
	require.NoError(t, b.Seal())
	require.NoError(t, b.Unseal(ctx, Credentials{}))
	requireStored(t, store, recordPath, false)

	require.NoError(t, b.Seal())
	require.NoError(t, store.Put(ctx, recordPath, []byte("{}")))
	require.ErrorIs(t, b.Unseal(ctx, Credentials{}), quicraftseal.ErrNoRootKeyAvailable)
	requireStaysSealed(t, b)
}

// newRecordedShamirBarrier returns a 2-of-3 Shamir fixture that keeps a
// record, not yet initialized.
func newRecordedShamirBarrier(t *testing.T) (*holderFixture, *recordStore) {
	t.Helper()
	strategy, err := NewShamirStrategy(2, 3)
	require.NoError(t, err)
	store := &recordStore{MemoryBackend: NewMemoryBackend()}
	b, err := NewStorageBarrier(testLogger(), store, BarrierConfig{
		RootKeyPath: recordRootKey,
		Shamir:      &ShamirConfig{Threshold: 2, TotalShares: 3},
	}, strategy)
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	keepTestRecords(b)
	f := &holderFixture{t: t, b: b, dist: newCaptureDistributor(holderNames(3)...), verifier: newTestVerifier()}
	b.SetCeremonyDistributor(f.dist)
	b.SetHolderVerifier(f.verifier)
	return f, store
}

func TestBootstrapRecord_Shamir(t *testing.T) {
	ctx := t.Context()
	f, store := newRecordedShamirBarrier(t)
	_, err := f.b.InitializeShamir(ctx, "")
	require.NoError(t, err)
	requireRecordSettled(t, f.b, store)
	first := storedValue(t, store, recordPath)

	f.sealWith("h1", "h2")
	require.True(t, f.quorum(DomainUnseal, OpUnseal, "h2", "h3").Complete)
	requireRecordSettled(t, f.b, store)

	// A new split wraps the same key anew, and the record moves with it.
	_, err = f.b.redistribute(ctx, DomainUnseal, openedRootKey(t, f.b), 2, "", nil, 0)
	require.NoError(t, err)
	requireRecordSettled(t, f.b, store)
	require.NotEqual(t, first, storedValue(t, store, recordPath))
	f.sealWith("h1", "h3")
	require.True(t, f.quorum(DomainUnseal, OpUnseal, "h1", "h2").Complete)
	requireRecordSettled(t, f.b, store)

	// The first split's record is refused at a full quorum.
	f.sealWith("h1", "h3")
	require.NoError(t, store.Put(ctx, recordPath, first))
	_, err = f.submit(DomainUnseal, OpUnseal, "h1")
	require.NoError(t, err)
	_, err = f.submit(DomainUnseal, OpUnseal, "h2")
	require.ErrorIs(t, err, errRecordRefused)
	requireStaysSealed(t, f.b)
}

// A Shamir key no holder has a share of is withdrawn when the record of an
// earlier key cannot be removed: the barrier can be initialized again.
func TestBootstrapRecord_ShamirInitializeCannotRemoveAnOldRecord(t *testing.T) {
	ctx := t.Context()
	f, store := newRecordedShamirBarrier(t)
	require.NoError(t, store.Put(ctx, recordPath, []byte("{}")))
	store.failOn("delete", recordPath, errRecordStore)
	_, err := f.b.InitializeShamir(ctx, "")
	require.ErrorIs(t, err, errRecordStore)
	requireStaysSealed(t, f.b)
	requireStored(t, store, recordRootKey, false)
	store.heal()

	_, err = f.b.InitializeShamir(ctx, "")
	require.NoError(t, err)
	requireRecordSettled(t, f.b, store)
}

func TestPutWrappedRootKey_NeedsTheStoredKey(t *testing.T) {
	ctx := t.Context()
	f, store := newRecordedShamirBarrier(t)
	_, err := f.b.InitializeShamir(ctx, "")
	require.NoError(t, err)
	root := openedRootKey(t, f.b)

	store.failOn("exists", recordRootKey, errRecordStore)
	require.ErrorIs(t, f.b.putWrappedRootKey(ctx, DomainUnseal, root, []byte("w")), errRecordStore)
	store.heal()
	require.NoError(t, store.Delete(ctx, recordRootKey))
	require.ErrorIs(t, f.b.putWrappedRootKey(ctx, DomainUnseal, root, []byte("w")), ErrNotInitialized)
}

// newRecordedMigration returns a source barrier that encrypts under a system
// barrier and keeps a record.
func newRecordedMigration(t *testing.T) (*StorageBarrier, *recordStore) {
	t.Helper()
	sys, _ := newNoneBarrier(t)
	t.Cleanup(func() { _ = sys.Close() })
	store := &recordStore{MemoryBackend: NewMemoryBackend()}
	src := recordBarrier(t, store, NewSystemBarrierStrategy(sys))
	require.NoError(t, src.Initialize(t.Context(), Credentials{}))
	requireRecordSettled(t, src, store)
	return src, store
}

func mintPassphraseSibling(t *testing.T, src *StorageBarrier) *StorageBarrier {
	t.Helper()
	sib, err := src.MintKeyedSibling(t.Context(), ".migrating", NewDeferredSoftwareStrategy(), recordCreds(t, "pw"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sib.Close() })
	return sib
}

func TestBootstrapRecord_AdoptedKey(t *testing.T) {
	ctx := t.Context()
	src, store := newRecordedMigration(t)
	before := storedValue(t, store, recordPath)
	sib := mintPassphraseSibling(t, src)

	// The commit's write fails: the source's key and its record stay.
	store.failOn("put", recordRootKey, errRecordStore)
	require.ErrorIs(t, src.AdoptMigratedRootKey(ctx, sib), errRecordStore)
	store.heal()
	require.Equal(t, before, storedValue(t, store, recordPath))

	// The record cannot be read: nothing is committed.
	key := storedValue(t, store, recordRootKey)
	store.failOn("get", recordPath, errRecordStore)
	require.ErrorIs(t, src.AdoptMigratedRootKey(ctx, sib), errRecordStore)
	store.heal()
	require.Equal(t, key, storedValue(t, store, recordRootKey))

	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib))
	requireRecordSettled(t, sib2Canonical(sib, src), store)
	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib), "the same target adopted again")

	b := recordBarrier(t, store, NewDeferredSoftwareStrategy())
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireRecordSettled(t, b, store)
}

// A tool without a keeper cannot make the adopted key's record. It removes the
// replaced key's before it commits, and the next unseal writes the new one.
func TestBootstrapRecord_AdoptedWithoutAKeeper(t *testing.T) {
	ctx := t.Context()
	src, store := newRecordedMigration(t)
	sib := mintPassphraseSibling(t, src)
	src.records.Store(nil)
	key := storedValue(t, store, recordRootKey)

	store.failOn("delete", recordPath, errRecordStore)
	require.ErrorIs(t, src.AdoptMigratedRootKey(ctx, sib), errRecordStore)
	require.Equal(t, key, storedValue(t, store, recordRootKey))
	store.heal()

	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib))
	requireStored(t, store, recordPath, false)
	b := recordBarrier(t, store, NewDeferredSoftwareStrategy())
	require.NoError(t, b.Unseal(ctx, recordCreds(t, "pw")))
	requireRecordSettled(t, b, store)
}

func TestBootstrapRecord_AdoptedShamirKey(t *testing.T) {
	ctx := t.Context()
	src, store := newRecordedMigration(t)
	src.SetCeremonyDistributor(newCaptureDistributor("h1", "h2", "h3"))
	sib, _, err := src.MintKeyedShamirSibling(ctx, ".migrating", 2, 3)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sib.Close() })
	require.NoError(t, src.AdoptMigratedRootKey(ctx, sib))
	requireRecordSettled(t, sib2Canonical(sib, src), store)
}

// sib2Canonical returns a view that reads the source's canonical key paths and
// takes MACs under the adopted sibling's key.
func sib2Canonical(sib, src *StorageBarrier) *StorageBarrier {
	sib.config.RootKeyPath = src.config.RootKeyPath
	sib.base = src.base
	return sib
}

func TestBootstrapRecord_RemovedWithTheKey(t *testing.T) {
	t.Run("delete", func(t *testing.T) {
		ctx := t.Context()
		b, store := newRecordedBarrier(t)
		require.NoError(t, store.Put(ctx, recordPending, []byte("{}")))
		require.NoError(t, b.Seal())
		store.failOn("delete", recordPath, errRecordStore)
		require.ErrorIs(t, b.DeleteRootKey(ctx), errRecordStore)
		store.heal()
		require.NoError(t, b.DeleteRootKey(ctx))
		requireStored(t, store, recordPath, false)
		requireStored(t, store, recordPending, false)
	})
	t.Run("replace recovery keyring", func(t *testing.T) {
		ctx := t.Context()
		b := staleSealedBarrier(t)
		for _, key := range []string{b.bootstrapRecordPath(), b.bootstrapRecordPendingPath()} {
			require.NoError(t, b.base.Put(ctx, key, []byte("{}")))
		}
		require.NoError(t, b.ReplaceRecoveryKeyring(ctx, exportedRecoveryKeyring(t)))
		requireStored(t, b.base, b.bootstrapRecordPath(), false)
		requireStored(t, b.base, b.bootstrapRecordPendingPath(), false)
	})
}

// A keeper set on a running registry checks the tenants already open, and a
// tenant registered later has it from the start.
func TestKeepBootstrapRecords_ChecksOpenTenants(t *testing.T) {
	ctx := t.Context()
	reg := newTestRegistry(t)
	good, bad := registerSoftwareShell(t, reg, "good").Barrier(), registerSoftwareShell(t, reg, "bad").Barrier()
	cold := registerSoftwareShell(t, reg, "cold").Barrier()
	for _, id := range []string{"good", "bad"} {
		require.NoError(t, reg.InitializeTenant(ctx, id, Credentials{}))
	}
	requireStored(t, good.base, good.bootstrapRecordPath(), false)
	require.NoError(t, bad.base.Put(ctx, bad.bootstrapRecordPath(), []byte("{}")))

	sealhook.KeepBootstrapRecords(reg, recordKeeper{})
	require.False(t, good.IsSealed())
	requireStored(t, good.base, good.bootstrapRecordPath(), true)
	requireStaysSealed(t, bad)
	require.True(t, cold.IsSealed())
	requireStored(t, cold.base, cold.bootstrapRecordPath(), false)

	later := registerSoftwareShell(t, reg, "later").Barrier()
	require.NoError(t, reg.InitializeTenant(ctx, "later", Credentials{}))
	requireStored(t, later.base, later.bootstrapRecordPath(), true)

	// Without a keeper nothing is checked or written.
	sealhook.KeepBootstrapRecords(reg, nil)
	require.Nil(t, good.records.Load())
	sealhook.KeepBootstrapRecords("not a registry", recordKeeper{})
}

func TestForgetBootstrapRecord(t *testing.T) {
	ctx := t.Context()
	require.ErrorIs(t, sealhook.ForgetBootstrapRecord(ctx, "not a backend", recordRootKey), ErrNilStorageBackend)
	store := &recordStore{MemoryBackend: NewMemoryBackend()}
	require.NoError(t, sealhook.ForgetBootstrapRecord(ctx, store, recordRootKey), "no record to delete")
	require.NoError(t, store.Put(ctx, recordPath, []byte("{}")))
	store.failOn("delete", recordPath, errRecordStore)
	require.ErrorIs(t, sealhook.ForgetBootstrapRecord(ctx, store, recordRootKey), errRecordStore)
	store.heal()
	require.NoError(t, sealhook.ForgetBootstrapRecord(ctx, store, recordRootKey))
	requireStored(t, store, recordPath, false)
}
