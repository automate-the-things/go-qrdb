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

package credentials

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// The credential store encrypts every credential value under its own data
// key (ruling 1362). The data key is kept in the store only wrapped, by a
// KeyWrapper: the software strategy by default, a go-xkms hardware strategy
// when the composition passes one through WithKeyWrapper. Encryption sits
// under every credential operation as a Store decorator (sealedStore), so
// values are ciphertext at rest whatever the barrier under the store does,
// seal.StrategyNone included. There is no second store.

const (
	// KeyringKeyPrefix holds the credential store's key records.
	KeyringKeyPrefix = "__sys:credential-keys/"
	// keyringDataKey is the wrapped data key record.
	keyringDataKey = KeyringKeyPrefix + "data"
	// keyringKEKKey is the default software strategy's key-encryption
	// key, used only when no KeyWrapper was configured.
	keyringKEKKey = KeyringKeyPrefix + "software-kek"
	// keyringFormatKey holds the store's value-format record, written once
	// before its data key is created.
	keyringFormatKey = KeyringKeyPrefix + "format"

	// dataKeySize is the AES-256 data key length.
	dataKeySize = 32
	// gcmNonceSize and gcmTagSize frame a sealAEAD output: the nonce
	// before the ciphertext, the tag after it.
	gcmNonceSize = 12
	gcmTagSize   = 16
	// sealedMagic starts every sealed credential value.
	sealedMagic = "QCK1"
	// sealedAADPrefix binds a sealed value to the key it is stored under,
	// so a value copied to another key does not open.
	sealedAADPrefix = "go-qrdb credential value\x00"

	// StrategySoftwareKeyWrap names the software key-wrap strategy.
	StrategySoftwareKeyWrap = "software"
	// strategyStoredKEK names the default software strategy whose
	// key-encryption key is kept in the store itself.
	strategyStoredKEK = "software-stored-kek"
)

var (
	// ErrInvalidKeyWrapKey reports a software key-encryption key that is
	// not 32 bytes.
	ErrInvalidKeyWrapKey = errors.New("credentials: key-wrap key must be 32 bytes")
	// ErrKeyWrapStrategyMismatch reports a store whose data key was wrapped
	// by another key-wrap strategy than the one configured.
	ErrKeyWrapStrategyMismatch = errors.New("credentials: data key was wrapped by another key-wrap strategy")
	// ErrDataKeyMissing reports a sealed value in a store with no data key.
	ErrDataKeyMissing = errors.New("credentials: sealed credential value but no data key")
	// ErrSealedValueCorrupt reports a sealed value that does not open.
	ErrSealedValueCorrupt = errors.New("credentials: sealed credential value does not open")
)

// KeyWrapper is a key-wrap strategy: it wraps and unwraps the credential
// store's data key. The software strategy (NewSoftwareKeyWrapper) is the
// default; go-xkms hardware strategies (TPM 2.0, PKCS#11, cloud KMS)
// implement the same interface and are passed with WithKeyWrapper.
//
// Every node serving one replicated store must be given a KeyWrapper that
// unwraps the same data key.
type KeyWrapper interface {
	// Name identifies the strategy. It is recorded beside the wrapped key,
	// so a store is never opened with another strategy's wrapper.
	Name() string
	// WrapKey returns dataKey wrapped. It must not retain dataKey.
	WrapKey(ctx context.Context, dataKey []byte) ([]byte, error)
	// UnwrapKey returns the data key WrapKey wrapped.
	UnwrapKey(ctx context.Context, wrapped []byte) ([]byte, error)
}

// WithKeyWrapper sets the key-wrap strategy of the credential store's data
// key. Without it the software strategy is used with a key-encryption key
// kept in the store.
func WithKeyWrapper(w KeyWrapper) Option {
	return func(s *CredentialService) { s.keyWrapper = w }
}

// softwareKeyWrapper wraps the data key with AES-256-GCM under a 32-byte
// key-encryption key.
type softwareKeyWrapper struct {
	name string
	kek  []byte
}

// NewSoftwareKeyWrapper returns the software key-wrap strategy over a
// 32-byte key-encryption key. The key is copied.
func NewSoftwareKeyWrapper(kek []byte) (KeyWrapper, error) {
	return newSoftwareKeyWrapper(StrategySoftwareKeyWrap, kek)
}

func newSoftwareKeyWrapper(name string, kek []byte) (*softwareKeyWrapper, error) {
	if len(kek) != dataKeySize {
		return nil, ErrInvalidKeyWrapKey
	}
	return &softwareKeyWrapper{name: name, kek: bytes.Clone(kek)}, nil
}

func (w *softwareKeyWrapper) Name() string { return w.name }

func (w *softwareKeyWrapper) WrapKey(_ context.Context, dataKey []byte) ([]byte, error) {
	return sealAEAD(w.kek, dataKey, []byte("go-qrdb credential data key"))
}

func (w *softwareKeyWrapper) UnwrapKey(_ context.Context, wrapped []byte) ([]byte, error) {
	return openAEAD(w.kek, wrapped, []byte("go-qrdb credential data key"))
}

// sealAEAD returns nonce || ciphertext of plaintext under the 32-byte key.
// It is AES-256-GCM with the nonce drawn inside the FIPS 140-3 module
// (cipher.NewGCMWithRandomNonce through aesgcm): GODEBUG=fips140=only
// refuses GCM with a caller-chosen nonce. The layout is the 12-byte nonce,
// the ciphertext and the 16-byte tag, as before, so values sealed earlier
// still open.
func sealAEAD(key, plaintext, aad []byte) ([]byte, error) {
	return aesgcm.EncryptWithAAD(key, plaintext, aad)
}

// openAEAD returns the plaintext of a sealAEAD output.
func openAEAD(key, sealed, aad []byte) ([]byte, error) {
	if len(sealed) < gcmNonceSize+gcmTagSize {
		return nil, ErrSealedValueCorrupt
	}
	out, err := aesgcm.DecryptWithAAD(key, sealed, aad)
	if err != nil {
		return nil, ErrSealedValueCorrupt
	}
	return out, nil
}

// keyringRecord is the stored form of the wrapped data key.
type keyringRecord struct {
	Strategy string `json:"strategy"`
	Wrapped  []byte `json:"wrapped"`
}

// sealedKey reports whether key holds a credential value: the current
// value, a retained version, a staged rotation value or a service principal's
// secret.
func sealedKey(key string) bool {
	return strings.HasPrefix(key, credentialPrefix) ||
		strings.HasPrefix(key, VersionKeyPrefix) ||
		strings.HasPrefix(key, StagedKeyPrefix) ||
		strings.HasPrefix(key, ServicePrincipalKeyPrefix)
}

func isSealed(raw []byte) bool { return bytes.HasPrefix(raw, []byte(sealedMagic)) }

// sealedStore is the Store decorator that seals credential values under the
// store's data key. Every other record passes through unchanged. A value
// written before sealing existed is read as it is and resealed on its next
// write.
//
// A guard's expected value is plaintext, as the caller read it. The stored
// bytes are read first: when they open to the expected value the guard holds
// on those exact bytes, so the batch applies only while they are unchanged;
// otherwise the guard keeps the plaintext, which holds only on an unsealed
// value equal to it. A value resealed between the read and the batch fails
// the guard, which the caller retries as any lost race.
type sealedStore struct {
	inner   Store
	wrapper KeyWrapper // nil: the software strategy with a stored KEK
	// active reports whether the sealed format may be written; nil means
	// always. Until it reports true, values are written in plaintext.
	active func() bool

	mu sync.Mutex
	// key is the unwrapped data key; nil until loaded.
	key []byte
	// legacy is the loaded format record's set of legacy magic keys; nil
	// until loaded.
	legacy map[string]bool
}

// sealStore wraps st with the service's key-wrap strategy; nil stays nil.
func (s *CredentialService) sealStore(st Store) Store {
	if st == nil || isTypedNilStore(st) {
		return st
	}
	if _, ok := st.(*sealedStore); ok {
		return st
	}
	return &sealedStore{inner: st, wrapper: s.keyWrapper, active: s.sealedFormatActive}
}

// sealedFormatGate holds the check that says whether the sealed value format
// may be written. A service and every service ForTenant derives from it
// share one holder, so a gate set on the system service reaches them all.
type sealedFormatGate struct {
	active atomic.Pointer[func() bool]
}

// SetSealedFormatGate sets the check that says whether every member of the
// cluster reads the sealed value format. Until it reports true, credential
// values are written in the plaintext format an older binary reads; reads
// accept both formats at all times. A nil check, the default, writes the
// sealed format at once, which suits a standalone node. The server sets it
// on a clustered node to the activation of featuregate.CredentialSealedValues.
func (s *CredentialService) SetSealedFormatGate(active func() bool) {
	if active == nil {
		s.sealGate.active.Store(nil)
		return
	}
	s.sealGate.active.Store(&active)
}

// sealedFormatActive reports whether the sealed value format may be written.
func (s *CredentialService) sealedFormatActive() bool {
	if s.sealGate == nil {
		return true
	}
	fn := s.sealGate.active.Load()
	return fn == nil || (*fn)()
}

// unsealedStore returns the store under the sealing decorator.
func unsealedStore(st Store) Store {
	if ss, ok := st.(*sealedStore); ok {
		return ss.inner
	}
	return st
}

// HasGuardedBatch reports the wrapped store's capability.
func (ss *sealedStore) HasGuardedBatch() bool { return kvstore.HasGuardedBatch(ss.inner) }

// dataKey returns the data key, loading the wrapped key or, when
// create is set and the store has none, creating it.
func (ss *sealedStore) dataKey(ctx context.Context, create bool) ([]byte, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.key != nil {
		return ss.key, nil
	}
	wrapper, err := ss.keyWrapper(ctx, create)
	if err != nil {
		return nil, err
	}
	for range rotationMetaRetries {
		raw, err := ss.inner.Get(ctx, keyringDataKey)
		if err == nil {
			key, err := openDataKey(ctx, wrapper, raw)
			if err != nil {
				return nil, err
			}
			ss.key = key
			return key, nil
		}
		if !errors.Is(err, seal.ErrSecretNotFound) {
			return nil, &OperationError{Op: "read data key", Cause: err}
		}
		if !create {
			return nil, errNoDataKey
		}
		if err := ss.recordFormat(ctx); err != nil {
			return nil, err
		}
		key := make([]byte, dataKeySize)
		if _, err := rand.Read(key); err != nil {
			return nil, err
		}
		wrapped, err := wrapper.WrapKey(ctx, key)
		secure.Wipe(key)
		if err != nil {
			return nil, &OperationError{Op: "wrap data key", Cause: err}
		}
		rec, err := json.Marshal(keyringRecord{Strategy: wrapper.Name(), Wrapped: wrapped})
		if err != nil {
			return nil, &OperationError{Op: "encode data key", Cause: err}
		}
		// Another node may create the key first; then its key is read.
		if _, err := ss.inner.PutIfAbsent(ctx, keyringDataKey, rec); err != nil {
			return nil, &OperationError{Op: "write data key", Cause: err}
		}
	}
	return nil, &OperationError{Op: "load data key", Cause: ErrRotationMetaContended}
}

// openDataKey decodes a stored keyring record and unwraps its data key with
// wrapper. raw and the record's wrapped key are wiped on every return.
// errNoDataKey reports a store that has no data key yet.
var errNoDataKey = fmt.Errorf("%w: the store has none", ErrDataKeyMissing)

// absentKEK stands for the default software strategy when a read finds no
// key-wrap key in the store: a data key of another strategy is still
// reported as a mismatch, and one of this strategy cannot be opened.
type absentKEK struct{}

func (absentKEK) Name() string { return strategyStoredKEK }

func (absentKEK) WrapKey(context.Context, []byte) ([]byte, error) { return nil, ErrDataKeyMissing }

func (absentKEK) UnwrapKey(context.Context, []byte) ([]byte, error) { return nil, ErrDataKeyMissing }

func openDataKey(ctx context.Context, wrapper KeyWrapper, raw []byte) ([]byte, error) {
	var rec keyringRecord
	err := json.Unmarshal(raw, &rec)
	secure.Wipe(raw)
	if err != nil {
		return nil, &OperationError{Op: "decode data key", Cause: err}
	}
	defer secure.Wipe(rec.Wrapped)
	if rec.Strategy != wrapper.Name() {
		return nil, fmt.Errorf("%w: stored %q, configured %q", ErrKeyWrapStrategyMismatch, rec.Strategy, wrapper.Name())
	}
	key, err := wrapper.UnwrapKey(ctx, rec.Wrapped)
	if err != nil {
		return nil, &OperationError{Op: "unwrap data key", Cause: err}
	}
	if len(key) != dataKeySize {
		secure.Wipe(key)
		return nil, &OperationError{Op: "unwrap data key", Cause: fmt.Errorf("data key is %d bytes, want %d", len(key), dataKeySize)}
	}
	return key, nil
}

// keyWrapper returns the configured strategy, or the default software
// strategy with its key-encryption key loaded from (or created in) the store.
func (ss *sealedStore) keyWrapper(ctx context.Context, create bool) (KeyWrapper, error) {
	if ss.wrapper != nil {
		return ss.wrapper, nil
	}
	// An existing key is loaded with Get alone, so a read never writes;
	// only the write path creates the key.
	kek, err := ss.inner.Get(ctx, keyringKEKKey)
	if errors.Is(err, seal.ErrSecretNotFound) {
		if !create {
			return absentKEK{}, nil
		}
		fresh := make([]byte, dataKeySize)
		defer secure.Wipe(fresh)
		if _, err := rand.Read(fresh); err != nil {
			return nil, err
		}
		if _, err := ss.inner.PutIfAbsent(ctx, keyringKEKKey, fresh); err != nil {
			return nil, &OperationError{Op: "write key-wrap key", Cause: err}
		}
		kek, err = ss.inner.Get(ctx, keyringKEKKey)
	}
	if err != nil {
		return nil, &OperationError{Op: "read key-wrap key", Cause: err}
	}
	defer secure.Wipe(kek)
	w, err := newSoftwareKeyWrapper(strategyStoredKEK, kek)
	if err != nil {
		return nil, &OperationError{Op: "read key-wrap key", Cause: err}
	}
	return w, nil
}

// sameBacking reports whether a and b are the same slice.
func sameBacking(a, b []byte) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

func sealedAAD(key string) []byte { return []byte(sealedAADPrefix + key) }

// seal returns value sealed for key, or value itself when key holds no
// credential value.
func (ss *sealedStore) seal(ctx context.Context, key string, value []byte) ([]byte, error) {
	if !sealedKey(key) || value == nil || (ss.active != nil && !ss.active()) {
		return value, nil
	}
	dk, err := ss.dataKey(ctx, true)
	if err != nil {
		return nil, err
	}
	body, err := sealAEAD(dk, value, sealedAAD(key))
	if err != nil {
		return nil, &OperationError{Op: "seal credential value", Cause: err}
	}
	return append([]byte(sealedMagic), body...), nil
}

// release wipes a ciphertext seal produced for key once the inner store has
// taken its copy; a value seal passed through (a key that holds no
// credential value, or the plaintext format before the sealed format is
// active) belongs to the caller.
func release(key string, value, sealed []byte) {
	if sealedKey(key) && value != nil && !sameBacking(value, sealed) {
		secure.Wipe(sealed)
	}
}

// open returns the plaintext of a stored value.
func (ss *sealedStore) open(ctx context.Context, key string, raw []byte) ([]byte, error) {
	if !sealedKey(key) || !isSealed(raw) {
		return raw, nil
	}
	dk, err := ss.dataKey(ctx, false)
	if errors.Is(err, errNoDataKey) {
		// The data key is created before the first value is sealed, so a
		// store without one holds only plaintext, magic or not.
		return bytes.Clone(raw), nil
	}
	if err != nil {
		return nil, err
	}
	plain, err := openAEAD(dk, raw[len(sealedMagic):], sealedAAD(key))
	if errors.Is(err, ErrSealedValueCorrupt) {
		legacy, lerr := ss.legacyMagic(ctx, key)
		if lerr != nil {
			return nil, lerr
		}
		if legacy {
			return bytes.Clone(raw), nil
		}
	}
	return plain, err
}

// formatRecord is the store's value-format record. The sealed format is
// told from plaintext by its magic prefix, which a value written before
// sealing may begin with too; the record names those values, so they are
// still read as the plaintext they are.
type formatRecord struct {
	// LegacyMagicKeys names the credential values that held plaintext
	// beginning with sealedMagic when the record was written.
	LegacyMagicKeys []string `json:"legacy_magic_keys"`
}

// recordFormat writes the store's format record unless it has one. It runs
// before the data key is created, when no value is sealed yet, so every
// value it finds beginning with the magic is plaintext. The first record
// written stands: one written later could name a value sealed meanwhile.
func (ss *sealedStore) recordFormat(ctx context.Context) error {
	_, err := ss.inner.Get(ctx, keyringFormatKey)
	if err == nil {
		return nil
	}
	if !errors.Is(err, seal.ErrSecretNotFound) {
		return &OperationError{Op: "read value format", Cause: err}
	}
	rec := formatRecord{LegacyMagicKeys: []string{}}
	seen := make(map[string]bool)
	for _, prefix := range []string{credentialPrefix, VersionKeyPrefix, StagedKeyPrefix, ServicePrincipalKeyPrefix} {
		keys, err := ss.inner.List(ctx, prefix)
		if err != nil {
			return &OperationError{Op: "scan value format", Cause: err}
		}
		for _, key := range keys {
			if seen[key] || !sealedKey(key) {
				continue
			}
			seen[key] = true
			raw, err := ss.inner.Get(ctx, key)
			if errors.Is(err, seal.ErrSecretNotFound) {
				continue
			}
			if err != nil {
				return &OperationError{Op: "scan value format", Cause: err}
			}
			if isSealed(raw) {
				rec.LegacyMagicKeys = append(rec.LegacyMagicKeys, key)
			}
			secure.Wipe(raw)
		}
	}
	slices.Sort(rec.LegacyMagicKeys)
	b, err := json.Marshal(rec)
	if err != nil {
		return &OperationError{Op: "encode value format", Cause: err}
	}
	if _, err := ss.inner.PutIfAbsent(ctx, keyringFormatKey, b); err != nil {
		return &OperationError{Op: "write value format", Cause: err}
	}
	return nil
}

// legacyMagic reports whether the format record names key as a value that
// held plaintext beginning with the magic before sealing. Such a value is
// opened as sealed first, since it is sealed once rewritten; when it does
// not open it is the plaintext it was. A store without a record names none.
func (ss *sealedStore) legacyMagic(ctx context.Context, key string) (bool, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.legacy == nil {
		raw, err := ss.inner.Get(ctx, keyringFormatKey)
		switch {
		case errors.Is(err, seal.ErrSecretNotFound):
			ss.legacy = map[string]bool{}
		case err != nil:
			return false, &OperationError{Op: "read value format", Cause: err}
		default:
			var rec formatRecord
			if err := json.Unmarshal(raw, &rec); err != nil {
				return false, &OperationError{Op: "decode value format", Cause: err}
			}
			ss.legacy = make(map[string]bool, len(rec.LegacyMagicKeys))
			for _, k := range rec.LegacyMagicKeys {
				ss.legacy[k] = true
			}
		}
	}
	return ss.legacy[key], nil
}

// guard maps a guard's expected plaintext to the stored bytes it holds on.
// read is the copy of the stored value it read, which the caller wipes
// once the write is done; nil when it kept none.
func (ss *sealedStore) guard(ctx context.Context, key string, expected []byte) (held, read []byte, err error) {
	if !sealedKey(key) || expected == nil {
		return expected, nil, nil
	}
	raw, err := ss.inner.Get(ctx, key)
	if errors.Is(err, seal.ErrSecretNotFound) {
		return expected, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if !isSealed(raw) {
		secure.Wipe(raw)
		return expected, nil, nil
	}
	plain, err := ss.open(ctx, key, raw)
	if err != nil {
		secure.Wipe(raw)
		return nil, nil, err
	}
	defer secure.Wipe(plain)
	if bytes.Equal(plain, expected) {
		return raw, raw, nil
	}
	secure.Wipe(raw)
	return expected, nil, nil
}

// Get implements Store.
func (ss *sealedStore) Get(ctx context.Context, key string) ([]byte, error) {
	raw, err := ss.inner.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if !sealedKey(key) || !isSealed(raw) {
		return raw, nil
	}
	plain, err := ss.open(ctx, key, raw)
	secure.Wipe(raw)
	return plain, err
}

// Put implements Store.
func (ss *sealedStore) Put(ctx context.Context, key string, value []byte) error {
	sealed, err := ss.seal(ctx, key, value)
	if err != nil {
		return err
	}
	defer release(key, value, sealed)
	return ss.inner.Put(ctx, key, sealed)
}

// Delete implements Store.
func (ss *sealedStore) Delete(ctx context.Context, key string) error {
	return ss.inner.Delete(ctx, key)
}

// List implements Store.
func (ss *sealedStore) List(ctx context.Context, prefix string) ([]string, error) {
	return ss.inner.List(ctx, prefix)
}

// PutIfAbsent implements Store.
func (ss *sealedStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	sealed, err := ss.seal(ctx, key, value)
	if err != nil {
		return false, err
	}
	defer release(key, value, sealed)
	return ss.inner.PutIfAbsent(ctx, key, sealed)
}

// CompareAndSwap implements Store.
func (ss *sealedStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	held, read, err := ss.guard(ctx, key, expected)
	defer secure.Wipe(read)
	if err != nil {
		return false, err
	}
	sealed, err := ss.seal(ctx, key, next)
	if err != nil {
		return false, err
	}
	defer release(key, next, sealed)
	return ss.inner.CompareAndSwap(ctx, key, held, sealed)
}

// PutAllIfAllUnchanged implements Store.
func (ss *sealedStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	held := make([]kvstore.Guard, len(guards))
	var reads [][]byte
	defer func() {
		for _, r := range reads {
			secure.Wipe(r)
		}
	}()
	for i, g := range guards {
		v, read, err := ss.guard(ctx, g.Key, g.Value)
		if err != nil {
			return false, err
		}
		if read != nil {
			reads = append(reads, read)
		}
		held[i] = g
		held[i].Value = v
	}
	sealed := make([]kvstore.KV, len(writes))
	defer func() {
		for i, w := range writes {
			if !w.Delete {
				release(w.Key, w.Value, sealed[i].Value)
			}
		}
	}()
	for i, w := range writes {
		sealed[i] = w
		if w.Delete {
			continue
		}
		sealed[i].Value = nil
		v, err := ss.seal(ctx, w.Key, w.Value)
		if err != nil {
			return false, err
		}
		sealed[i].Value = v
	}
	return ss.inner.PutAllIfAllUnchanged(ctx, held, sealed)
}
