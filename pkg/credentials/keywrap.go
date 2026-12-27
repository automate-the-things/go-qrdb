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
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
	// ErrDataKeyUnavailable reports a member that holds no wrapping of the
	// data key it can open and could not get the key from another member.
	// It never makes a second data key instead.
	ErrDataKeyUnavailable = errors.New("credentials: this member cannot open the credential data key")
	// ErrOnlyKeyWrapping reports a wrapping that was not removed because the
	// store holds no other: without it the data key, and every credential
	// sealed with it, would be lost.
	ErrOnlyKeyWrapping = errors.New("credentials: the only wrapping of the credential data key is not removed")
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
// Every member keeps its own wrapping of the data key, made by its own
// KeyWrapper, so the members' wrappers need not share a key.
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

// WithPreviousKeyWrapper names the key-wrap strategy this node used before
// the one WithKeyWrapper names. A wrapping of this node that only the
// previous strategy opens is replaced with one the current strategy made. A
// nil w, the default, names none.
func WithPreviousKeyWrapper(w KeyWrapper) Option {
	return func(s *CredentialService) { s.previousWrapper = w }
}

// WithReplicaID names the replica whose wrapping of the data key this node
// keeps. The default, 0, suits a node that has no replica ID.
func WithReplicaID(id uint64) Option {
	return func(s *CredentialService) { s.replicaID = id }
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

// keyringRecord is the stored form of the data key: one wrapping for each
// replica, sorted by replica.
type keyringRecord struct {
	Wrappings []keyWrapping `json:"wrappings"`
}

// keyWrapping is the data key as one replica's wrapper wrapped it.
type keyWrapping struct {
	Replica   uint64    `json:"replica"`
	Wrapper   string    `json:"wrapper"`
	Wrapped   []byte    `json:"wrapped"`
	CreatedAt time.Time `json:"created_at"`
}

// find returns replica's wrapping, or nil when it has none.
func (r *keyringRecord) find(replica uint64) *keyWrapping {
	for i := range r.Wrappings {
		if r.Wrappings[i].Replica == replica {
			return &r.Wrappings[i]
		}
	}
	return nil
}

// wipe zeroes the record's wrapped keys.
func (r *keyringRecord) wipe() {
	for i := range r.Wrappings {
		secure.Wipe(r.Wrappings[i].Wrapped)
	}
}

// with returns the record with w in place of its replica's wrapping.
func (r *keyringRecord) with(w keyWrapping) *keyringRecord {
	out := &keyringRecord{Wrappings: []keyWrapping{w}}
	for _, have := range r.Wrappings {
		if have.Replica != w.Replica {
			out.Wrappings = append(out.Wrappings, have)
		}
	}
	slices.SortFunc(out.Wrappings, func(a, b keyWrapping) int { return cmp.Compare(a.Replica, b.Replica) })
	return out
}

// CredentialKeyWrapping describes one member's wrapping of a credential
// store's data key. It carries no key material.
type CredentialKeyWrapping struct {
	// ReplicaID is the member that keeps the wrapping.
	ReplicaID uint64
	// TenantID is the tenant whose store the data key seals.
	TenantID string
	// Wrapper is the name of the KeyWrapper that made the wrapping.
	Wrapper string
	// CreatedAt is when the wrapping was made.
	CreatedAt time.Time
}

// sealedKey reports whether key holds a credential value: the current
// value, a retained version or a staged rotation value.
func sealedKey(key string) bool {
	return strings.HasPrefix(key, credentialPrefix) ||
		strings.HasPrefix(key, VersionKeyPrefix) ||
		strings.HasPrefix(key, StagedKeyPrefix)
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
	// previous is the strategy this node used before wrapper, or nil.
	previous KeyWrapper
	// replica is the member whose wrapping this store reads and writes.
	replica uint64
	// deliver asks another member for the data key when this one has no
	// wrapping it can open; nil when no member can be asked.
	deliver func(ctx context.Context) ([]byte, error)
	// active reports whether the sealed format may be written; nil means
	// always. Until it reports true, values are written in plaintext.
	active func() bool

	mu sync.Mutex
	// key is the unwrapped data key; nil until loaded.
	key []byte
	// wrapped reports that the loaded key came from, or is stored in, this
	// replica's own wrapping by wrapper.
	wrapped bool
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
	return &sealedStore{
		inner: st, wrapper: s.keyWrapper, previous: s.previousWrapper,
		replica: s.replicaID, active: s.sealedFormatActive, deliver: s.askDataKey,
	}
}

// dataKeyDeliverer holds how this member asks another for a data key. A
// service and every service ForTenant derives from it share one holder.
type dataKeyDeliverer struct {
	ask atomic.Pointer[func(ctx context.Context, tenantID string) ([]byte, error)]
}

// SetDataKeyDeliverer sets how this member gets a store's data key from
// another member, named by the store's tenant, when it holds no wrapping it
// can open. ask returns the key itself, which the service then owns, wraps
// with its own KeyWrapper and wipes. A nil ask, the default, suits a node with
// no other member: ErrDataKeyUnavailable is then the answer.
func (s *CredentialService) SetDataKeyDeliverer(ask func(ctx context.Context, tenantID string) ([]byte, error)) {
	if ask == nil {
		s.deliverer.ask.Store(nil)
		return
	}
	s.deliverer.ask.Store(&ask)
}

// errNoDeliverer reports a node that can ask no other member.
var errNoDeliverer = errors.New("no other member can be asked for it")

// askDataKey asks another member for the store's data key.
func (s *CredentialService) askDataKey(ctx context.Context) ([]byte, error) {
	ask := s.deliverer.ask.Load()
	if ask == nil {
		return nil, errNoDeliverer
	}
	return (*ask)(ctx, s.tenantID())
}

// DataKeyForMember returns the store's data key for its delivery to the
// member named member, which the caller has already admitted. The key is
// opened from the store's wrappings by this node's own wrapper: a node that
// cannot open one asks nobody else and returns ErrDataKeyUnavailable. The
// caller owns the key and wipes it. No data key is ever created here.
func (s *CredentialService) DataKeyForMember(ctx context.Context, member string) ([]byte, error) {
	if s.strategy != StrategyBarrier {
		return nil, ErrStrategyNotSupported
	}
	// The layout migration is not awaited: it may itself be waiting for a key
	// from the member asking.
	if err := s.admitMu.RLockContext(ctx); err != nil {
		return nil, err
	}
	defer s.admitMu.RUnlock()
	ss, err := s.boundKeyring()
	if err != nil {
		return nil, err
	}
	key, err := ss.ownDataKey(ctx)
	if err != nil {
		return nil, err
	}
	s.emitAudit(ctx, "deliver_key", "", map[string]any{"member": member, "store_tenant": s.tenantID()})
	return key, nil
}

// ownDataKey returns a copy of the data key opened from the store's
// wrappings alone. It does not take mu, which a member that is itself asking
// for the key holds: two members asking each other must not wait in a circle.
func (ss *sealedStore) ownDataKey(ctx context.Context) ([]byte, error) {
	wrapper, err := ss.keyWrapper(ctx, false)
	if err != nil {
		return nil, err
	}
	raw, rec, err := ss.readKeyring(ctx)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(raw)
	defer rec.wipe()
	key, _, err := ss.openWrappings(ctx, wrapper, rec)
	if err != nil {
		return nil, fmt.Errorf("%w: replica %d: %w", ErrDataKeyUnavailable, ss.replica, err)
	}
	return key, nil
}

// sealedFormatGate holds the check that says whether the sealed value format
// may be written. A service and every service ForTenant derives from it
// share one holder, so a gate set on the system service reaches them all.
type sealedFormatGate struct {
	active atomic.Pointer[func() bool]
}

// SetSealedFormatGate sets the check that says whether every member of the
// cluster reads the sealed value format. Until it reports true, credential
// values are written in the plaintext format an older binary reads, or, on a
// service with a KeyWrapper, refused with ErrLifecycleInactive; reads accept
// both formats at all times. A nil check, the default, writes the sealed
// format at once, which suits a standalone node. The server sets it on a
// clustered node to the activation of featuregate.CredentialSealedValues.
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

// dataKey returns the data key, loading it from the store's wrappings or,
// when create is set and the store has none, creating it. create also gives
// this replica a wrapping of its own when it has none its wrapper opens.
func (ss *sealedStore) dataKey(ctx context.Context, create bool) ([]byte, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.key != nil && (ss.wrapped || !create) {
		return ss.key, nil
	}
	return ss.loadDataKey(ctx, create, false)
}

// rewrap replaces this replica's wrapping with one its wrapper makes now.
// A store with no data key has nothing to replace.
func (ss *sealedStore) rewrap(ctx context.Context) (replaced bool, err error) {
	return ss.renew(ctx, true)
}

// renew gives this replica a wrapping its wrapper opens, and with force a
// new one even when it has one. It creates no data key.
func (ss *sealedStore) renew(ctx context.Context, force bool) (bool, error) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	raw, rec, err := ss.readKeyring(ctx)
	if errors.Is(err, errNoDataKey) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	secure.Wipe(raw)
	rec.wipe()
	_, err = ss.loadDataKey(ctx, true, force)
	return err == nil, err
}

// loadDataKey is dataKey and renew with mu held.
func (ss *sealedStore) loadDataKey(ctx context.Context, create, force bool) ([]byte, error) {
	wrapper, err := ss.keyWrapper(ctx, create)
	if err != nil {
		return nil, err
	}
	for range rotationMetaRetries {
		done, err := ss.tryLoadDataKey(ctx, wrapper, create, force)
		if err != nil {
			return nil, err
		}
		if done {
			return ss.key, nil
		}
	}
	return nil, &OperationError{Op: "load data key", Cause: ErrRotationMetaContended}
}

// tryLoadDataKey is one attempt of loadDataKey. It reports false when the
// keyring record has to be read again.
func (ss *sealedStore) tryLoadDataKey(ctx context.Context, wrapper KeyWrapper, create, force bool) (bool, error) {
	raw, rec, err := ss.readKeyring(ctx)
	if errors.Is(err, errNoDataKey) && create && ss.key == nil {
		return false, ss.createDataKey(ctx, wrapper)
	}
	if err != nil {
		return false, err
	}
	defer secure.Wipe(raw)
	defer rec.wipe()
	key, src, err := ss.openKeyring(ctx, wrapper, rec)
	if err != nil {
		return false, err
	}
	if !force && (src == fromOwn || (!create && src == fromMember)) {
		ss.keep(key, src == fromOwn)
		return true, nil
	}
	if _, absent := wrapper.(absentKEK); absent && src == fromDelivery {
		// The delivered key is wrapped like any other, so this read creates
		// the key-wrap key the default strategy lacks.
		if made, err := ss.keyWrapper(ctx, true); err == nil {
			wrapper = made
		}
	}
	stored, err := ss.replaceWrapping(ctx, wrapper, raw, rec, key)
	switch {
	case stored:
		ss.keep(key, true)
		return true, nil
	case !create:
		// A read needs the key alone; the next write, or a rewrap,
		// replaces the wrapping.
		ss.keep(key, false)
		return true, nil
	default:
		secure.Wipe(key)
		return false, err
	}
}

// keep makes key the loaded data key. A key loaded before stays: an
// operation that got it from dataKey may still be using it.
func (ss *sealedStore) keep(key []byte, wrapped bool) {
	if ss.key == nil {
		ss.key = key
	} else {
		secure.Wipe(key)
	}
	ss.wrapped = wrapped
}

// readKeyring returns the stored keyring record and its bytes, or
// errNoDataKey when the store has none.
func (ss *sealedStore) readKeyring(ctx context.Context) ([]byte, *keyringRecord, error) {
	raw, err := ss.inner.Get(ctx, keyringDataKey)
	if errors.Is(err, seal.ErrSecretNotFound) {
		return nil, nil, errNoDataKey
	}
	if err != nil {
		return nil, nil, &OperationError{Op: "read data key", Cause: err}
	}
	var rec keyringRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		secure.Wipe(raw)
		return nil, nil, &OperationError{Op: "decode data key", Cause: err}
	}
	return raw, &rec, nil
}

// createDataKey writes a new data key, wrapped for this replica, unless the
// store has one by then: another member may create it first, and then that
// key is the store's.
func (ss *sealedStore) createDataKey(ctx context.Context, wrapper KeyWrapper) error {
	if err := ss.recordFormat(ctx); err != nil {
		return err
	}
	key := make([]byte, dataKeySize)
	defer secure.Wipe(key)
	if _, err := rand.Read(key); err != nil {
		return err
	}
	w, err := ss.wrap(ctx, wrapper, key)
	if err != nil {
		return err
	}
	rec, err := json.Marshal((&keyringRecord{}).with(w))
	if err != nil {
		return &OperationError{Op: "encode data key", Cause: err}
	}
	if _, err := ss.inner.PutIfAbsent(ctx, keyringDataKey, rec); err != nil {
		return &OperationError{Op: "write data key", Cause: err}
	}
	return nil
}

// wrap returns key wrapped by wrapper as this replica's wrapping, made now.
func (ss *sealedStore) wrap(ctx context.Context, wrapper KeyWrapper, key []byte) (keyWrapping, error) {
	wrapped, err := wrapper.WrapKey(ctx, key)
	if err != nil {
		return keyWrapping{}, &OperationError{Op: "wrap data key", Cause: err}
	}
	return keyWrapping{
		Replica: ss.replica, Wrapper: wrapper.Name(), Wrapped: wrapped, CreatedAt: time.Now().UTC(),
	}, nil
}

// replaceWrapping stores a new wrapping of key for this replica in one write
// guarded on raw, the record rec was read from. The new wrapping is opened
// and compared with key before the write, so the old one is given up only
// for one that opens. It reports false when the record changed meanwhile.
func (ss *sealedStore) replaceWrapping(ctx context.Context, wrapper KeyWrapper, raw []byte, rec *keyringRecord, key []byte) (bool, error) {
	w, err := ss.wrap(ctx, wrapper, key)
	if err != nil {
		return false, err
	}
	back, err := unwrapDataKey(ctx, wrapper, &w)
	if err != nil {
		return false, err
	}
	same := subtle.ConstantTimeCompare(back, key) == 1
	secure.Wipe(back)
	if !same {
		return false, &OperationError{Op: "read back data key", Cause: errWrappingDiffers}
	}
	next, err := json.Marshal(rec.with(w))
	if err != nil {
		return false, &OperationError{Op: "encode data key", Cause: err}
	}
	ok, err := ss.inner.CompareAndSwap(ctx, keyringDataKey, raw, next)
	if err != nil {
		return false, &OperationError{Op: "write data key", Cause: err}
	}
	return ok, nil
}

// errWrappingDiffers reports a wrapper whose wrapping opens to another key
// than the one it was given.
var errWrappingDiffers = errors.New("the new wrapping opens to another key")

// errNoDataKey reports a store that has no data key yet.
var errNoDataKey = fmt.Errorf("%w: the store has none", ErrDataKeyMissing)

// absentKEK stands for the default software strategy when a read finds no
// key-wrap key in the store: a data key of another strategy is still
// reported as a mismatch, and one of this strategy cannot be opened.
type absentKEK struct{}

func (absentKEK) Name() string { return strategyStoredKEK }

func (absentKEK) WrapKey(context.Context, []byte) ([]byte, error) { return nil, ErrDataKeyMissing }

func (absentKEK) UnwrapKey(context.Context, []byte) ([]byte, error) { return nil, ErrDataKeyMissing }

// keySource says where openKeyring got the data key.
type keySource int

const (
	// fromOwn is this replica's wrapping, opened by the current wrapper.
	fromOwn keySource = iota
	// fromPrevious is this replica's wrapping, opened by the previous one.
	fromPrevious
	// fromMember is another member's wrapping, made with a key both hold.
	fromMember
	// fromDelivery is the key as another member delivered it.
	fromDelivery
)

// openKeyring returns the data key rec holds and where it came from: opened
// from a wrapping, or, when none opens here, delivered by another member.
func (ss *sealedStore) openKeyring(ctx context.Context, wrapper KeyWrapper, rec *keyringRecord) ([]byte, keySource, error) {
	key, src, cause := ss.openWrappings(ctx, wrapper, rec)
	if cause == nil {
		return key, src, nil
	}
	if ss.deliver != nil {
		key, err := ss.deliver(ctx)
		if err == nil && len(key) == dataKeySize {
			return key, fromDelivery, nil
		}
		if err == nil {
			err = fmt.Errorf("the delivered key is %d bytes, want %d", len(key), dataKeySize)
			secure.Wipe(key)
		}
		cause = errors.Join(cause, err)
	}
	return nil, fromDelivery, fmt.Errorf("%w: replica %d: %w", ErrDataKeyUnavailable, ss.replica, cause)
}

// openWrappings returns the data key from the wrappings in rec. This
// replica's own comes first. Another member's opens only when both were given
// one key, as with the default strategy, whose key-wrap key is in the store.
func (ss *sealedStore) openWrappings(ctx context.Context, wrapper KeyWrapper, rec *keyringRecord) ([]byte, keySource, error) {
	cause := errNoWrapping
	if own := rec.find(ss.replica); own != nil {
		key, err := unwrapDataKey(ctx, wrapper, own)
		if err == nil {
			return key, fromOwn, nil
		}
		cause = err
		if ss.previous != nil {
			key, err := unwrapDataKey(ctx, ss.previous, own)
			if err == nil {
				return key, fromPrevious, nil
			}
			cause = errors.Join(cause, err)
		}
	}
	for i := range rec.Wrappings {
		w := &rec.Wrappings[i]
		if w.Replica == ss.replica || w.Wrapper != wrapper.Name() {
			continue
		}
		if key, err := unwrapDataKey(ctx, wrapper, w); err == nil {
			return key, fromMember, nil
		}
	}
	return nil, fromMember, cause
}

// errNoWrapping reports a member the keyring record holds no wrapping for.
var errNoWrapping = errors.New("the store holds no wrapping for it")

// unwrapDataKey opens w with wrapper.
func unwrapDataKey(ctx context.Context, wrapper KeyWrapper, w *keyWrapping) ([]byte, error) {
	if w.Wrapper != wrapper.Name() {
		return nil, fmt.Errorf("%w: stored %q, configured %q", ErrKeyWrapStrategyMismatch, w.Wrapper, wrapper.Name())
	}
	key, err := wrapper.UnwrapKey(ctx, w.Wrapped)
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
	// An existing key is loaded with Get alone. A read creates none, unless
	// another member delivered the data key and it is to be wrapped here.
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
	if !sealedKey(key) || value == nil {
		return value, nil
	}
	if ss.active != nil && !ss.active() {
		if ss.wrapper != nil {
			return nil, fmt.Errorf("%w: a node with a key wrapper writes no plaintext credential value", ErrLifecycleInactive)
		}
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
	for _, prefix := range []string{credentialPrefix, VersionKeyPrefix, StagedKeyPrefix} {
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

// boundKeyring returns the bound store's sealing decorator.
func (s *CredentialService) boundKeyring() (*sealedStore, error) {
	st, err := s.store.current()
	if err != nil {
		return nil, err
	}
	ss, ok := st.(*sealedStore)
	if !ok {
		return nil, ErrStoreUnavailable
	}
	return ss, nil
}

// RewrapCredentialKey replaces this node's wrapping of the store's data key
// with one its KeyWrapper makes now, in one guarded write. The new wrapping
// is opened and compared before the write, so an interrupted call leaves
// the old one in place. A store with no data key is left as it is. The
// manual strategy keeps no data key: ErrStrategyNotSupported.
func (s *CredentialService) RewrapCredentialKey(ctx context.Context) error {
	if s.strategy != StrategyBarrier {
		return ErrStrategyNotSupported
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return err
	}
	defer release()
	ss, err := s.boundKeyring()
	if err != nil {
		return err
	}
	replaced, err := ss.rewrap(ctx)
	if err != nil {
		return err
	}
	if replaced {
		s.emitAudit(ctx, "rewrap_key", "", map[string]any{"replica": s.replicaID, "store_tenant": s.tenantID()})
	}
	return nil
}

// RemoveKeyWrapping removes replica's wrapping of the store's data key, for a
// member that leaves the cluster, and reports whether there was one. The
// other wrappings are kept as they are. The store's only wrapping stays:
// ErrOnlyKeyWrapping. The manual strategy keeps no data key:
// ErrStrategyNotSupported.
func (s *CredentialService) RemoveKeyWrapping(ctx context.Context, replica uint64) (bool, error) {
	if s.strategy != StrategyBarrier {
		return false, ErrStrategyNotSupported
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	ss, err := s.boundKeyring()
	if err != nil {
		return false, err
	}
	removed, err := ss.removeWrapping(ctx, replica)
	if removed {
		s.emitAudit(ctx, "remove_key_wrapping", "", map[string]any{"replica": replica, "store_tenant": s.tenantID()})
	}
	return removed, err
}

// removeWrapping removes replica's wrapping in one guarded write, reading the
// record again when another member changed it meanwhile.
func (ss *sealedStore) removeWrapping(ctx context.Context, replica uint64) (bool, error) {
	for range rotationMetaRetries {
		found, stored, err := ss.tryRemoveWrapping(ctx, replica)
		if err != nil || !found || stored {
			return stored, err
		}
	}
	return false, &OperationError{Op: "remove key wrapping", Cause: ErrRotationMetaContended}
}

// tryRemoveWrapping is one attempt of removeWrapping.
func (ss *sealedStore) tryRemoveWrapping(ctx context.Context, replica uint64) (found, stored bool, err error) {
	raw, rec, err := ss.readKeyring(ctx)
	if errors.Is(err, errNoDataKey) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	defer secure.Wipe(raw)
	defer rec.wipe()
	if rec.find(replica) == nil {
		return false, false, nil
	}
	if len(rec.Wrappings) == 1 {
		return true, false, ErrOnlyKeyWrapping
	}
	kept := keyringRecord{Wrappings: slices.DeleteFunc(slices.Clone(rec.Wrappings),
		func(w keyWrapping) bool { return w.Replica == replica })}
	next, err := json.Marshal(&kept)
	if err != nil {
		return true, false, &OperationError{Op: "encode data key", Cause: err}
	}
	stored, err = ss.inner.CompareAndSwap(ctx, keyringDataKey, raw, next)
	if err != nil {
		return true, false, &OperationError{Op: "remove key wrapping", Cause: err}
	}
	return true, stored, nil
}

// CredentialKeyStatus returns each member's wrapping of the store's data
// key, sorted by replica, without key material. It is empty while the store
// has no data key.
func (s *CredentialService) CredentialKeyStatus(ctx context.Context) ([]CredentialKeyWrapping, error) {
	if s.strategy != StrategyBarrier {
		return nil, ErrStrategyNotSupported
	}
	release, err := s.ensureMigrated(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	ss, err := s.boundKeyring()
	if err != nil {
		return nil, err
	}
	raw, rec, err := ss.readKeyring(ctx)
	if errors.Is(err, errNoDataKey) {
		return []CredentialKeyWrapping{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(raw)
	defer rec.wipe()
	out := make([]CredentialKeyWrapping, 0, len(rec.Wrappings))
	for _, w := range rec.Wrappings {
		out = append(out, CredentialKeyWrapping{
			ReplicaID: w.Replica, TenantID: s.tenantID(), Wrapper: w.Wrapper, CreatedAt: w.CreatedAt,
		})
	}
	return out, nil
}

// replacePreviousWrapping replaces a wrapping of this node that only the
// previous strategy opens, once the store is bound. A failure is logged:
// the first use of the data key tries again.
func (s *CredentialService) replacePreviousWrapping(ctx context.Context) {
	if s.previousWrapper == nil || s.strategy != StrategyBarrier {
		return
	}
	if err := s.admitMu.RLockContext(ctx); err != nil {
		return
	}
	defer s.admitMu.RUnlock()
	ss, err := s.boundKeyring()
	if err == nil {
		rctx, cancel := s.migrationContext(ctx)
		defer cancel()
		_, err = ss.renew(rctx, false)
	}
	if err != nil {
		s.logger.Error("credential data key was not wrapped again by the new key wrapper",
			slog.String("error", err.Error()))
	}
}
