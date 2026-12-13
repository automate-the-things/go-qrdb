// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// Storage keys for the SO and User PIN records.
const (
	soPINStorageKey   = "so-pin"
	userPINStorageKey = "user-pin"
)

// SoftwareBackend implements PINBackend with Argon2id / PBKDF2 password
// hashing and pluggable Storage persistence. Concurrent reads use atomics
// (no locks).
//
// The FIDO2 PIN hash (CTAP2: SHA-256(PIN)[:16]) is cached in-memory for the
// authenticator to verify against. Cleared on Close. Software backends do
// not enforce native lockout — the hash itself is the protection — so
// GetLockoutStatus returns nil and ResetLockout is a no-op.
//
// SoftwareBackend is the canonical fallback when no hardware-backed
// PINBackend is configured.
type SoftwareBackend struct {
	store      Storage
	hashConfig HashConfig
	soRecord   atomic.Pointer[PINRecord]
	userRecord atomic.Pointer[PINRecord]
	fido2Hash  atomic.Pointer[[]byte]
	soPINSet   atomic.Bool
	userPINSet atomic.Bool
}

// Compile-time interface checks.
var (
	_ PINBackend        = (*SoftwareBackend)(nil)
	_ FIDO2HashVerifier = (*SoftwareBackend)(nil)
)

// NewSoftwareBackend constructs a SoftwareBackend backed by store. When
// store is non-nil and contains existing PIN records under the canonical
// keys ("so-pin", "user-pin"), they are loaded immediately so the
// backend reports its prior state to subsequent SOPINSet / UserPINSet
// calls. Pass nil for in-memory-only operation (tests).
func NewSoftwareBackend(store Storage, hashConfig HashConfig) (*SoftwareBackend, error) {
	b := &SoftwareBackend{store: store, hashConfig: hashConfig}
	if store != nil {
		if err := b.loadPersistedRecords(); err != nil {
			return nil, err
		}
	}
	return b, nil
}

// Strategy returns StrategySoftware.
func (b *SoftwareBackend) Strategy() StrategyID { return StrategySoftware }

// SetSOPIN sets the Security Officer PIN. First-time setup requires an
// empty currentSOPIN. Subsequent calls require the currently configured
// SO PIN; the call rejects with ErrPINAlreadySet when currentSOPIN is
// empty and the SO PIN is already configured.
func (b *SoftwareBackend) SetSOPIN(ctx context.Context, currentSOPIN, newSOPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newSOPIN); err != nil {
		return err
	}
	if b.soPINSet.Load() {
		if currentSOPIN == nil {
			return ErrPINAlreadySet
		}
		if err := b.verifySecret(ctx, currentSOPIN, b.soRecord.Load()); err != nil {
			return currentPINError(err)
		}
	}
	return b.hashAndStoreSOPIN(ctx, newSOPIN)
}

// SetUserPIN sets the user PIN. The SO PIN must already be configured
// and the supplied soPIN must match.
func (b *SoftwareBackend) SetUserPIN(ctx context.Context, soPIN, newUserPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newUserPIN); err != nil {
		return err
	}
	if !b.soPINSet.Load() {
		return ErrSOPINRequired
	}
	if err := b.verifySecret(ctx, soPIN, b.soRecord.Load()); err != nil {
		return err
	}
	if b.userPINSet.Load() {
		return ErrPINAlreadySet
	}
	return b.hashAndStoreUserPIN(ctx, newUserPIN)
}

// ChangeSOPIN changes the SO PIN. The current SO PIN must verify before
// the new one is persisted.
func (b *SoftwareBackend) ChangeSOPIN(ctx context.Context, currentSOPIN, newSOPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newSOPIN); err != nil {
		return err
	}
	if !b.soPINSet.Load() {
		return ErrPINNotSet
	}
	if err := b.verifySecret(ctx, currentSOPIN, b.soRecord.Load()); err != nil {
		return currentPINError(err)
	}
	return b.hashAndStoreSOPIN(ctx, newSOPIN)
}

// ChangeUserPIN changes the user PIN. The current user PIN must verify
// before the new one is persisted; the cached FIDO2 hash is refreshed.
func (b *SoftwareBackend) ChangeUserPIN(ctx context.Context, currentUserPIN, newUserPIN *secure.Secret) error {
	if err := checkPINLength(ctx, newUserPIN); err != nil {
		return err
	}
	if !b.userPINSet.Load() {
		return ErrPINNotSet
	}
	if err := b.verifySecret(ctx, currentUserPIN, b.userRecord.Load()); err != nil {
		return currentPINError(err)
	}
	return b.hashAndStoreUserPIN(ctx, newUserPIN)
}

// VerifySOPIN re-derives the SO PIN hash and compares it to the stored
// record in constant time.
func (b *SoftwareBackend) VerifySOPIN(ctx context.Context, pin *secure.Secret) error {
	if !b.soPINSet.Load() {
		return ErrPINNotSet
	}
	return b.verifySecret(ctx, pin, b.soRecord.Load())
}

// VerifyUserPIN re-derives the user PIN hash and compares it to the
// stored record in constant time. On the first successful verify after
// process restart, the FIDO2 hash cache is repopulated so the
// authenticator can answer CTAP2 PIN verifications without a separate
// PIN change.
func (b *SoftwareBackend) VerifyUserPIN(ctx context.Context, pin *secure.Secret) error {
	if !b.userPINSet.Load() {
		return ErrPINNotSet
	}
	record := b.userRecord.Load()
	return withPIN(ctx, pin, func(pb []byte) error {
		if err := b.verifyRecord(pb, record); err != nil {
			return err
		}
		if b.fido2Hash.Load() == nil {
			b.cacheFIDO2Hash(pb)
		}
		return nil
	})
}

// IsInitialized reports whether the SO PIN has been set.
func (b *SoftwareBackend) IsInitialized() bool { return b.soPINSet.Load() }

// SOPINSet reports whether the SO PIN has been configured.
func (b *SoftwareBackend) SOPINSet() bool { return b.soPINSet.Load() }

// UserPINSet reports whether the user PIN has been configured.
func (b *SoftwareBackend) UserPINSet() bool { return b.userPINSet.Load() }

// GetLockoutStatus returns nil. The software backend relies on hashing
// strength rather than attempt counters; callers wanting lockout should
// inject a hardware-backed PINBackend (TPM2 / PKCS#11).
func (b *SoftwareBackend) GetLockoutStatus() *LockoutStatus { return nil }

// ResetLockout is a no-op for the software backend.
func (b *SoftwareBackend) ResetLockout(context.Context, *secure.Secret) error { return nil }

// RollbackProvision implements ProvisionRollback: it un-sets the in-memory
// SO and User PIN state, so a subsequent Provision call within the SAME
// process behaves exactly as if neither had ever been set, AND -- when a
// Storage is configured -- removes the persisted records too (go-qrdb#560
// review D2), so a crash between this call and the next successful
// Provision no longer reloads the aborted PIN on the next process start and
// requires IT, rather than whatever the retry actually used, to unlock the
// node.
//
// Both deletes are always attempted regardless of whether the first one
// failed, and any failures are joined into the returned error -- the
// in-memory state above is cleared either way, so this call's own effect on
// SOPINSet/UserPINSet never depends on Storage cooperating. Every existing
// caller (rollbackOfficerInit) already treats this method's error as
// best-effort -- logged, never propagated as the operation's own failure,
// since the caller already has the real error that triggered the rollback
// to report.
func (b *SoftwareBackend) RollbackProvision() error {
	b.soRecord.Store(nil)
	b.userRecord.Store(nil)
	b.soPINSet.Store(false)
	b.userPINSet.Store(false)
	if b.store == nil {
		return nil
	}
	ctx := context.Background()
	soErr := b.store.Delete(ctx, soPINStorageKey)
	userErr := b.store.Delete(ctx, userPINStorageKey)
	return errors.Join(soErr, userErr)
}

// VerifyFIDO2Hash verifies a CTAP2 PIN hash (SHA-256(PIN)[:16]) against
// the cached value in constant time. Returns false when no hash is
// cached (the user has not yet successfully verified post-restart).
func (b *SoftwareBackend) VerifyFIDO2Hash(hash []byte) bool {
	if len(hash) != FIDO2PINHashSize {
		return false
	}
	cached := b.fido2Hash.Load()
	if cached == nil || len(*cached) != FIDO2PINHashSize {
		return false
	}
	return subtle.ConstantTimeCompare(*cached, hash) == 1
}

// Close clears the cached FIDO2 hash and zeroes the underlying bytes.
// Safe to call multiple times.
func (b *SoftwareBackend) Close() {
	if cached := b.fido2Hash.Swap(nil); cached != nil {
		zeroBytes(*cached)
	}
}

// loadPersistedRecords loads both PIN records from storage at startup.
func (b *SoftwareBackend) loadPersistedRecords() error {
	if err := b.loadRecord(soPINStorageKey, &b.soRecord, &b.soPINSet); err != nil {
		return err
	}
	return b.loadRecord(userPINStorageKey, &b.userRecord, &b.userPINSet)
}

// loadRecord loads a single PIN record. A not-found result is treated as
// "fresh install" — flag stays unset, error returns nil.
func (b *SoftwareBackend) loadRecord(key string, ptr *atomic.Pointer[PINRecord], flag *atomic.Bool) error {
	data, err := b.store.Get(context.Background(), key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return &StorageLoadFailedError{Key: key, Cause: err}
	}
	var record PINRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return &StorageLoadFailedError{Key: key, Cause: err}
	}
	ptr.Store(&record)
	flag.Store(true)
	return nil
}

// verifyRecord re-derives pin under record's stored parameters and
// returns nil on a constant-time match. Returns ErrPINNotSet when
// record is nil; ErrPINInvalid otherwise.
func (b *SoftwareBackend) verifyRecord(pin []byte, record *PINRecord) error {
	if record == nil {
		return ErrPINNotSet
	}
	ok, err := verifyPINRecord(pin, record)
	if err != nil {
		return ErrPINInvalid
	}
	if !ok {
		return ErrPINInvalid
	}
	return nil
}

// verifySecret opens pin and checks it against record. A record that is not
// set refuses without opening pin.
func (b *SoftwareBackend) verifySecret(ctx context.Context, pin *secure.Secret, record *PINRecord) error {
	if record == nil {
		return ErrPINNotSet
	}
	return withPIN(ctx, pin, func(pb []byte) error { return b.verifyRecord(pb, record) })
}

// hashSecret hashes the plaintext of pin under the backend's config, read
// straight from the Secret's borrow. With fido2 set it also returns the FIDO2
// digest of the same borrow, so a user PIN is opened once.
// currentPINError is what a set or change answers when the current PIN did
// not verify: ErrInvalidCurrentPIN for an actual mismatch (ErrPINInvalid), and
// any other error -- the Secret could not be opened, the record is not set --
// unchanged, so the lockout decorator (isSOPINMismatch) does not count a
// failure to open as a wrong guess.
func currentPINError(err error) error {
	if errors.Is(err, ErrPINInvalid) {
		return ErrInvalidCurrentPIN
	}
	return err
}

func (b *SoftwareBackend) hashSecret(ctx context.Context, pin *secure.Secret, fido2 bool) (*PINRecord, []byte, error) {
	var record *PINRecord
	var digest []byte
	err := withPIN(ctx, pin, func(pb []byte) error {
		r, err := hashPINWithConfig(pb, b.hashConfig)
		if err != nil {
			return err
		}
		record = r
		if fido2 {
			digest = fido2Digest(pb)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return record, digest, nil
}

// hashAndStoreSOPIN derives the new SO PIN record, persists it (when a
// storage is configured), and updates the in-memory atomic state.
func (b *SoftwareBackend) hashAndStoreSOPIN(ctx context.Context, pin *secure.Secret) error {
	record, _, err := b.hashSecret(ctx, pin, false)
	if err != nil {
		return err
	}
	if b.store != nil {
		if err := b.persistRecord(soPINStorageKey, record); err != nil {
			return err
		}
	}
	b.soRecord.Store(record)
	b.soPINSet.Store(true)
	return nil
}

// hashAndStoreUserPIN derives the new user PIN record, persists it (when
// a storage is configured), and updates the in-memory atomic state.
func (b *SoftwareBackend) hashAndStoreUserPIN(ctx context.Context, pin *secure.Secret) error {
	record, digest, err := b.hashSecret(ctx, pin, true)
	if err != nil {
		return err
	}
	defer zeroBytes(digest)
	if b.store != nil {
		if err := b.persistRecord(userPINStorageKey, record); err != nil {
			return err
		}
	}
	b.userRecord.Store(record)
	b.userPINSet.Store(true)
	b.storeFIDO2Hash(digest)
	return nil
}

// persistRecord marshals record to JSON and writes it under key.
func (b *SoftwareBackend) persistRecord(key string, record *PINRecord) error {
	data, err := json.Marshal(record)
	if err != nil {
		return &StoragePersistFailedError{Key: key, Cause: err}
	}
	if err := b.store.Put(context.Background(), key, data); err != nil {
		return &StoragePersistFailedError{Key: key, Cause: err}
	}
	return nil
}

// cacheFIDO2Hash computes SHA-256(pinBytes)[:16] and stores it in the
// atomic pointer. The previous cache (if any) is zeroed.
func (b *SoftwareBackend) cacheFIDO2Hash(pinBytes []byte) {
	digest := fido2Digest(pinBytes)
	defer zeroBytes(digest)
	b.storeFIDO2Hash(digest)
}

// storeFIDO2Hash caches a copy of digest (the caller still owns and zeroes
// its own) and zeroes the digest it replaces.
func (b *SoftwareBackend) storeFIDO2Hash(digest []byte) {
	hash := make([]byte, FIDO2PINHashSize)
	copy(hash, digest)
	if old := b.fido2Hash.Swap(&hash); old != nil {
		zeroBytes(*old)
	}
}

// zeroBytes wipes b in place. Used to scrub the FIDO2 hash from memory
// when it is rotated or the backend is closed.
func zeroBytes(b []byte) {
	for i := range b {
		b[i] = 0
	}
}
