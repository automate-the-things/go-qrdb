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
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// keyFingerprintLabel is the HKDF info a barrier's key fingerprint is derived
// under. It is fixed: nothing else is derived under it, and changing it
// changes every fingerprint.
const keyFingerprintLabel = "qrdb/seal/key-fingerprint/v1"

// keyFingerprintLen is the fingerprint's length in bytes.
const keyFingerprintLen = 16

// KeyFingerprint returns the hex HKDF-SHA-256 of this barrier's root key under
// a fixed purpose label: a public name for the key that does not reveal it.
// Two barriers hold the same root key exactly when their fingerprints match,
// which is how an operator sees that each node serving a tenant's barrier
// holds its own key. It is empty, with no error, for a barrier in
// no-encryption mode, which holds no lasting root key. A sealed barrier
// returns *KeyFingerprintError wrapping ErrSealed.
func (b *StorageBarrier) KeyFingerprint(ctx context.Context) (string, error) {
	if active, _ := b.activeStrategy.Load().(StrategyID); active == StrategyNone {
		return "", nil
	}
	root, err := b.GetMasterKey(ctx)
	if err != nil {
		return "", &KeyFingerprintError{Err: err}
	}
	defer secure.Wipe(root)
	fingerprint, err := hkdf.Key(sha256.New, root, nil, keyFingerprintLabel, keyFingerprintLen)
	if err != nil {
		return "", &KeyFingerprintError{Err: err}
	}
	return hex.EncodeToString(fingerprint), nil
}

// recordMACLabel is the HKDF info RecordMAC's key is derived under. It is
// fixed: nothing else is derived under it, and changing it invalidates every
// stored record.
const recordMACLabel = "qrdb/seal/record-mac/v1"

// RecordMAC returns HMAC-SHA-256 over data under a key derived from this
// barrier's root key for this purpose alone. It authenticates a record kept
// outside the encrypted region, such as a tenant's bootstrap record: only a
// holder of this barrier's root key makes or verifies the value, and two
// barriers never make the same one. Compare it with hmac.Equal. A barrier in
// no-encryption mode draws a new root key at every start, so its MAC does not
// verify after a restart. A sealed barrier returns ErrSealed.
func (b *StorageBarrier) RecordMAC(ctx context.Context, data []byte) ([]byte, error) {
	root, err := b.GetMasterKey(ctx)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(root)
	return recordMAC(root, data)
}

// recordMAC is RecordMAC under root, which the caller wipes.
func recordMAC(root, data []byte) ([]byte, error) {
	key, err := hkdf.Key(sha256.New, root, nil, recordMACLabel, sha256.Size)
	if err != nil {
		return nil, err
	}
	defer secure.Wipe(key)
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(data)
	return mac.Sum(nil), nil
}

// KeyFingerprintError is returned when a barrier's key fingerprint could not
// be made: the barrier is sealed, or its key could not be read or derived from.
type KeyFingerprintError struct {
	Err error
}

// Error returns a human-readable description.
func (e *KeyFingerprintError) Error() string {
	return "seal: cannot fingerprint the barrier key: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *KeyFingerprintError) Unwrap() error { return e.Err }
