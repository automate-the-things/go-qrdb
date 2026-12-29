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

package sealtest

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// AEADBarrier is a minimal real AES-GCM seal.EncryptionBarrier under a random
// key: what a test stores through it is genuinely wrapped and unwrapped, with
// no root key, strategy or backend to set up. It starts unsealed.
type AEADBarrier struct {
	aead      cipher.AEAD
	sealedErr atomic.Pointer[error]
}

// Compile-time check that the fake satisfies the seam.
var _ seal.EncryptionBarrier = (*AEADBarrier)(nil)

// NewAEADBarrier returns an unsealed AEADBarrier with a fresh key.
func NewAEADBarrier(tb testing.TB) *AEADBarrier {
	tb.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		tb.Fatalf("generate barrier key: %v", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		tb.Fatalf("NewCipher: %v", err)
	}
	// The FIPS-approved construction: it samples the nonce itself and prepends it.
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		tb.Fatalf("NewGCMWithRandomNonce: %v", err)
	}
	return &AEADBarrier{aead: aead}
}

// SealWith seals the barrier: every Encrypt and Decrypt fails with err until
// Unseal.
func (b *AEADBarrier) SealWith(err error) { b.sealedErr.Store(&err) }

// Unseal opens the barrier again under the same key.
func (b *AEADBarrier) Unseal() { b.sealedErr.Store(nil) }

// IsSealed implements seal.EncryptionBarrier.
func (b *AEADBarrier) IsSealed() bool { return b.sealedErr.Load() != nil }

// Encrypt implements seal.EncryptionBarrier.
func (b *AEADBarrier) Encrypt(plaintext []byte) ([]byte, error) {
	if err := b.sealedErr.Load(); err != nil {
		return nil, *err
	}
	// The AEAD takes an empty nonce (its NonceSize is 0) and draws its own.
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return b.aead.Seal(nil, nonce, plaintext, nil), nil
}

// Decrypt implements seal.EncryptionBarrier.
func (b *AEADBarrier) Decrypt(ciphertext []byte) ([]byte, error) {
	if err := b.sealedErr.Load(); err != nil {
		return nil, *err
	}
	return b.aead.Open(nil, nil, ciphertext, nil)
}
