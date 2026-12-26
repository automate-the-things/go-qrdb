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

// SealMode identifies the sealing mode.
type SealMode int

const (
	// SealModeAuto selects the best available sealing mode automatically.
	SealModeAuto SealMode = iota

	// SealModeShamir uses Shamir secret sharing for seal/unseal operations.
	SealModeShamir
)

// EncryptionBarrier provides encryption/decryption using the master key.
// Unlike the full StorageBarrier struct, this interface exposes only the
// cryptographic operations needed by consumers.
type EncryptionBarrier interface {
	// Encrypt encrypts plaintext using the master key.
	Encrypt(plaintext []byte) ([]byte, error)

	// Decrypt decrypts ciphertext using the master key.
	Decrypt(ciphertext []byte) ([]byte, error)

	// IsSealed reports whether the barrier is in sealed state.
	IsSealed() bool
}
