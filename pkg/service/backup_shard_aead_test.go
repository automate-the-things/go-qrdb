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

package service

import (
	"bytes"
	"crypto/cipher"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// testBackupAEAD returns the default AEAD of a backup over dek, and the stored
// form of the algorithm header that names it.
func testBackupAEAD(t *testing.T, dek []byte) (cipher.AEAD, []byte) {
	t.Helper()
	h := algparams.Header{AEAD: algparams.AES256GCM}
	header, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	aead, err := h.NewAEAD(dek)
	if err != nil {
		t.Fatalf("NewAEAD: %v", err)
	}
	return aead, header
}

// TestEncryptShard_FreshNonceEachSeal pins the property that makes the
// nil-nonce gcm.Seal in encryptShard safe: the AEAD owns nonce generation, so
// two Seals of the same plaintext under the same key and AAD differ, and both
// open to the original plaintext.
func TestEncryptShard_FreshNonceEachSeal(t *testing.T) {
	dek := bytes.Repeat([]byte{0x5a}, 32)
	gcm, header := testBackupAEAD(t, dek)
	aad := buildShardAAD("backup-1", "dest", 7, envelopeFormatVersion, header)
	plaintext := []byte("shard plaintext")

	a, err := encryptShard(gcm, aad, plaintext)
	if err != nil {
		t.Fatalf("encryptShard (1): %v", err)
	}
	b, err := encryptShard(gcm, aad, plaintext)
	if err != nil {
		t.Fatalf("encryptShard (2): %v", err)
	}
	if bytes.Equal(a, b) {
		t.Fatal("two Seals of the same plaintext produced identical ciphertext -- nonce reuse")
	}
	for i, sealed := range [][]byte{a, b} {
		got, err := decryptShard(gcm, aad, sealed)
		if err != nil {
			t.Fatalf("decryptShard (%d): %v", i+1, err)
		}
		if !bytes.Equal(got, plaintext) {
			t.Fatalf("decryptShard (%d) returned %q, want %q", i+1, got, plaintext)
		}
	}
}

// TestEncryptShard_WrongAADFailsOpen is the companion: the same sealed bytes
// must not open under a different shard's AAD.
func TestEncryptShard_WrongAADFailsOpen(t *testing.T) {
	gcm, header := testBackupAEAD(t, bytes.Repeat([]byte{0x5a}, 32))
	sealed, err := encryptShard(gcm, buildShardAAD("backup-1", "dest", 7, envelopeFormatVersion, header), []byte("x"))
	if err != nil {
		t.Fatalf("encryptShard: %v", err)
	}
	if _, err := decryptShard(gcm, buildShardAAD("backup-1", "dest", 8, envelopeFormatVersion, header), sealed); err == nil {
		t.Fatal("decryptShard opened a shard sealed for a different shard ID")
	}
}
