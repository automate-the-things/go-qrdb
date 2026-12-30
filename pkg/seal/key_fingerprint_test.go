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
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// keyFingerprint returns b's key fingerprint, failing the test on an error.
func keyFingerprint(t *testing.T, b *StorageBarrier) string {
	t.Helper()
	fp, err := b.KeyFingerprint(context.Background())
	if err != nil {
		t.Fatalf("KeyFingerprint: %v", err)
	}
	return fp
}

// One root key has one fingerprint, kept across a seal and unseal; another
// root key has another; and a fingerprint is 16 hex bytes.
func TestKeyFingerprint_NamesTheRootKey(t *testing.T) {
	parallelUnderFIPS(t)
	ctx := context.Background()
	b := newUnsealedStorageBarrier(t)
	before := keyFingerprint(t, b)
	if raw, err := hex.DecodeString(before); err != nil || len(raw) != keyFingerprintLen {
		t.Fatalf("fingerprint %q is not %d hex bytes: %v", before, keyFingerprintLen, err)
	}
	if other := keyFingerprint(t, newUnsealedStorageBarrier(t)); other == before {
		t.Fatal("two root keys share a fingerprint")
	}
	if err := b.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if err := b.Unseal(ctx, MustCredentials(ctx, []byte("pw"))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	if after := keyFingerprint(t, b); after != before {
		t.Fatalf("an unseal changed the fingerprint: %q then %q", before, after)
	}
}

// A sealed barrier cannot be fingerprinted; a no-encryption barrier holds no
// lasting key and has an empty fingerprint.
func TestKeyFingerprint_SealedAndNone(t *testing.T) {
	parallelUnderFIPS(t)
	sealed := newUnsealedStorageBarrier(t)
	if err := sealed.Seal(); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	fp, err := sealed.KeyFingerprint(context.Background())
	var fpErr *KeyFingerprintError
	if !errors.As(err, &fpErr) || !errors.Is(err, ErrSealed) || fp != "" {
		t.Fatalf("sealed: KeyFingerprint = %q, %v; want *KeyFingerprintError wrapping ErrSealed", fp, err)
	}
	if !strings.Contains(err.Error(), "fingerprint") {
		t.Fatalf("error %q names no operation", err)
	}

	none, _ := newNoneBarrier(t)
	if fp := keyFingerprint(t, none); fp != "" {
		t.Fatalf("none: KeyFingerprint = %q, want empty", fp)
	}
}
