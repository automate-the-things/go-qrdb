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

package sealtest_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

// TestAEADBarrier_SealsAndOpens proves that the fake really encrypts, and that
// a sealed one refuses both directions with the error it was given.
func TestAEADBarrier_SealsAndOpens(t *testing.T) {
	b := sealtest.NewAEADBarrier(t)
	ct, err := b.Encrypt([]byte("ca key"))
	if err != nil || b.IsSealed() || bytes.Contains(ct, []byte("ca key")) {
		t.Fatalf("Encrypt = %q, %v (sealed %v), want a ciphertext", ct, err, b.IsSealed())
	}
	errSealed := errors.New("sealed")
	b.SealWith(errSealed)
	if _, err := b.Encrypt(nil); !b.IsSealed() || !errors.Is(err, errSealed) {
		t.Fatalf("Encrypt on a sealed barrier: %v, want %v", err, errSealed)
	}
	if _, err := b.Decrypt(ct); !errors.Is(err, errSealed) {
		t.Fatalf("Decrypt on a sealed barrier: %v, want %v", err, errSealed)
	}
	b.Unseal()
	if pt, err := b.Decrypt(ct); err != nil || string(pt) != "ca key" {
		t.Fatalf("Decrypt after Unseal = %q, %v", pt, err)
	}
	if _, err := sealtest.NewAEADBarrier(t).Decrypt(ct); err == nil {
		t.Fatal("a second barrier opened the first one's ciphertext")
	}
}
