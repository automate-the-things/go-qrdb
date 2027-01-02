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

package dek

import (
	"context"
	"errors"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestDEKKeyring_NonDefaultRoundTripsAfterReopen: a key version created under
// an AEAD that is not the default keeps it for every ciphertext made with it. A
// keyring opened later over the same stores, which creates versions with the
// default, reads the ciphertext, goes on using the version, and moves to the
// default with the next rotation. In FIPS mode no such version is created.
func TestDEKKeyring_NonDefaultRoundTripsAfterReopen(t *testing.T) {
	ctx := context.Background()
	k, stores := newTestKeyring(t)
	k.algorithms = algparams.Selection{AEAD: algparams.ChaCha20Poly1305}
	aad := []byte("row 7")

	first, err := k.Encrypt(ctx, "acme", []byte("first"), aad)
	if quicraftseal.FIPSEnabled() {
		var unsupported *algparams.UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || !unsupported.FIPS {
			t.Fatalf("Encrypt in FIPS mode: %v, want the FIPS refusal", err)
		}
		if raw := rawRecord(t, stores, "acme", ""); raw != nil {
			t.Fatalf("a refused key version was stored: %s", raw)
		}
		return
	}
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}

	reopened, err := NewKeyring(stores, WithKeyWrapRegistry(testKeyWrapRegistry()))
	if err != nil {
		t.Fatalf("NewKeyring: %v", err)
	}
	second := mustEncrypt(t, reopened, "acme", []byte("second"), aad)
	if st, err := reopened.Status(ctx, "acme"); err != nil || st.Algorithm != algparams.ChaCha20Poly1305 {
		t.Fatalf("Status after a reopen = %+v, %v; want algorithm %s", st, err, algparams.ChaCha20Poly1305)
	}
	if st, err := reopened.Rotate(ctx, "acme"); err != nil || st.Algorithm != algparams.AES256GCM {
		t.Fatalf("Rotate after a reopen = %+v, %v; want algorithm %s", st, err, algparams.AES256GCM)
	}
	third := mustEncrypt(t, reopened, "acme", []byte("third"), aad)

	for want, sealed := range map[string]*Sealed{"first": first, "second": second, "third": third} {
		got, err := reopened.Decrypt(ctx, "acme", sealed.Ciphertext, aad)
		if err != nil || string(got.Plaintext) != want {
			t.Errorf("Decrypt of %q, version %d = %+v, %v", want, sealed.Version, got, err)
		}
	}
	for i, want := range []string{algparams.ChaCha20Poly1305, algparams.AES256GCM} {
		v := storedRecord(t, stores, "acme", "").Versions[i]
		if h, _, err := algparams.Parse(v.Header); err != nil || h != (algparams.Header{AEAD: want}) {
			t.Errorf("version %d: header %+v, %v; want %s", v.Version, h, err, want)
		}
	}
}
