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

package algparams

import (
	"bytes"
	"crypto/fips140"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha512"
	"errors"
	"hash"
	"testing"

	"golang.org/x/crypto/chacha20poly1305"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
)

// TestRegistry_FIPSRefusesChaCha20Poly1305: FIPS 140 mode refuses the
// identifier when it is written, when it is read and when the cipher is built,
// each time before the key is looked at, and leaves the approved identifiers
// usable.
func TestRegistry_FIPSRefusesChaCha20Poly1305(t *testing.T) {
	t.Setenv("GOFIPS140", "latest")
	h := Header{AEAD: ChaCha20Poly1305}
	_, marshalErr := h.MarshalBinary()
	_, _, parseErr := Parse(raw(ChaCha20Poly1305, "", ""))
	// A key of the wrong length: its error would show that the key was read.
	_, buildErr := h.NewAEAD([]byte("short"))
	for step, err := range map[string]error{"MarshalBinary": marshalErr, "Parse": parseErr, "NewAEAD": buildErr} {
		var unsupported *UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) {
			t.Errorf("%s: %v, want *UnsupportedAlgorithmError", step, err)
		} else if want := (UnsupportedAlgorithmError{Use: useAEAD, Name: ChaCha20Poly1305, FIPS: true}); *unsupported != want {
			t.Errorf("%s: %+v, want %+v", step, *unsupported, want)
		}
	}
	for _, approved := range []Header{
		{AEAD: AES256GCM, KDF: HKDFSHA384, MAC: HMACSHA384, KDFOutputLength: 32},
		{AEAD: AES256GCM, KDF: HKDFSHA512, MAC: HMACSHA512, KDFOutputLength: 32},
	} {
		if _, err := approved.MarshalBinary(); err != nil {
			t.Errorf("the approved identifiers are refused in FIPS mode: %v", err)
		}
	}
}

// TestChaCha20Poly1305_StoredFrame: a sealing is nonce, ciphertext and tag, as
// AES-256-GCM's is, with a fresh nonce each time, and the cipher is the one the
// identifier names.
func TestChaCha20Poly1305_StoredFrame(t *testing.T) {
	if fips140.Enabled() {
		t.Log("this binary is always in FIPS mode; TestRegistry_FIPSRefusesChaCha20Poly1305 holds the refusal")
		return
	}
	t.Setenv("GOFIPS140", "off")
	key := bytes.Repeat([]byte{7}, chacha20poly1305.KeySize)
	aad := []byte("header")
	plaintext := []byte("a record")

	aead, err := Header{AEAD: ChaCha20Poly1305}.NewAEAD(key)
	if err != nil {
		t.Fatalf("NewAEAD: %v", err)
	}
	if aead.NonceSize() != 0 || aead.Overhead() != 12+16 {
		t.Fatalf("NonceSize %d, Overhead %d; want 0 and 28", aead.NonceSize(), aead.Overhead())
	}
	prefix := []byte("stored first")
	out := aead.Seal(bytes.Clone(prefix), nil, plaintext, aad)
	sealed, ok := bytes.CutPrefix(out, prefix)
	if !ok || len(sealed) != len(plaintext)+aead.Overhead() {
		t.Fatalf("Seal = %x, want it appended to dst with %d bytes more than the plaintext", out, aead.Overhead())
	}
	if again := aead.Seal(nil, nil, plaintext, aad); bytes.Equal(again[:12], sealed[:12]) {
		t.Error("two sealings drew the same nonce")
	}

	independent, err := chacha20poly1305.New(key)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := independent.Open(nil, sealed[:12], sealed[12:], aad); err != nil || !bytes.Equal(got, plaintext) {
		t.Errorf("ChaCha20-Poly1305 of the same key opens %q, %v; want %q", got, err, plaintext)
	}
	if got, err := aead.Open(bytes.Clone(prefix), nil, sealed, aad); err != nil || !bytes.Equal(got, append(bytes.Clone(prefix), plaintext...)) {
		t.Errorf("Open = %q, %v; want the plaintext appended to dst", got, err)
	}
	if _, err := aead.Open(nil, nil, sealed, []byte("other")); err == nil {
		t.Error("a sealing opened under other associated data")
	}
	var short *aesgcm.DataTooShortError
	if _, err := aead.Open(nil, nil, sealed[:aead.Overhead()-1], aad); !errors.As(err, &short) {
		t.Errorf("Open of a cut sealing: %v, want *aesgcm.DataTooShortError", err)
	}
	var length *aesgcm.InvalidKeyLengthError
	if _, err := (Header{AEAD: ChaCha20Poly1305}).NewAEAD(key[:16]); !errors.As(err, &length) {
		t.Errorf("NewAEAD with 16 bytes: %v, want *aesgcm.InvalidKeyLengthError", err)
	}

	nonce := make([]byte, 12)
	for name, call := range map[string]func(){
		"Seal": func() { aead.Seal(nil, nonce, plaintext, aad) },
		"Open": func() { _, _ = aead.Open(nil, nonce, sealed, aad) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s accepted a nonce from its caller", name)
				}
			}()
			call()
		}()
	}
}

// TestSHA2Primitives: the SHA-384 and SHA-512 identifiers build HKDF and HMAC
// over the hash they name, up to the longest output HKDF allows.
func TestSHA2Primitives(t *testing.T) {
	secret := bytes.Repeat([]byte{7}, 32)
	salt := bytes.Repeat([]byte{9}, 32)
	for _, tc := range []struct {
		kdf, mac string
		newHash  func() hash.Hash
		size     int
	}{
		{HKDFSHA384, HMACSHA384, sha512.New384, sha512.Size384},
		{HKDFSHA512, HMACSHA512, sha512.New, sha512.Size},
	} {
		want, err := hkdf.Key(tc.newHash, secret, salt, "info", 255*tc.size)
		if err != nil {
			t.Fatal(err)
		}
		h := Header{KDF: tc.kdf, KDFOutputLength: uint32(len(want))}
		if got, err := h.DeriveKey(secret, salt, "info"); err != nil || !bytes.Equal(got, want) {
			t.Errorf("DeriveKey is not %s: %v", tc.kdf, err)
		}
		h.KDFOutputLength++
		var malformed *MalformedHeaderError
		if _, err := h.DeriveKey(secret, salt, "info"); !errors.As(err, &malformed) {
			t.Errorf("%s beyond the longest output: %v, want *MalformedHeaderError", tc.kdf, err)
		}

		mac, err := Header{MAC: tc.mac}.NewMAC(secret)
		if err != nil {
			t.Errorf("NewMAC(%s): %v", tc.mac, err)
			continue
		}
		independent := hmac.New(tc.newHash, secret)
		mac.Write([]byte("message"))
		independent.Write([]byte("message"))
		if !hmac.Equal(mac.Sum(nil), independent.Sum(nil)) {
			t.Errorf("NewMAC is not %s", tc.mac)
		}
	}
}
