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
	"crypto/cipher"
	"crypto/fips140"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"hash"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
)

// register adds an entry to a registry table for the length of the test.
func register[P any](t *testing.T, table map[string]entry[P], name string, e entry[P]) {
	t.Helper()
	if _, taken := table[name]; taken {
		t.Fatalf("%s is registered already", name)
	}
	table[name] = e
	t.Cleanup(func() { delete(table, name) })
}

// TestRegistry_RefusesIdentifierTheBuildDisallows registers algorithms that
// are not FIPS-approved and shows each is refused in FIPS 140 mode before its
// primitive sees the key, on reading, on writing and on use. The defaults stay
// allowed.
func TestRegistry_RefusesIdentifierTheBuildDisallows(t *testing.T) {
	const name = "TEST-NOT-APPROVED"
	keyed := 0
	register(t, aeads, name, entry[aeadFunc]{primitive: func(key []byte) (cipher.AEAD, error) {
		keyed++
		return newAES256GCM(key)
	}})
	register(t, kdfs, name, entry[kdfPrimitive]{primitive: kdfPrimitive{
		maxOutput: 32,
		derive: func(_, _ []byte, _ string, length int) ([]byte, error) {
			keyed++
			return make([]byte, length), nil
		},
	}})
	register(t, macs, name, entry[macFunc]{primitive: func(key []byte) hash.Hash {
		keyed++
		return hmac.New(sha256.New, key)
	}})

	key := bytes.Repeat([]byte{7}, 32)
	uses := map[string]struct {
		header Header
		stored []byte
		build  func(Header) error
	}{
		useAEAD: {Header{AEAD: name}, raw(name, "", ""), func(h Header) error {
			_, err := h.NewAEAD(key)
			return err
		}},
		useKDF: {Header{KDF: name, KDFOutputLength: 32}, raw("", name, "", 0, 0, 0, 32), func(h Header) error {
			_, err := h.DeriveKey(key, nil, "")
			return err
		}},
		useMAC: {Header{MAC: name}, raw("", "", name), func(h Header) error {
			_, err := h.NewMAC(key)
			return err
		}},
	}

	t.Run("refused in FIPS mode", func(t *testing.T) {
		t.Setenv("GOFIPS140", "latest")
		keyed = 0
		for use, tc := range uses {
			_, marshalErr := tc.header.MarshalBinary()
			_, _, parseErr := Parse(tc.stored)
			for step, err := range map[string]error{
				"MarshalBinary": marshalErr,
				"Parse":         parseErr,
				"build":         tc.build(tc.header),
			} {
				var unsupported *UnsupportedAlgorithmError
				if !errors.As(err, &unsupported) {
					t.Errorf("%s, %s: %v, want *UnsupportedAlgorithmError", use, step, err)
				} else if want := (UnsupportedAlgorithmError{Use: use, Name: name, FIPS: true}); *unsupported != want {
					t.Errorf("%s, %s: %+v, want %+v", use, step, *unsupported, want)
				} else if unsupported.Error() == (&UnsupportedAlgorithmError{Use: use, Name: name}).Error() {
					t.Errorf("%s, %s: the text does not say FIPS mode is the reason: %v", use, step, err)
				}
			}
		}
		if keyed != 0 {
			t.Errorf("a refused primitive saw the key %d times", keyed)
		}
		if _, err := (Header{AEAD: AES256GCM, KDF: HKDFSHA256, MAC: HMACSHA256, KDFOutputLength: 32}).MarshalBinary(); err != nil {
			t.Errorf("the defaults are refused in FIPS mode: %v", err)
		}
	})

	t.Run("allowed outside FIPS mode", func(t *testing.T) {
		if fips140.Enabled() {
			t.Log("this binary is always in FIPS mode; nothing to show")
			return
		}
		t.Setenv("GOFIPS140", "off")
		for use, tc := range uses {
			if _, _, err := Parse(tc.stored); err != nil {
				t.Errorf("%s: Parse: %v", use, err)
			}
			if err := tc.build(tc.header); err != nil {
				t.Errorf("%s: build: %v", use, err)
			}
		}
	})
}

// TestRegistry_RefusesUseTheHeaderDoesNotName: a header that names no
// algorithm for a use gives no default for it.
func TestRegistry_RefusesUseTheHeaderDoesNotName(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	_, aeadErr := Header{MAC: HMACSHA256}.NewAEAD(key)
	_, kdfErr := Header{AEAD: AES256GCM}.DeriveKey(key, nil, "")
	_, macErr := Header{AEAD: AES256GCM}.NewMAC(key)
	for use, err := range map[string]error{useAEAD: aeadErr, useKDF: kdfErr, useMAC: macErr} {
		var unsupported *UnsupportedAlgorithmError
		if !errors.As(err, &unsupported) || *unsupported != (UnsupportedAlgorithmError{Use: use}) {
			t.Errorf("%s: %v, want *UnsupportedAlgorithmError with no name", use, err)
		} else if unsupported.Error() == "" {
			t.Errorf("%s: the error has no text", use)
		}
	}
}

func TestHeader_NewAEAD(t *testing.T) {
	h := Header{AEAD: AES256GCM}
	key := bytes.Repeat([]byte{7}, 32)
	aad := mustMarshal(t, h)
	aead, err := h.NewAEAD(key)
	if err != nil {
		t.Fatal(err)
	}
	sealed := aead.Seal(nil, nil, []byte("secret"), aad)

	// The package that seals AES-256-GCM on main reads it: same cipher, same frame.
	if got, err := aesgcm.DecryptWithAAD(key, sealed, aad); err != nil || string(got) != "secret" {
		t.Errorf("aesgcm.DecryptWithAAD = %q, %v", got, err)
	}
	changed := mustMarshal(t, Header{AEAD: AES256GCM, MAC: HMACSHA256})
	if _, err := aead.Open(nil, nil, sealed, changed); err == nil {
		t.Error("data opened under another header")
	}

	for _, n := range []int{0, 16, 24, 31, 33} {
		var length *aesgcm.InvalidKeyLengthError
		if _, err := h.NewAEAD(make([]byte, n)); !errors.As(err, &length) {
			t.Errorf("a %d byte key: %v, want *aesgcm.InvalidKeyLengthError", n, err)
		}
	}
}

func TestHeader_DeriveKey(t *testing.T) {
	secret, salt := bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{8}, 16)
	for _, n := range []uint32{16, 32, 64} {
		got, err := Header{KDF: HKDFSHA256, KDFOutputLength: n}.DeriveKey(secret, salt, "label")
		if err != nil {
			t.Fatal(err)
		}
		want, err := hkdf.Key(sha256.New, secret, salt, "label", int(n))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%d bytes: got %x, want HKDF-SHA-256 %x", n, got, want)
		}
	}
	for _, n := range []uint32{0, 255*sha256.Size + 1, 1 << 31} {
		var malformed *MalformedHeaderError
		if _, err := (Header{KDF: HKDFSHA256, KDFOutputLength: n}).DeriveKey(secret, salt, ""); !errors.As(err, &malformed) {
			t.Errorf("%d bytes: %v, want *MalformedHeaderError", n, err)
		}
	}
}

func TestHeader_NewMAC(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	got, err := Header{MAC: HMACSHA256}.NewMAC(key)
	if err != nil {
		t.Fatal(err)
	}
	want := hmac.New(sha256.New, key)
	got.Write([]byte("message"))
	want.Write([]byte("message"))
	if !hmac.Equal(got.Sum(nil), want.Sum(nil)) {
		t.Error("the MAC is not HMAC-SHA-256")
	}
}
