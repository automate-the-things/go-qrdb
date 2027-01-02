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
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestDEKKeyring_RecordCarriesHeaderPerVersion: every version of the default
// keyring and of a named key stores the header of its algorithm, the default
// one included, in the record and in front of the key inside the wrapped key,
// and the status reads the algorithm from the record.
func TestDEKKeyring_RecordCarriesHeaderPerVersion(t *testing.T) {
	ctx := context.Background()
	k, stores := newTestKeyring(t) // its provider "wraps" by copying
	mustEncrypt(t, k, "acme", []byte("x"), nil)
	if _, err := k.Rotate(ctx, "acme"); err != nil {
		t.Fatal(err)
	}
	mustCreateKey(t, k, "acme", "orders")
	if _, err := k.RotateKey(ctx, "acme", "orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := k.Retire(ctx, "acme", 1); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"", "orders"} {
		rec := storedRecord(t, stores, "acme", name)
		if rec.Format != 3 || len(rec.Versions) != 2 {
			t.Fatalf("record of %q: format %d with %d versions, want format 3 with 2", name, rec.Format, len(rec.Versions))
		}
		for _, v := range rec.Versions {
			if !bytes.Equal(v.Header, defaultHeader()) {
				t.Errorf("record of %q, version %d: header %x, want %x", name, v.Version, v.Header, defaultHeader())
			}
			if v.RetiredAt != nil {
				continue // its key is gone, its header stays
			}
			if key, ok := bytes.CutPrefix(v.WrappedKey, v.Header); !ok || len(key) != KeySize {
				t.Errorf("record of %q, version %d: the wrapped key does not hold the header and a %d-byte key", name, v.Version, KeySize)
			}
		}
	}

	st, err := k.Status(ctx, "acme")
	if err != nil || st.Algorithm != algparams.AES256GCM {
		t.Fatalf("Status = %+v, %v; want algorithm %s", st, err, algparams.AES256GCM)
	}
	info, err := k.DestroyKey(ctx, "acme", "orders")
	if err != nil || info.Algorithm != algparams.AES256GCM {
		t.Fatalf("DestroyKey = %+v, %v; want algorithm %s", info, err, algparams.AES256GCM)
	}
}

// TestDEKKeyring_RefusesARecordWithoutAUsableHeader: a format-3 record is
// refused when any of its versions, a retired one included, has no header, a
// malformed one, one naming an algorithm this build does not have, or one that
// names something other than an AEAD.
func TestDEKKeyring_RefusesARecordWithoutAUsableHeader(t *testing.T) {
	ctx := context.Background()
	kdfOnly, err := algparams.Header{KDF: algparams.HKDFSHA256, KDFOutputLength: KeySize}.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		header []byte
		want   any
	}{
		"missing":        {nil, new(*algparams.MissingHeaderError)},
		"truncated":      {defaultHeader()[:5], new(*algparams.MalformedHeaderError)},
		"trailing bytes": {append(defaultHeader(), 0), new(*algparams.MalformedHeaderError)},
		"unknown AEAD":   {bytes.Replace(defaultHeader(), []byte("GCM"), []byte("XYZ"), 1), new(*algparams.UnsupportedAlgorithmError)},
		"KDF alone":      {kdfOnly, new(*algparams.MalformedHeaderError)},
	} {
		for version, index := range map[string]int{"retired": 0, "current": 1} {
			t.Run(name+", "+version, func(t *testing.T) {
				k, stores := newTestKeyring(t)
				sealed := mustEncrypt(t, k, "acme", []byte("x"), nil)
				if _, err := k.Rotate(ctx, "acme"); err != nil {
					t.Fatal(err)
				}
				if _, err := k.Retire(ctx, "acme", 1); err != nil {
					t.Fatal(err)
				}
				rec := storedRecord(t, stores, "acme", "")
				rec.Versions[index].Header = tc.header
				putStoredRecord(t, stores, "acme", "", rec)
				for op, err := range map[string]error{
					"status":  second(k.Status(ctx, "acme")),
					"encrypt": second(k.Encrypt(ctx, "acme", []byte("x"), nil)),
					"decrypt": second(k.Decrypt(ctx, "acme", sealed.Ciphertext, nil)),
					"rotate":  second(k.Rotate(ctx, "acme")),
				} {
					if !errors.Is(err, ErrCorruptKeyring) || !errors.As(err, tc.want) {
						t.Errorf("%s: err = %v, want ErrCorruptKeyring wrapping %T", op, err, tc.want)
					}
				}
			})
		}
	}
}

// TestDEKKeyring_RefusesTheFormatWithoutHeader: a format-2 record, whose
// wrapped keys name no algorithm, is refused by type and left as it is.
func TestDEKKeyring_RefusesTheFormatWithoutHeader(t *testing.T) {
	ctx := context.Background()
	k, stores := newTestKeyring(t)
	store, err := stores.Resolve(ctx, "acme")
	if err != nil {
		t.Fatal(err)
	}
	old := []byte(`{"format":2,"current":1,"versions":[{"version":1,"wrapped_key":"AAAA","provider_id":"software","key_ref":"acme","created_at":"2026-01-01T00:00:00Z"}]}`)
	if err := store.Put(ctx, keyringStoreKey, old); err != nil {
		t.Fatal(err)
	}
	for op, err := range map[string]error{
		"status":  second(k.Status(ctx, "acme")),
		"encrypt": second(k.Encrypt(ctx, "acme", []byte("x"), nil)),
		"decrypt": second(k.Decrypt(ctx, "acme", validLookingCiphertext(), nil)),
		"rotate":  second(k.Rotate(ctx, "acme")),
	} {
		var le *LegacyKeyringFormatError
		if !errors.As(err, &le) || le.Format != 2 || errors.Is(err, ErrCorruptKeyring) {
			t.Errorf("%s: err = %v, want *LegacyKeyringFormatError for format 2", op, err)
		}
	}
	if got := rawRecord(t, stores, "acme", ""); !bytes.Equal(got, old) {
		t.Errorf("the refused record was rewritten: %s", got)
	}
}

// TestDEKKeyring_WrappedHeaderMustMatchTheRecord: the header inside the
// wrapped key decides whether the record's own is the one it was written with.
func TestDEKKeyring_WrappedHeaderMustMatchTheRecord(t *testing.T) {
	ctx := context.Background()
	k, stores := newTestKeyring(t) // its provider "wraps" by copying
	sealed := mustEncrypt(t, k, "acme", []byte("x"), nil)
	rec := storedRecord(t, stores, "acme", "")
	rec.Versions[0].WrappedKey[len(rec.Versions[0].Header)-1] ^= 1
	putStoredRecord(t, stores, "acme", "", rec)
	for op, err := range map[string]error{
		"encrypt": second(k.Encrypt(ctx, "acme", []byte("x"), nil)),
		"decrypt": second(k.Decrypt(ctx, "acme", sealed.Ciphertext, nil)),
		"rewrap":  second(k.RewrapKey(ctx, "acme", "", 1)),
	} {
		if !errors.Is(err, ErrKeyWrapFailed) || !strings.Contains(err.Error(), "name different algorithms") {
			t.Errorf("%s: err = %v, want ErrKeyWrapFailed naming the mismatch", op, err)
		}
	}
}

// TestDEKCiphertext_NoCipherWithoutAlgorithmOrKey: a version without a header,
// a key of the wrong length and a header that names no AEAD each seal and open
// nothing.
func TestDEKCiphertext_NoCipherWithoutAlgorithmOrKey(t *testing.T) {
	var crypto *CryptoError
	var missing *algparams.MissingHeaderError
	if _, err := seal("acme", &versionRecord{Version: 1}, goldenDEKKey(), nil, nil); !errors.As(err, &crypto) || !errors.As(err, &missing) {
		t.Errorf("seal without a header: err = %v, want *CryptoError wrapping *MissingHeaderError", err)
	}
	v := goldenSealingVersion()
	if _, err := seal("acme", v, goldenDEKKey()[1:], nil, nil); !errors.As(err, &crypto) {
		t.Errorf("seal with a short key: err = %v, want *CryptoError", err)
	}
	k, stores := newTestKeyring(t)
	ct, err := parseCiphertext(mustEncrypt(t, k, "acme", []byte("x"), nil).Ciphertext, "")
	if err != nil {
		t.Fatal(err)
	}
	ct.algorithm = algparams.Header{}
	if _, err := k.open(context.Background(), "acme", storedRecord(t, stores, "acme", ""), ct, nil); !errors.As(err, &crypto) {
		t.Errorf("open without an AEAD: err = %v, want *CryptoError", err)
	}
}

// TestDEKCiphertext_RefusesFormatsWithoutHeader: ciphertexts of formats 1 and
// 2, and one of the current formats with no algorithm header, are refused as
// malformed.
func TestDEKCiphertext_RefusesFormatsWithoutHeader(t *testing.T) {
	ctx := context.Background()
	k, _ := newTestKeyring(t)
	def := mustEncrypt(t, k, "acme", []byte("value"), nil).Ciphertext
	mustCreateKey(t, k, "acme", "orders")
	named := mustEncryptKey(t, k, "acme", "orders", []byte("value"), nil).Ciphertext

	// without drops the algorithm header and sets the format byte.
	without := func(ct []byte, format byte) []byte {
		out := append(bytes.Clone(ct[:headerLen]), ct[headerLen+len(defaultHeader()):]...)
		out[4] = format
		return append(out, make([]byte, len(defaultHeader()))...)
	}
	open := map[string]func([]byte) error{
		"default": func(ct []byte) error { return second(k.Decrypt(ctx, "acme", ct, nil)) },
		"rewrap":  func(ct []byte) error { return second(k.Rewrap(ctx, "acme", ct, nil)) },
		"named":   func(ct []byte) error { return second(k.DecryptKey(ctx, "acme", "orders", ct, nil)) },
	}
	for name, from := range map[string][]byte{"default": def, "rewrap": def, "named": named} {
		if err := open[name](from); err != nil {
			t.Fatalf("%s: the current format is refused: %v", name, err)
		}
		for _, format := range []byte{1, 2, from[4]} {
			err := open[name](without(from, format))
			var malformed *MalformedCiphertextError
			if !errors.As(err, &malformed) || !errors.Is(err, ErrMalformedCiphertext) {
				t.Errorf("%s: format %d without a header: err = %v, want *MalformedCiphertextError", name, format, err)
			}
		}
	}
}

// TestDEKCiphertext_TamperedHeaderFailsOpen: no change to a byte of the
// algorithm header opens, and the refusal keeps its typed reason.
func TestDEKCiphertext_TamperedHeaderFailsOpen(t *testing.T) {
	ctx := context.Background()
	k, stores := newTestKeyring(t)
	ct := mustEncrypt(t, k, "acme", []byte("value"), nil).Ciphertext
	for i := headerLen; i < headerLen+len(defaultHeader()); i++ {
		for bit := range 8 {
			forged := bytes.Clone(ct)
			forged[i] ^= 1 << bit
			_, err := k.Decrypt(ctx, "acme", forged, nil)
			if !errors.Is(err, ErrMalformedCiphertext) && !errors.Is(err, ErrAuthenticationFailed) {
				t.Fatalf("header byte %d, bit %d: err = %v, want a refused ciphertext", i-headerLen, bit, err)
			}
		}
	}

	other := bytes.Replace(ct, []byte("GCM"), []byte("XYZ"), 1)
	_, err := k.Decrypt(ctx, "acme", other, nil)
	var malformed *MalformedCiphertextError
	var unsupported *algparams.UnsupportedAlgorithmError
	if !errors.As(err, &malformed) || !errors.As(err, &unsupported) || err.Error() != malformed.Error() {
		t.Fatalf("unknown algorithm: err = %v, want *MalformedCiphertextError and *UnsupportedAlgorithmError", err)
	}
	short := ct[:headerLen+len(defaultHeader())+gcmOverhead-1]
	if _, err := k.Decrypt(ctx, "acme", short, nil); !errors.Is(err, ErrMalformedCiphertext) {
		t.Fatalf("nothing sealed after the header: err = %v, want ErrMalformedCiphertext", err)
	}

	// This build has one AEAD, so a second header that parses is put behind
	// the parser. A ciphertext naming another algorithm than its version is
	// refused, and so is one whose version was changed to agree with it: the
	// header is part of the associated data.
	parsed, err := parseCiphertext(ct, "")
	if err != nil {
		t.Fatal(err)
	}
	parsed.prefix = bytes.Clone(parsed.prefix)
	parsed.prefix[len(parsed.prefix)-1] ^= 1
	rec := storedRecord(t, stores, "acme", "")
	if _, err := k.open(ctx, "acme", rec, parsed, nil); !errors.Is(err, ErrAuthenticationFailed) || !strings.Contains(errors.Unwrap(err).Error(), "different algorithms") {
		t.Fatalf("header of another algorithm: err = %v, want ErrAuthenticationFailed for the mismatch", err)
	}
	v := &rec.Versions[0]
	v.Header = parsed.prefix[headerLen:]
	copy(v.WrappedKey, v.Header)
	if _, err := k.open(ctx, "acme", rec, parsed, nil); !errors.Is(err, ErrAuthenticationFailed) {
		t.Fatalf("changed header in ciphertext and version: err = %v, want ErrAuthenticationFailed", err)
	}
}
