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

package credentials

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	sealedValueFormat       = "credential-sealed-value"
	sealedValueVersionConst = "credentials.sealedMagic"
	// sealedValueVersion is the version the magic carries ("QCK2").
	sealedValueVersion = uint64(2)
	goldenSealedPlain  = "golden credential value"

	// The v2 framing, algorithm header and authenticated data, pinned here as
	// literals and not read from the package's constants, so a writer that
	// changes any fails decodeSealedV2 even when the magic and length still
	// match. The header is its layout version, the counted names of the AEAD,
	// the KDF (none) and the MAC (none), and the length of its parameters.
	sealedV2Header    = "\x01\x0bAES-256-GCM\x00\x00\x00\x00"
	sealedV2Magic     = "QCK2"
	sealedV2NonceSize = 12
	sealedV2TagSize   = 16
	sealedV2AADPrefix = "go-qrdb credential value\x00"
)

// decodeSealedV2 opens a QCK2 sealed value stored under key the way a v2
// reader does, independently of the package's open path: the magic, the
// algorithm header, then AES-256-GCM with a 12-byte nonce before the
// ciphertext and the 16-byte tag after it, authenticated by
// sealedV2AADPrefix, the header and the key.
func decodeSealedV2(dataKey []byte, key string, raw []byte) ([]byte, error) {
	if !bytes.HasPrefix(raw, []byte(sealedV2Magic)) {
		return nil, fmt.Errorf("magic %q, want %q", raw[:min(len(raw), len(sealedV2Magic))], sealedV2Magic)
	}
	body, ok := bytes.CutPrefix(raw[len(sealedV2Magic):], []byte(sealedV2Header))
	if !ok {
		return nil, fmt.Errorf("no AES-256-GCM algorithm header after the magic")
	}
	if len(body) < sealedV2NonceSize+sealedV2TagSize {
		return nil, fmt.Errorf("frame of %d bytes is shorter than nonce and tag", len(body))
	}
	block, err := aes.NewCipher(dataKey)
	if err != nil {
		return nil, err
	}
	// NewGCMWithRandomNonce is the GCM constructor fips140=only allows;
	// NewGCMWithNonceSize is refused there. Its Open reads the nonce from the
	// front of the ciphertext, which is the v2 frame after the header:
	// nonce || ciphertext || tag. It carries the nonce inside the ciphertext,
	// so its NonceSize is 0 and its Overhead is the nonce and the tag; both are
	// checked against the pinned v2 literals, and the AAD stays checked.
	gcm, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	if gcm.NonceSize() != 0 {
		return nil, fmt.Errorf("AEAD takes a %d-byte separate nonce, want the %d-byte nonce inside the frame", gcm.NonceSize(), sealedV2NonceSize)
	}
	if gcm.Overhead() != sealedV2NonceSize+sealedV2TagSize {
		return nil, fmt.Errorf("AEAD overhead %d bytes, want %d-byte nonce plus %d-byte tag", gcm.Overhead(), sealedV2NonceSize, sealedV2TagSize)
	}
	return gcm.Open(nil, nil, body, []byte(sealedV2AADPrefix+sealedV2Header+key))
}

func goldenSealedKey() string     { return credentialPrefix + "golden" }
func goldenSealedDataKey() []byte { return bytes.Repeat([]byte{0x3c}, dataKeySize) }

// sealedMagicOf is the magic a sealed value of version v starts with.
func sealedMagicOf(v uint64) string { return fmt.Sprintf("QCK%d", v) }

// TestCredentialSealedValueGolden_Current guards the sealed credential value
// format at the version its magic carries: the magic byte for byte and the
// frame's length (the nonce and tag are random), and keeps one sealed value
// of the current format as a fixture.
func TestCredentialSealedValueGolden_Current(t *testing.T) {
	if sealedMagic != sealedMagicOf(sealedValueVersion) {
		t.Fatalf("sealedMagic is %q, the golden test's version %d says %q.\n%s",
			sealedMagic, sealedValueVersion, sealedMagicOf(sealedValueVersion), formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
	ss := &sealedStore{inner: seal.NewMemoryBackend(), key: &storeKey{algorithms: defaultAlgorithms, key: goldenSealedDataKey()}}
	fresh, err := ss.seal(context.Background(), goldenSealedKey(), []byte(goldenSealedPlain))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	blob := formatgolden.Value(t, sealedValueFormat, sealedValueVersion, "bin",
		func(b []byte) ([]byte, error) { return b, nil },
		func() []byte { return fresh })
	// The fixture is compared to itself once it exists, so fresh output is
	// decoded on its own with the pinned v2 framing and authenticated data:
	// a write an older reader would refuse fails here.
	plain, err := decodeSealedV2(goldenSealedDataKey(), goldenSealedKey(), fresh)
	if err != nil {
		t.Fatalf("a v2 reader cannot open a freshly sealed value: %v.\n%s", err, formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
	if string(plain) != goldenSealedPlain {
		t.Fatalf("a v2 reader opens a freshly sealed value as %q, want %q.\n%s", plain, goldenSealedPlain, formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
	formatgolden.Current(t, sealedValueFormat, sealedValueVersionConst, sealedValueVersion, "bin", blob)
	if !bytes.HasPrefix(fresh, blob[:len(sealedMagic)]) || len(fresh) != len(blob) {
		t.Fatalf("sealed value %q... (%d bytes) does not match the frame of golden fixture %q... (%d bytes).\n%s",
			fresh[:len(sealedMagic)], len(fresh), blob[:len(sealedMagic)], len(blob), formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
}

// TestCredentialSealedValueGolden_DecodeRefusesChangedWrite proves the
// independent v2 decode guards more than the magic and length: a QCK2 value
// of the same length sealed with other authenticated data does not open.
func TestCredentialSealedValueGolden_DecodeRefusesChangedWrite(t *testing.T) {
	body, err := sealWithHeader(defaultAlgorithms, goldenSealedDataKey(), []byte(goldenSealedPlain), "go-qrdb credential value\x01", goldenSealedKey())
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	changed := append([]byte(sealedV2Magic), body...)
	if _, err := decodeSealedV2(goldenSealedDataKey(), goldenSealedKey(), changed); err == nil {
		t.Fatal("a QCK2 value sealed with other authenticated data opened as v2")
	}
	ok := append([]byte(sealedV2Magic), mustSealV2(t)...)
	if len(ok) != len(changed) {
		t.Fatalf("lengths differ: %d and %d", len(ok), len(changed))
	}
	if plain, err := decodeSealedV2(goldenSealedDataKey(), goldenSealedKey(), ok); err != nil || string(plain) != goldenSealedPlain {
		t.Fatalf("decode of a v2 value: %q, %v", plain, err)
	}
}

func mustSealV2(t *testing.T) []byte {
	t.Helper()
	body, err := sealWithHeader(defaultAlgorithms, goldenSealedDataKey(), []byte(goldenSealedPlain), sealedV2AADPrefix, goldenSealedKey())
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	return body
}

// TestCredentialSealedValueGolden_Fixtures reads every checked-in sealed
// value with current code, through the store's read path: the fixture is
// stored under a credential key beside a data key wrapped by the software
// strategy, and the sealed store's Get must return its plaintext.
func TestCredentialSealedValueGolden_Fixtures(t *testing.T) {
	ctx := context.Background()
	for _, f := range formatgolden.Fixtures(t, sealedValueFormat) {
		formatgolden.Field(t, sealedValueFormat, sealedValueVersionConst, f, "magic", string(f.Data[:len(sealedMagic)]), sealedMagicOf(f.Version))

		w, err := NewSoftwareKeyWrapper(bytes.Repeat([]byte{0x7e}, dataKeySize))
		if err != nil {
			t.Fatalf("key wrapper: %v", err)
		}
		rec, err := newKeyringRecord(ctx, w, defaultAlgorithms, goldenSealedDataKey())
		if err != nil {
			t.Fatalf("wrap data key: %v", err)
		}
		mem := seal.NewMemoryBackend()
		if err := mem.Put(ctx, keyringDataKey, rec); err != nil {
			t.Fatalf("put data key: %v", err)
		}
		if err := mem.Put(ctx, keyringFormatKey, []byte(`{"legacy_magic_keys":[]}`)); err != nil {
			t.Fatalf("put format record: %v", err)
		}
		if err := mem.Put(ctx, goldenSealedKey(), bytes.Clone(f.Data)); err != nil {
			t.Fatalf("put sealed value: %v", err)
		}

		plain, err := (&sealedStore{inner: mem, wrapper: w}).Get(ctx, goldenSealedKey())
		if err != nil {
			formatgolden.DecodeFailed(t, sealedValueFormat, sealedValueVersionConst, f, err)
		}
		formatgolden.Field(t, sealedValueFormat, sealedValueVersionConst, f, "plaintext", string(plain), goldenSealedPlain)
	}
}
