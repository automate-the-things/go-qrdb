// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package credentials

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	sealedValueFormat       = "credential-sealed-value"
	sealedValueVersionConst = "credentials.sealedMagic"
	// sealedValueVersion is the version the magic carries ("QCK1").
	sealedValueVersion = uint64(1)
	goldenSealedPlain  = "golden credential value"

	// The v1 framing and authenticated data, pinned here as literals and
	// not read from the package's constants, so a writer that changes
	// either fails decodeSealedV1 even when the magic and length still match.
	sealedV1Magic     = "QCK1"
	sealedV1NonceSize = 12
	sealedV1TagSize   = 16
	sealedV1AADPrefix = "go-qrdb credential value\x00"
)

// decodeSealedV1 opens a QCK1 sealed value stored under key the way a v1
// reader does, independently of the package's open path: the magic, then
// AES-256-GCM with a 12-byte nonce before the ciphertext and the 16-byte
// tag after it, authenticated by sealedV1AADPrefix followed by the key.
func decodeSealedV1(dataKey []byte, key string, raw []byte) ([]byte, error) {
	if !bytes.HasPrefix(raw, []byte(sealedV1Magic)) {
		return nil, fmt.Errorf("magic %q, want %q", raw[:min(len(raw), len(sealedV1Magic))], sealedV1Magic)
	}
	body := raw[len(sealedV1Magic):]
	if len(body) < sealedV1NonceSize+sealedV1TagSize {
		return nil, fmt.Errorf("frame of %d bytes is shorter than nonce and tag", len(body))
	}
	block, err := aes.NewCipher(dataKey)
	if err != nil {
		return nil, err
	}
	// NewGCMWithRandomNonce is the GCM constructor fips140=only allows;
	// NewGCMWithNonceSize is refused there. Its Open reads the nonce from the
	// front of the ciphertext, which is the v1 frame after the magic:
	// nonce || ciphertext || tag. It carries the nonce inside the ciphertext,
	// so its NonceSize is 0 and its Overhead is the nonce and the tag; both are
	// checked against the pinned v1 literals, and the AAD stays checked.
	gcm, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	if gcm.NonceSize() != 0 {
		return nil, fmt.Errorf("AEAD takes a %d-byte separate nonce, want the %d-byte nonce inside the frame", gcm.NonceSize(), sealedV1NonceSize)
	}
	if gcm.Overhead() != sealedV1NonceSize+sealedV1TagSize {
		return nil, fmt.Errorf("AEAD overhead %d bytes, want %d-byte nonce plus %d-byte tag", gcm.Overhead(), sealedV1NonceSize, sealedV1TagSize)
	}
	return gcm.Open(nil, nil, body, []byte(sealedV1AADPrefix+key))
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
	ss := &sealedStore{inner: seal.NewMemoryBackend(), key: goldenSealedDataKey()}
	fresh, err := ss.seal(context.Background(), goldenSealedKey(), []byte(goldenSealedPlain))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	blob := formatgolden.Value(t, sealedValueFormat, sealedValueVersion, "bin",
		func(b []byte) ([]byte, error) { return b, nil },
		func() []byte { return fresh })
	// The fixture is compared to itself once it exists, so fresh output is
	// decoded on its own with the pinned v1 framing and authenticated data:
	// a write an older reader would refuse fails here.
	plain, err := decodeSealedV1(goldenSealedDataKey(), goldenSealedKey(), fresh)
	if err != nil {
		t.Fatalf("a v1 reader cannot open a freshly sealed value: %v.\n%s", err, formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
	if string(plain) != goldenSealedPlain {
		t.Fatalf("a v1 reader opens a freshly sealed value as %q, want %q.\n%s", plain, goldenSealedPlain, formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
	formatgolden.Current(t, sealedValueFormat, sealedValueVersionConst, sealedValueVersion, "bin", blob)
	if !bytes.HasPrefix(fresh, blob[:len(sealedMagic)]) || len(fresh) != len(blob) {
		t.Fatalf("sealed value %q... (%d bytes) does not match the frame of golden fixture %q... (%d bytes).\n%s",
			fresh[:len(sealedMagic)], len(fresh), blob[:len(sealedMagic)], len(blob), formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
}

// TestCredentialSealedValueGolden_DecodeRefusesChangedWrite proves the
// independent v1 decode guards more than the magic and length: a QCK1 value
// of the same length sealed with other authenticated data does not open.
func TestCredentialSealedValueGolden_DecodeRefusesChangedWrite(t *testing.T) {
	body, err := sealAEAD(goldenSealedDataKey(), []byte(goldenSealedPlain), []byte("go-qrdb credential value\x01"+goldenSealedKey()))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	changed := append([]byte(sealedV1Magic), body...)
	if _, err := decodeSealedV1(goldenSealedDataKey(), goldenSealedKey(), changed); err == nil {
		t.Fatal("a QCK1 value sealed with other authenticated data opened as v1")
	}
	ok := append([]byte(sealedV1Magic), mustSealV1(t)...)
	if len(ok) != len(changed) {
		t.Fatalf("lengths differ: %d and %d", len(ok), len(changed))
	}
	if plain, err := decodeSealedV1(goldenSealedDataKey(), goldenSealedKey(), ok); err != nil || string(plain) != goldenSealedPlain {
		t.Fatalf("decode of a v1 value: %q, %v", plain, err)
	}
}

func mustSealV1(t *testing.T) []byte {
	t.Helper()
	body, err := sealAEAD(goldenSealedDataKey(), []byte(goldenSealedPlain), []byte(sealedV1AADPrefix+goldenSealedKey()))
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
		wrapped, err := w.WrapKey(ctx, goldenSealedDataKey())
		if err != nil {
			t.Fatalf("wrap data key: %v", err)
		}
		rec, err := json.Marshal(keyringRecord{Strategy: w.Name(), Wrapped: wrapped})
		if err != nil {
			t.Fatalf("encode data key: %v", err)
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
