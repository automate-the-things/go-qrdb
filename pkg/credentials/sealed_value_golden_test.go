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
)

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
	formatgolden.Current(t, sealedValueFormat, sealedValueVersionConst, sealedValueVersion, "bin", blob)
	if !bytes.HasPrefix(fresh, blob[:len(sealedMagic)]) || len(fresh) != len(blob) {
		t.Fatalf("sealed value %q... (%d bytes) does not match the frame of golden fixture %q... (%d bytes).\n%s",
			fresh[:len(sealedMagic)], len(fresh), blob[:len(sealedMagic)], len(blob), formatgolden.Advice(sealedValueFormat, sealedValueVersionConst))
	}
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
