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

package dek

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/aesgcm"
	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	namedKeyFormat              = "dek-named-key"
	namedCiphertextBlobFormat   = "dek-named-ciphertext"
	namedCiphertextVersionConst = "dek.namedCiphertextFormat"
	goldenNamedKeyName          = "orders.v2_key-1"
)

func goldenNamedKeyRecord() *keyringRecord {
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	rotated := created.Add(time.Hour)
	disabled := rotated.Add(time.Hour)
	return &keyringRecord{
		Format:  recordFormat,
		Current: 2,
		Versions: []versionRecord{
			{Version: 1, WrappedKey: []byte{1, 2, 3}, ProviderID: "software", KeyRef: "tenant-golden", CreatedAt: created},
			{Version: 2, WrappedKey: []byte{4, 5, 6}, ProviderID: "software", KeyRef: "tenant-golden", CreatedAt: rotated},
		},
		Name:       goldenNamedKeyName,
		DisabledAt: &disabled,
	}
}

// TestNamedKeyRecordGolden guards the bytes of a named key's record at
// recordFormat and reads every checked-in fixture with current code.
func TestNamedKeyRecordGolden(t *testing.T) {
	want := goldenNamedKeyRecord()
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	formatgolden.Current(t, namedKeyFormat, keyringVersionConst, recordFormat, "json", raw)
	for _, f := range formatgolden.Fixtures(t, namedKeyFormat) {
		rec, err := decodeRecord(goldenDEKTenant, goldenNamedKeyName, f.Data)
		if err != nil {
			formatgolden.DecodeFailed(t, namedKeyFormat, keyringVersionConst, f, err)
		}
		formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "Format", rec.Format, f.Version)
		formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "Name", rec.Name, want.Name)
		formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "Current", rec.Current, want.Current)
		formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "DisabledAt set", rec.DisabledAt != nil, true)
		if rec.DisabledAt != nil {
			formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "DisabledAt", rec.DisabledAt.UTC(), *want.DisabledAt)
		}
		formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "DestroyedAt set", rec.DestroyedAt != nil, false)
		formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "versions", len(rec.Versions), len(want.Versions))
		for i, v := range rec.Versions {
			w := want.Versions[i]
			formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "Version", v.Version, w.Version)
			formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "WrappedKey", v.WrappedKey, w.WrappedKey)
			formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "ProviderID", v.ProviderID, w.ProviderID)
			formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "KeyRef", v.KeyRef, w.KeyRef)
			formatgolden.Field(t, namedKeyFormat, keyringVersionConst, f, "CreatedAt", v.CreatedAt.UTC(), w.CreatedAt)
		}
	}
}

// TestNamedCiphertextGolden keeps one sealed blob of the named ciphertext
// format as a fixture, guards its header byte for byte (the nonce and tag
// after it are random), and opens every checked-in blob with current code
// under the key name it was sealed for.
func TestNamedCiphertextGolden(t *testing.T) {
	fresh, err := sealAs(goldenDEKTenant, goldenNamedKeyName, goldenDEKKeyVersion, goldenDEKKey(), []byte(goldenDEKPlaintext), []byte(goldenDEKAAD))
	if err != nil {
		t.Fatalf("sealAs: %v", err)
	}
	blob := formatgolden.Value(t, namedCiphertextBlobFormat, namedCiphertextFormat, "bin",
		func(b []byte) ([]byte, error) { return b, nil },
		func() []byte { return fresh })
	formatgolden.Current(t, namedCiphertextBlobFormat, namedCiphertextVersionConst, namedCiphertextFormat, "bin", blob)
	if len(blob) != len(fresh) || string(blob[:headerLen]) != string(fresh[:headerLen]) {
		t.Fatalf("fresh sealed header or length differs from the golden fixture.\n%s", formatgolden.Advice(namedCiphertextBlobFormat, namedCiphertextVersionConst))
	}
	for _, f := range formatgolden.Fixtures(t, namedCiphertextBlobFormat) {
		version, err := parseVersionAs(f.Data, goldenNamedKeyName)
		if err != nil {
			formatgolden.DecodeFailed(t, namedCiphertextBlobFormat, namedCiphertextVersionConst, f, err)
		}
		formatgolden.Field(t, namedCiphertextBlobFormat, namedCiphertextVersionConst, f, "format byte", f.Data[4], f.Version)
		formatgolden.Field(t, namedCiphertextBlobFormat, namedCiphertextVersionConst, f, "key version", version, goldenDEKKeyVersion)
		plain, err := aesgcm.DecryptWithAAD(goldenDEKKey(), f.Data[headerLen:], bindAAD(f.Data[:headerLen], goldenDEKTenant, goldenNamedKeyName, []byte(goldenDEKAAD)))
		if err != nil {
			formatgolden.DecodeFailed(t, namedCiphertextBlobFormat, namedCiphertextVersionConst, f, err)
		}
		formatgolden.Field(t, namedCiphertextBlobFormat, namedCiphertextVersionConst, f, "plaintext", string(plain), goldenDEKPlaintext)
		if _, err := parseVersionAs(f.Data, ""); err == nil {
			t.Fatalf("%s: the default keyring accepts a named ciphertext", f.Path)
		}
	}
}
