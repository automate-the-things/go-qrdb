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
	"encoding/json"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/formatgolden"
)

const (
	keyringFormat          = "dek-keyring"
	keyringVersionConst    = "dek.recordFormat"
	ciphertextHeaderFormat = "dek-ciphertext-header"
	ciphertextBlobFormat   = "dek-ciphertext"
	ciphertextVersionConst = "dek.ciphertextFormat"
	goldenDEKTenant        = "tenant-golden"
	goldenDEKKeyVersion    = uint64(3)
	goldenDEKPlaintext     = "golden plaintext"
	goldenDEKAAD           = "golden aad"
)

func goldenDEKKey() []byte { return bytes.Repeat([]byte{0x5a}, KeySize) }

func goldenKeyringRecord() *keyringRecord {
	created := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	retired := created.Add(time.Hour)
	return &keyringRecord{
		Format:  recordFormat,
		Current: 2,
		Versions: []versionRecord{
			{Version: 1, Header: defaultHeader(), WrappedKey: []byte{1, 2, 3}, ProviderID: "software", KeyRef: "tenant-golden/1", CreatedAt: created, RetiredAt: &retired},
			{Version: 2, Header: defaultHeader(), WrappedKey: []byte{4, 5, 6}, ProviderID: "software", KeyRef: "tenant-golden/2", CreatedAt: retired},
		},
	}
}

// TestDEKKeyringGolden_Current guards the bytes of a tenant's DEK keyring
// record at recordFormat.
func TestDEKKeyringGolden_Current(t *testing.T) {
	raw, err := json.Marshal(goldenKeyringRecord())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	formatgolden.Current(t, keyringFormat, keyringVersionConst, recordFormat, "json", raw)
}

// TestDEKKeyringGolden_Fixtures reads every checked-in keyring fixture with
// current code. Formats 1 and 2 have no fixture: current code refuses them by
// design (LegacyKeyringFormatError).
func TestDEKKeyringGolden_Fixtures(t *testing.T) {
	want := goldenKeyringRecord()
	for _, f := range formatgolden.Fixtures(t, keyringFormat) {
		var rec keyringRecord
		if err := json.Unmarshal(f.Data, &rec); err != nil {
			formatgolden.DecodeFailed(t, keyringFormat, keyringVersionConst, f, err)
		}
		if err := rec.validate(); err != nil {
			formatgolden.DecodeFailed(t, keyringFormat, keyringVersionConst, f, err)
		}
		formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "Format", rec.Format, f.Version)
		formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "Current", rec.Current, want.Current)
		formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "versions", len(rec.Versions), len(want.Versions))
		for i, v := range rec.Versions {
			w := want.Versions[i]
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "Version", v.Version, w.Version)
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "WrappedKey", v.WrappedKey, w.WrappedKey)
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "Header", v.Header, w.Header)
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "ProviderID", v.ProviderID, w.ProviderID)
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "KeyRef", v.KeyRef, w.KeyRef)
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "CreatedAt", v.CreatedAt.UTC(), w.CreatedAt)
			formatgolden.Field(t, keyringFormat, keyringVersionConst, f, "RetiredAt set", v.RetiredAt != nil, w.RetiredAt != nil)
		}
	}
}

func goldenSealingVersion() *versionRecord {
	return &versionRecord{Version: goldenDEKKeyVersion, Header: defaultHeader()}
}

// openGolden parses blob as a ciphertext of keyName's record and opens it with
// the golden key.
func openGolden(blob []byte, keyName string) (*parsedCiphertext, []byte, error) {
	ct, err := parseCiphertext(blob, keyName)
	if err != nil {
		return nil, nil, err
	}
	aead, err := ct.algorithm.NewAEAD(goldenDEKKey())
	if err != nil {
		return nil, nil, err
	}
	plain, err := aead.Open(nil, nil, ct.sealed, bindAAD(ct.prefix, goldenDEKTenant, keyName, []byte(goldenDEKAAD)))
	return ct, plain, err
}

func goldenSealed(t *testing.T) []byte {
	t.Helper()
	out, err := seal(goldenDEKTenant, goldenSealingVersion(), goldenDEKKey(), []byte(goldenDEKPlaintext), []byte(goldenDEKAAD))
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	return out
}

// TestDEKCiphertextGolden_Current guards the header of a tenant DEK
// ciphertext byte for byte (the nonce and tag after it are random), and keeps
// one sealed blob of the current format as a fixture.
func TestDEKCiphertextGolden_Current(t *testing.T) {
	fresh := goldenSealed(t)
	formatgolden.Current(t, ciphertextHeaderFormat, ciphertextVersionConst, ciphertextFormat, "bin", fresh[:headerLen+len(defaultHeader())])
	blob := formatgolden.Value(t, ciphertextBlobFormat, ciphertextFormat, "bin",
		func(b []byte) ([]byte, error) { return b, nil },
		func() []byte { return fresh })
	formatgolden.Current(t, ciphertextBlobFormat, ciphertextVersionConst, ciphertextFormat, "bin", blob)
	if len(blob) != len(fresh) {
		t.Fatalf("sealed length %d, golden fixture length %d.\n%s", len(fresh), len(blob), formatgolden.Advice(ciphertextBlobFormat, ciphertextVersionConst))
	}
}

// TestDEKCiphertextGolden_Fixtures opens every checked-in sealed blob with
// current code.
func TestDEKCiphertextGolden_Fixtures(t *testing.T) {
	for _, f := range formatgolden.Fixtures(t, ciphertextBlobFormat) {
		ct, plain, err := openGolden(f.Data, "")
		if err != nil {
			formatgolden.DecodeFailed(t, ciphertextBlobFormat, ciphertextVersionConst, f, err)
		}
		formatgolden.Field(t, ciphertextBlobFormat, ciphertextVersionConst, f, "format byte", f.Data[4], f.Version)
		formatgolden.Field(t, ciphertextBlobFormat, ciphertextVersionConst, f, "key version", ct.version, goldenDEKKeyVersion)
		formatgolden.Field(t, ciphertextBlobFormat, ciphertextVersionConst, f, "plaintext", string(plain), goldenDEKPlaintext)
	}
	for _, f := range formatgolden.Fixtures(t, ciphertextHeaderFormat) {
		if _, err := parseCiphertext(append(append([]byte(nil), f.Data...), make([]byte, gcmOverhead)...), ""); err != nil {
			formatgolden.DecodeFailed(t, ciphertextHeaderFormat, ciphertextVersionConst, f, err)
		}
	}
}
