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
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// everyHeader returns one header per registered identifier and one that names
// an algorithm for every use, so a newly registered identifier is covered.
func everyHeader() map[string]Header {
	headers := map[string]Header{
		"all three uses": {AEAD: AES256GCM, KDF: HKDFSHA256, MAC: HMACSHA256, KDFOutputLength: 32},
	}
	for name, e := range aeads {
		if !e.fipsApproved && quicraftseal.FIPSEnabled() {
			continue
		}
		headers["AEAD "+name] = Header{AEAD: name}
	}
	for name, e := range kdfs {
		headers["KDF "+name] = Header{KDF: name, KDFOutputLength: 32}
		headers["KDF at its longest output "+name] = Header{KDF: name, KDFOutputLength: e.primitive.maxOutput}
	}
	for name := range macs {
		headers["MAC "+name] = Header{MAC: name}
	}
	return headers
}

func mustMarshal(t *testing.T, h Header) []byte {
	t.Helper()
	b, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary(%+v): %v", h, err)
	}
	return b
}

func TestHeader_RoundTripsEveryIdentifier(t *testing.T) {
	for name, want := range everyHeader() {
		t.Run(name, func(t *testing.T) {
			stored := mustMarshal(t, want)
			body := []byte("the bytes the construction stores after its header")

			got, rest, err := Parse(append(bytes.Clone(stored), body...))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if got != want {
				t.Errorf("Parse = %+v, want %+v", got, want)
			}
			if !bytes.Equal(rest, body) {
				t.Errorf("rest = %q, want %q", rest, body)
			}
			if again := mustMarshal(t, got); !bytes.Equal(again, stored) {
				t.Errorf("a header read back is stored as %x, was %x", again, stored)
			}
		})
	}
}

// TestHeader_GoldenBytes holds the stored layout. A failure here means data on
// disk is no longer read: a changed layout takes a new headerVersion.
func TestHeader_GoldenBytes(t *testing.T) {
	const (
		aes256GCM  = "0b" + "4145532d3235362d47434d"   // AES-256-GCM
		hkdfSHA256 = "0c" + "484b44462d5348412d323536" // HKDF-SHA-256
		hmacSHA256 = "0c" + "484d41432d5348412d323536" // HMAC-SHA-256
	)
	tests := map[string]struct {
		header Header
		want   string
	}{
		"AEAD": {
			header: Header{AEAD: AES256GCM},
			want:   "01" + aes256GCM + "00" + "00" + "0000",
		},
		"KDF": {
			header: Header{KDF: HKDFSHA256, KDFOutputLength: 32},
			want:   "01" + "00" + hkdfSHA256 + "00" + "0004" + "00000020",
		},
		"MAC": {
			header: Header{MAC: HMACSHA256},
			want:   "01" + "00" + "00" + hmacSHA256 + "0000",
		},
		"all three": {
			header: Header{AEAD: AES256GCM, KDF: HKDFSHA256, MAC: HMACSHA256, KDFOutputLength: 0x0102},
			want:   "01" + aes256GCM + hkdfSHA256 + hmacSHA256 + "0004" + "00000102",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := hex.EncodeToString(mustMarshal(t, tc.header)); got != tc.want {
				t.Errorf("stored header\n got %s\nwant %s", got, tc.want)
			}
			stored, err := hex.DecodeString(tc.want)
			if err != nil {
				t.Fatal(err)
			}
			got, rest, err := Parse(stored)
			if err != nil || got != tc.header || len(rest) != 0 {
				t.Errorf("Parse = %+v, %x, %v; want %+v and nothing after it", got, rest, err, tc.header)
			}
		})
	}
}

// TestHeader_CarriesContractNames: a stored header names an algorithm as
// section 1 of the cryptographic agility contract spells it. A name the
// contract does not have cannot be registered, and a numeric code in place of
// a name is refused, go-quicraft's code for the same cipher included.
func TestHeader_CarriesContractNames(t *testing.T) {
	// The names the contract gives the algorithms of stored data, written out
	// here so that a changed constant fails.
	contract := map[string][]string{
		useAEAD: {"AES-256-GCM", "ChaCha20-Poly1305"},
		useKDF:  {"HKDF-SHA-256", "HKDF-SHA-384", "HKDF-SHA-512"},
		useMAC:  {"HMAC-SHA-256", "HMAC-SHA-384", "HMAC-SHA-512"},
	}
	registered := map[string][]string{
		useAEAD: slices.Collect(maps.Keys(aeads)),
		useKDF:  slices.Collect(maps.Keys(kdfs)),
		useMAC:  slices.Collect(maps.Keys(macs)),
	}
	for use, names := range registered {
		if first := contract[use][0]; !slices.Contains(names, first) {
			t.Errorf("the default %s %q is not registered", use, first)
		}
		for _, name := range names {
			if !slices.Contains(contract[use], name) {
				t.Errorf("%s %q is registered and is no name of the contract", use, name)
			}
		}
	}

	for name, h := range everyHeader() {
		stored := mustMarshal(t, h)
		for _, id := range []string{h.AEAD, h.KDF, h.MAC} {
			if !bytes.Contains(stored, append([]byte{byte(len(id))}, id...)) {
				t.Errorf("%s: the stored header %x does not hold the name %q", name, stored, id)
			}
		}
	}

	code := string([]byte{byte(quicraftseal.AlgAES256GCM)})
	for use, record := range map[string][]byte{
		useAEAD: raw(code, "", ""),
		useKDF:  raw("", code, "", 0, 0, 0, 32),
		useMAC:  raw("", "", code),
	} {
		var unsupported *UnsupportedAlgorithmError
		if _, _, err := Parse(record); !errors.As(err, &unsupported) || unsupported.Use != use {
			t.Errorf("a one-byte code for the %s: %v, want *UnsupportedAlgorithmError", use, err)
		}
	}
}

// raw builds a header's bytes without the checks of MarshalBinary.
func raw(aead, kdf, mac string, params ...byte) []byte {
	out := []byte{headerVersion}
	for _, name := range []string{aead, kdf, mac} {
		out = append(out, byte(len(name)))
		out = append(out, name...)
	}
	out = append(out, 0, byte(len(params)))
	return append(out, params...)
}

func TestParse_RefusesMissingTruncatedAndUnknown(t *testing.T) {
	refused := func(t *testing.T, record []byte) error {
		t.Helper()
		h, rest, err := Parse(record)
		if err == nil {
			t.Fatalf("Parse(%x) = %+v, want an error", record, h)
		}
		if h != (Header{}) || rest != nil {
			t.Errorf("Parse(%x) returned %+v and %x beside its error", record, h, rest)
		}
		if err.Error() == "" {
			t.Error("the error has no text")
		}
		return err
	}

	t.Run("missing", func(t *testing.T) {
		for name, record := range map[string][]byte{
			"no record":       nil,
			"empty record":    {},
			"another version": append([]byte{headerVersion + 1}, raw(AES256GCM, "", "")[1:]...),
			"JSON record":     []byte(`{"Version":2}`),
		} {
			var missing *MissingHeaderError
			if err := refused(t, record); !errors.As(err, &missing) {
				t.Errorf("%s: %v, want *MissingHeaderError", name, err)
			}
		}
	})

	t.Run("truncated", func(t *testing.T) {
		for name, h := range everyHeader() {
			stored := mustMarshal(t, h)
			for n := 1; n < len(stored); n++ {
				var malformed *MalformedHeaderError
				if err := refused(t, stored[:n]); !errors.As(err, &malformed) {
					t.Errorf("%s cut to %d of %d bytes: %v, want *MalformedHeaderError", name, n, len(stored), err)
				}
			}
		}
	})

	t.Run("contradictory", func(t *testing.T) {
		for name, record := range map[string][]byte{
			"no algorithm":              raw("", "", ""),
			"parameters without a KDF":  raw(AES256GCM, "", "", 0, 0, 0, 32),
			"KDF without parameters":    raw("", HKDFSHA256, ""),
			"KDF with extra parameters": raw("", HKDFSHA256, "", 0, 0, 0, 32, 0),
			"no output":                 raw("", HKDFSHA256, "", 0, 0, 0, 0),
			"more output than the KDF":  raw("", HKDFSHA256, "", 0, 0, 0x1f, 0xe1),
			"output beyond an int32":    raw("", HKDFSHA256, "", 0xff, 0xff, 0xff, 0xff),
		} {
			var malformed *MalformedHeaderError
			if err := refused(t, record); !errors.As(err, &malformed) {
				t.Errorf("%s: %v, want *MalformedHeaderError", name, err)
			}
		}
	})

	t.Run("unknown", func(t *testing.T) {
		for name, tc := range map[string]struct {
			record []byte
			want   UnsupportedAlgorithmError
		}{
			"AEAD":                 {raw("AES-512-GCM", "", ""), UnsupportedAlgorithmError{Use: useAEAD, Name: "AES-512-GCM"}},
			"KDF":                  {raw("", "HKDF-MD5", "", 0, 0, 0, 32), UnsupportedAlgorithmError{Use: useKDF, Name: "HKDF-MD5"}},
			"MAC":                  {raw("", "", "HMAC-MD5"), UnsupportedAlgorithmError{Use: useMAC, Name: "HMAC-MD5"}},
			"another spelling":     {raw("aes-256-gcm", "", ""), UnsupportedAlgorithmError{Use: useAEAD, Name: "aes-256-gcm"}},
			"known, for a MAC":     {raw("", "", AES256GCM), UnsupportedAlgorithmError{Use: useMAC, Name: AES256GCM}},
			"beside a known one":   {raw(AES256GCM, "", "HMAC-MD5"), UnsupportedAlgorithmError{Use: useMAC, Name: "HMAC-MD5"}},
			"with odd parameters":  {raw("", "HKDF-MD5", "", 1), UnsupportedAlgorithmError{Use: useKDF, Name: "HKDF-MD5"}},
			"name not in the text": {raw("\x00\xff", "", ""), UnsupportedAlgorithmError{Use: useAEAD, Name: "\x00\xff"}},
		} {
			var unsupported *UnsupportedAlgorithmError
			if err := refused(t, tc.record); !errors.As(err, &unsupported) {
				t.Errorf("%s: %v, want *UnsupportedAlgorithmError", name, err)
			} else if *unsupported != tc.want {
				t.Errorf("%s: %+v, want %+v", name, *unsupported, tc.want)
			}
		}
	})
}

// TestHeader_MarshalRefusesWhatParseRefuses: a construction cannot store a
// header it could not read back.
func TestHeader_MarshalRefusesWhatParseRefuses(t *testing.T) {
	malformed := map[string]Header{
		"no algorithm":                   {},
		"output length without a KDF":    {AEAD: AES256GCM, KDFOutputLength: 32},
		"KDF without an output length":   {KDF: HKDFSHA256},
		"KDF with too long an output":    {KDF: HKDFSHA256, KDFOutputLength: 255*32 + 1},
		"no algorithm but output length": {KDFOutputLength: 32},
	}
	for name, h := range malformed {
		var want *MalformedHeaderError
		if b, err := h.MarshalBinary(); !errors.As(err, &want) || b != nil {
			t.Errorf("%s: MarshalBinary = %x, %v; want *MalformedHeaderError", name, b, err)
		}
	}
	for name, h := range map[string]Header{
		"AEAD": {AEAD: "AES-512-GCM"},
		"KDF":  {KDF: "HKDF-MD5", KDFOutputLength: 16},
		"MAC":  {MAC: "HMAC-MD5"},
	} {
		var want *UnsupportedAlgorithmError
		if b, err := h.MarshalBinary(); !errors.As(err, &want) || b != nil {
			t.Errorf("%s: MarshalBinary = %x, %v; want *UnsupportedAlgorithmError", name, b, err)
		}
	}
}
