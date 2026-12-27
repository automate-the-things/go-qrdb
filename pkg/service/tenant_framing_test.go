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

package service

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"testing"
)

// mustEncodeTenantBundle encodes b, failing the test on a framing refusal.
func mustEncodeTenantBundle(t *testing.T, b *TenantBundle) []byte {
	t.Helper()
	out, err := EncodeTenantBundle(b)
	if err != nil {
		t.Fatalf("EncodeTenantBundle: %v", err)
	}
	return out
}

// withFieldLimit lowers the length-prefix limit for one test, so the refusal
// is checked without a 4 GiB field.
func withFieldLimit(t *testing.T, limit uint64) {
	t.Helper()
	old := maxLenPrefixedField
	maxLenPrefixedField = limit
	t.Cleanup(func() { maxLenPrefixedField = old })
}

func framingFixture() *TenantBundle {
	return &TenantBundle{
		FormatVersion:    tenantBundleFormatVersion,
		BundleID:         "b",
		TenantID:         "t",
		ProviderID:       "p",
		KeyRef:           "k",
		keyWrapAlgorithm: "wrap",
		contentAlgorithm: "content",
		WrappedDEK:       []byte("wrapped"),
		SealedManifest:   []byte("manifest"),
		SignerPublicKey:  []byte("signer"),
		Signature:        []byte("sig"),
		Databases:        []tenantBundleEntry{{Name: "one", Stored: []byte("abc")}, {Name: "two", Stored: []byte("xyz")}},
	}
}

func TestEncodeTenantBundle_RoundTrips(t *testing.T) {
	want := framingFixture()
	enc := mustEncodeTenantBundle(t, want)
	got, err := DecodeTenantBundle(enc)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("decoded %+v, want %+v", got, want)
	}
	if again := mustEncodeTenantBundle(t, got); !bytes.Equal(again, enc) {
		t.Fatal("a decoded bundle does not encode to the bytes it came from")
	}
}

func TestEncodeTenantBundle_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 8)
	if _, err := EncodeTenantBundle(framingFixture()); err != nil {
		t.Fatalf("EncodeTenantBundle at the limit: %v", err)
	}
	over := bytes.Repeat([]byte{'x'}, 9)
	for field, set := range map[string]func(b *TenantBundle){
		"bundle id":          func(b *TenantBundle) { b.BundleID = string(over) },
		"tenant id":          func(b *TenantBundle) { b.TenantID = string(over) },
		"provider id":        func(b *TenantBundle) { b.ProviderID = string(over) },
		"key ref":            func(b *TenantBundle) { b.KeyRef = string(over) },
		"key wrap algorithm": func(b *TenantBundle) { b.keyWrapAlgorithm = string(over) },
		"content algorithm":  func(b *TenantBundle) { b.contentAlgorithm = string(over) },
		"wrapped key":        func(b *TenantBundle) { b.WrappedDEK = over },
		"manifest":           func(b *TenantBundle) { b.SealedManifest = over },
		"signer public key":  func(b *TenantBundle) { b.SignerPublicKey = over },
		"signature":          func(b *TenantBundle) { b.Signature = over },
		"database count":     func(b *TenantBundle) { b.Databases = make([]tenantBundleEntry, 9) },
		"database name":      func(b *TenantBundle) { b.Databases[1].Name = string(over) },
		"database two":       func(b *TenantBundle) { b.Databases[1].Stored = over },
	} {
		b := framingFixture()
		set(b)
		out, err := EncodeTenantBundle(b)
		var tooLarge *LenPrefixedFieldTooLargeError
		if out != nil || !errors.As(err, &tooLarge) || tooLarge.Field != field || tooLarge.Size != 9 {
			t.Fatalf("%s: err = %v, want *LenPrefixedFieldTooLargeError(9) for it", field, err)
		}
		if msg := err.Error(); !strings.Contains(msg, field) || !strings.Contains(msg, "8-byte field limit") {
			t.Fatalf("%s: message = %q", field, msg)
		}
	}
}

func TestDecodeTenantBundle_LengthAtTheBoundary(t *testing.T) {
	enc := mustEncodeTenantBundle(t, framingFixture())
	refused := func(what string, data []byte) {
		t.Helper()
		b, err := DecodeTenantBundle(data)
		var malformed *TenantBundleMalformedError
		if b != nil || !errors.As(err, &malformed) {
			t.Fatalf("%s: bundle = %v, err = %v, want *TenantBundleMalformedError", what, b, err)
		}
	}
	// The last field's prefix claims one byte more than remains.
	refused("one byte short", enc[:len(enc)-1])
	refused("one byte over", append(bytes.Clone(enc), 0))
	// The largest prefix never wraps the slice bounds.
	huge := bytes.Clone(enc)
	binary.BigEndian.PutUint32(huge[len(huge)-7:], 0xFFFFFFFF)
	refused("largest prefix", huge)

	twice := framingFixture()
	twice.Databases[1].Name = twice.Databases[0].Name
	refused("a database twice", mustEncodeTenantBundle(t, twice))

	// A version field of another width has no second reading.
	wide := []byte(tenantBundleMagic)
	wide = append(wide, 0, 0, 0, 5, 0, 0, 0, 0, 1)
	refused("a five-byte version", append(wide, enc[len(tenantBundleMagic)+8:]...))
}

// TestDecodeTenantBundle_DoesNotAllocateFromTheDeclaredCount declares the
// largest database count over no database at all.
func TestDecodeTenantBundle_DoesNotAllocateFromTheDeclaredCount(t *testing.T) {
	b := framingFixture()
	b.Databases = nil
	enc := mustEncodeTenantBundle(t, b)
	binary.BigEndian.PutUint32(enc[len(enc)-4:], 0xFFFFFFFF)
	allocated := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var malformed *TenantBundleMalformedError
			if _, err := DecodeTenantBundle(enc); !errors.As(err, &malformed) {
				b.Fatalf("err = %v, want *TenantBundleMalformedError", err)
			}
		}
	}).AllocedBytesPerOp()
	if allocated <= 0 || allocated > 64<<10 {
		t.Fatalf("decoding a %d-byte bundle allocated %d bytes", len(enc), allocated)
	}
}
