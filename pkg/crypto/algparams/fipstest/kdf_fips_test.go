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

//go:debug fips140=only

// Package fipstest runs the algorithm registry with FIPS 140-only enforced. It
// is its own package because a go:debug line sets the mode for a whole test
// binary, and the tests of pkg/crypto/algparams cover both modes.
package fipstest

import (
	"bytes"
	"crypto/fips140"
	"crypto/hmac"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestNonDefaultKDF_RoundTripsUnderFIPS140Only: a record whose header names
// HKDF and HMAC over SHA-384 or SHA-512 is written, and read again from its
// bytes alone, with FIPS 140-only enforced.
func TestNonDefaultKDF_RoundTripsUnderFIPS140Only(t *testing.T) {
	if !fips140.Enforced() {
		t.Fatal("this test binary runs with fips140=only")
	}
	t.Run("SHA-384", func(t *testing.T) { roundTrip(t, algparams.HKDFSHA384, algparams.HMACSHA384) })
	t.Run("SHA-512", func(t *testing.T) { roundTrip(t, algparams.HKDFSHA512, algparams.HMACSHA512) })
}

func roundTrip(t *testing.T, kdf, mac string) {
	t.Helper()
	secret := bytes.Repeat([]byte{7}, 32)
	salt := bytes.Repeat([]byte{9}, 32)
	plaintext := []byte("a record")
	written := algparams.Header{
		AEAD:            algparams.AES256GCM,
		KDF:             kdf,
		MAC:             mac,
		KDFOutputLength: 32,
	}

	header, err := written.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	key, err := written.DeriveKey(secret, salt, string(header))
	if err != nil {
		t.Fatalf("DeriveKey: %v", err)
	}
	aead, err := written.NewAEAD(key)
	if err != nil {
		t.Fatalf("NewAEAD: %v", err)
	}
	record := aead.Seal(bytes.Clone(header), nil, plaintext, header)
	tag := macOf(t, written, key, record)

	read, sealed, err := algparams.Parse(record)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if read != written {
		t.Fatalf("Parse = %+v, want %+v", read, written)
	}
	again, err := read.DeriveKey(secret, salt, string(record[:len(record)-len(sealed)]))
	if err != nil || !bytes.Equal(again, key) {
		t.Fatalf("the header read back derives another key: %v", err)
	}
	if !hmac.Equal(macOf(t, read, again, record), tag) {
		t.Error("the header read back gives another MAC")
	}
	aead, err = read.NewAEAD(again)
	if err != nil {
		t.Fatalf("NewAEAD: %v", err)
	}
	if got, err := aead.Open(nil, nil, sealed, header); err != nil || !bytes.Equal(got, plaintext) {
		t.Errorf("Open = %q, %v; want %q", got, err, plaintext)
	}

	byDefault := written
	byDefault.KDF = algparams.HKDFSHA256
	if other, err := byDefault.DeriveKey(secret, salt, string(header)); err != nil || bytes.Equal(other, key) {
		t.Errorf("HKDF-SHA-256 derives the key of %s, or fails: %v", kdf, err)
	}
	var refused *algparams.UnsupportedAlgorithmError
	if _, err := (algparams.Header{AEAD: algparams.ChaCha20Poly1305}).NewAEAD(key); !errors.As(err, &refused) || !refused.FIPS {
		t.Errorf("NewAEAD of ChaCha20-Poly1305: %v, want the FIPS refusal", err)
	}
}

func macOf(t *testing.T, h algparams.Header, key, record []byte) []byte {
	t.Helper()
	mac, err := h.NewMAC(key)
	if err != nil {
		t.Fatalf("NewMAC: %v", err)
	}
	mac.Write(record)
	return mac.Sum(nil)
}
