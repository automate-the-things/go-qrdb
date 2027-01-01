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

package kdf

import (
	"bytes"
	"errors"
	"strings"
	"testing"
)

// Costs a KDF would panic on, or that would exhaust the node, are refused
// before any derivation.
func TestVerify_RefusesParamsOutOfRange(t *testing.T) {
	salt, derived := bytes.Repeat([]byte{1}, saltLen), bytes.Repeat([]byte{2}, 32)
	for _, tc := range []struct {
		version, params string
		want            error
	}{
		{VersionArgon2id, "t=0,m=65536,p=4,k=32", ErrParamsOutOfRange},
		{VersionArgon2id, "t=101,m=65536,p=4,k=32", ErrParamsOutOfRange},
		{VersionArgon2id, "t=3,m=0,p=4,k=32", ErrParamsOutOfRange},
		{VersionArgon2id, "t=3,m=4294967295,p=4,k=32", ErrParamsOutOfRange},
		{VersionArgon2id, "t=3,m=65536,p=0,k=32", ErrParamsOutOfRange},
		{VersionArgon2id, "t=3,m=65536,p=4,k=0", ErrParamsOutOfRange},
		{VersionArgon2id, "t=3,m=65536,p=4,k=65", ErrParamsOutOfRange},
		{VersionArgon2id, "t=3,m=65536,p=4,k=32,x=1", ErrInvalidHashFormat},
		{VersionPBKDF2SHA256, "i=10000001,k=32", ErrParamsOutOfRange},
		{VersionPBKDF2SHA256, "i=600000,k=15", ErrParamsOutOfRange},
		{VersionPBKDF2SHA256, "i=600000,k=32,x=1", ErrInvalidHashFormat},
	} {
		t.Run(tc.version+"/"+tc.params, func(t *testing.T) {
			record := buildHashWithParams(tc.version, tc.params, salt, derived)
			if err := Verify([]byte("pw"), record); !errors.Is(err, tc.want) {
				t.Errorf("Verify = %v, want %v", err, tc.want)
			}
			if err := ValidateRecord(record); !errors.Is(err, tc.want) {
				t.Errorf("ValidateRecord = %v, want %v", err, tc.want)
			}
		})
	}
}

// A record that leaves out its costs, or any one of them, is refused even for
// the right password: no cost is taken from the running binary. Each record is
// derived at the hasher's own costs, so an assumed cost would let it verify.
func TestVerify_RefusesRecordWithoutCosts(t *testing.T) {
	password := []byte("pw")
	for version, tc := range map[string]struct {
		hasher  Hasher
		partial []string
	}{
		VersionArgon2id: {
			NewArgon2idHasher(),
			[]string{"m=65536,p=4,k=32", "t=3,p=4,k=32", "t=3,m=65536,k=32", "t=3,m=65536,p=4"},
		},
		VersionPBKDF2SHA256: {
			NewPBKDF2SHA256Hasher(),
			[]string{"i=600000", "k=32"},
		},
	} {
		t.Run(version, func(t *testing.T) {
			full, err := tc.hasher.Hash(password)
			if err != nil {
				t.Fatalf("Hash: %v", err)
			}
			if err := Verify(password, full); err != nil {
				t.Fatalf("Verify of the full record: %v", err)
			}
			_, _, salt, derived, err := parseHashWithParams(full)
			if err != nil {
				t.Fatalf("parseHashWithParams: %v", err)
			}
			empty := buildHashWithParams(version, "", salt, derived)
			records := map[string]error{
				empty:                                ErrInvalidHashFormat,
				strings.Replace(empty, "::", ":", 1): ErrInvalidHashFormat, // no params segment
			}
			for _, params := range tc.partial {
				records[buildHashWithParams(version, params, salt, derived)] = ErrParamsOutOfRange
			}
			for record, want := range records {
				if err := Verify(password, record); !errors.Is(err, want) {
					t.Errorf("Verify(%q) = %v, want %v", record, err, want)
				}
				if err := tc.hasher.Verify(password, record); !errors.Is(err, want) {
					t.Errorf("Hasher.Verify(%q) = %v, want %v", record, err, want)
				}
			}
		})
	}
}

// A hasher never writes a hash that Verify would refuse to read.
func TestHash_RefusesParamsOutOfRange(t *testing.T) {
	for name, h := range map[string]Hasher{
		"argon2id": NewArgon2idHasherWithParams(0, 65536, 4, 32),
		"pbkdf2":   NewPBKDF2SHA256HasherWithParams(0, 32),
	} {
		if _, err := h.Hash([]byte("pw")); !errors.Is(err, ErrParamsOutOfRange) {
			t.Errorf("%s: Hash = %v, want ErrParamsOutOfRange", name, err)
		}
	}
}

func TestValidateRecord(t *testing.T) {
	salt, derived := bytes.Repeat([]byte{1}, saltLen), bytes.Repeat([]byte{2}, 32)
	for name, tc := range map[string]struct {
		record string
		want   error
	}{
		"argon2id":           {buildHashWithParams(VersionArgon2id, "t=3,m=65536,p=4,k=32", salt, derived), nil},
		"pbkdf2":             {buildHashWithParams(VersionPBKDF2SHA256, "i=600000,k=32", salt, derived), nil},
		"weak argon2id":      {buildHashWithParams(VersionArgon2id, "t=3,m=65535,p=4,k=32", salt, derived), ErrWeakParams},
		"weak pbkdf2":        {buildHashWithParams(VersionPBKDF2SHA256, "i=599999,k=32", salt, derived), ErrWeakParams},
		"cost left out":      {buildHashWithParams(VersionArgon2id, "m=65536,p=4,k=32", salt, derived), ErrParamsOutOfRange},
		"no params":          {buildHashWithParams(VersionArgon2id, "", salt, derived), ErrInvalidHashFormat},
		"short salt":         {buildHashWithParams(VersionArgon2id, "t=3,m=65536,p=4,k=32", salt[:8], derived), ErrInvalidHashFormat},
		"key length differs": {buildHashWithParams(VersionArgon2id, "t=3,m=65536,p=4,k=32", salt, derived[:31]), ErrInvalidHashFormat},
		"unknown version":    {buildHashWithParams("v9:other", "a=1", salt, derived), ErrUnknownVersion},
		"empty":              {"", ErrInvalidHashFormat},
	} {
		if err := ValidateRecord(tc.record); !errors.Is(err, tc.want) {
			t.Errorf("%s: ValidateRecord = %v, want %v", name, err, tc.want)
		}
	}
}
