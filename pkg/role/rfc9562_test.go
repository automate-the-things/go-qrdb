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

package role

import (
	"crypto/sha256"
	"testing"

	"github.com/google/uuid"
)

// uuidV8Of lays a digest out as RFC 9562 section 5.8 and appendix B.2 do: the
// first 128 bits, with the version (section 4.2) and the variant (section 4.1)
// written over bits 48 to 51 and 64 to 65, and the rest discarded.
func uuidV8Of(sum [sha256.Size]byte) uuid.UUID {
	var u uuid.UUID
	copy(u[:], sum[:16])
	u[6] = 8<<4 | u[6]&0x0f
	u[8] = 0b10<<6 | u[8]&0x3f
	return u
}

// TestUUIDv8Layout_IsThePublishedExample holds the layout the next test
// compares with to the standard's own vector: figure 30 of RFC 9562, whose
// line C the verified erratum 7929 confirms over the custom_c of figure 29.
func TestUUIDv8Layout_IsThePublishedExample(t *testing.T) {
	dns := uuid.MustParse("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	got := uuidV8Of(sha256.Sum256(append(dns[:], "www.example.com"...)))
	if want := "5c146b14-3c52-8afd-938a-375d0df1fbf6"; got.String() != want {
		t.Fatalf("UUIDv8 of the RFC 9562 B.2 input = %s, want %s", got, want)
	}
}

// TestSystemRoleID_KeepsEveryCustomBitOfTheDigest: only the six version and
// variant bits differ from the digest, so all 122 custom bits of section 5.8
// carry the derivation. The digest input is written out, because the ids are
// stored and compared across nodes: another input is another id.
func TestSystemRoleID_KeepsEveryCustomBitOfTheDigest(t *testing.T) {
	for _, tc := range []struct{ tenant, name, input string }{
		{"acme", "admin", "go-qrdb:role-namespace/v8/4:acme5:admin"},
		{"a/b", "c", "go-qrdb:role-namespace/v8/3:a/b1:c"},
		{"a", "b/c", "go-qrdb:role-namespace/v8/1:a3:b/c"},
	} {
		want := uuidV8Of(sha256.Sum256([]byte(tc.input))).String()
		if got := SystemRoleID(tc.tenant, tc.name); got != want {
			t.Errorf("SystemRoleID(%q, %q) = %s, want %s", tc.tenant, tc.name, got, want)
		}
	}
}

// TestIsBuiltInRoleIDSpace_ReadsBothFields: section 5.8 defines a version 8
// UUID by its version and its variant, so an id with only one of the two is
// not in the reserved space.
func TestIsBuiltInRoleIDSpace_ReadsBothFields(t *testing.T) {
	for id, want := range map[string]bool{
		"5c146b14-3c52-8afd-938a-375d0df1fbf6": true,
		"5C146B14-3C52-8AFD-B38A-375D0DF1FBF6": true,  // section 4: input is case-insensitive
		"5c146b14-3c52-4afd-938a-375d0df1fbf6": false, // version 4
		"5c146b14-3c52-8afd-138a-375d0df1fbf6": false, // NCS variant
		"5c146b14-3c52-8afd-d38a-375d0df1fbf6": false, // Microsoft variant
		"5c146b14-3c52-8afd-f38a-375d0df1fbf6": false, // reserved variant
		"00000000-0000-0000-0000-000000000000": false, // Nil, section 5.9
		"ffffffff-ffff-ffff-ffff-ffffffffffff": false, // Max, section 5.10
	} {
		if got := isBuiltInRoleIDSpace(id); got != want {
			t.Errorf("isBuiltInRoleIDSpace(%s) = %v, want %v", id, got, want)
		}
	}
}
