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

package memberidentity

import (
	"errors"
	"maps"
	"strings"
	"testing"
)

var (
	identityA = "spki:" + strings.Repeat("a", 64)
	identityB = "spki:" + strings.Repeat("0123456789abcdef", 4)
)

func TestFromPublicKeyInfo(t *testing.T) {
	// The SHA-256 of "abc" (FIPS 180-4).
	const want = "spki:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	got := FromPublicKeyInfo([]byte("abc"))
	if got != want {
		t.Fatalf("FromPublicKeyInfo = %q, want %q", got, want)
	}
	if err := Validate(got); err != nil {
		t.Fatalf("Validate of a derived identity: %v", err)
	}
}

func TestValidate(t *testing.T) {
	digest := strings.TrimPrefix(identityA, "spki:")
	for _, bad := range []string{
		"", digest, "sha256:" + digest, "spki:" + digest[1:], identityA + "a",
		"spki:" + strings.ToUpper(digest), "spki:" + digest[1:] + "g", "spki:" + digest[1:] + "/",
	} {
		var format *FormatError
		if err := Validate(bad); !errors.As(err, &format) || format.Identity != bad {
			t.Errorf("Validate(%q) = %v, want *FormatError naming it", bad, err)
		}
	}
	if err := Validate(identityB); err != nil {
		t.Errorf("Validate(%q) = %v", identityB, err)
	}
}

func TestParse(t *testing.T) {
	got, err := Parse([]string{"1=" + identityA, " 2 = " + identityB + " ", ""})
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if want := map[uint64]string{1: identityA, 2: identityB}; !maps.Equal(got, want) {
		t.Fatalf("Parse = %v, want %v", got, want)
	}
	for name, specs := range map[string][]string{
		"no separator": {identityA},
		"no number":    {"x=" + identityA},
		"zero":         {"0=" + identityA},
		"named twice":  {"1=" + identityA, "1=" + identityB},
	} {
		var parse *ParseError
		if _, err := Parse(specs); !errors.As(err, &parse) || parse.Input != specs[len(specs)-1] {
			t.Errorf("%s: error = %v, want *ParseError naming the specification", name, err)
		}
	}
	var format *FormatError
	if _, err := Parse([]string{"1=nonsense"}); !errors.As(err, &format) {
		t.Errorf("malformed identity: error = %v, want *FormatError", err)
	}
}

// Administrators see these texts on every transport.
func TestErrorTexts(t *testing.T) {
	tests := []struct {
		err  error
		want string
	}{
		{&ParseError{Input: "x"}, `cluster: invalid member identity "x", expected a unique replicaID=spki:<sha256-hex> with a non-zero replica ID`},
		{&FormatError{Identity: "x"}, `cluster: member identity "x" is not of the form spki:<64 lower-case hex digits>`},
		{&AddressMismatchError{ShardID: 1, ReplicaID: 2, Committed: "a:1", Address: "b:1"}, "cluster: replica 2 of shard 1 is committed at a:1, not b:1"},
		{&ConflictError{ShardID: 1, ReplicaID: 2, Committed: "old", Override: "new"}, "cluster: identity new for replica 2 of shard 1 contradicts the committed identity old"},
	}
	for _, tc := range tests {
		if got := tc.err.Error(); got != tc.want {
			t.Errorf("text = %q, want %q", got, tc.want)
		}
	}
}
