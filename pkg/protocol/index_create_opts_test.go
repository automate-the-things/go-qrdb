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

package protocol

import (
	"encoding/binary"
	"testing"
)

// TestIndexCreateOptions_Roundtrip covers go-qrdb#34: every option the command
// can carry must survive Encode -> Decode, including the case-sensitivity flag
// the old positional signature could not express.
func TestIndexCreateOptions_Roundtrip(t *testing.T) {
	tests := []struct {
		name string
		opts IndexCreateOptions
	}{
		{"zero value", IndexCreateOptions{}},
		{"unique", IndexCreateOptions{Unique: true}},
		{"sparse", IndexCreateOptions{Sparse: true}},
		{"numeric", IndexCreateOptions{Numeric: true}},
		{"case-insensitive", IndexCreateOptions{CaseInsensitive: true}},
		{"unique + case-insensitive", IndexCreateOptions{Unique: true, CaseInsensitive: true}},
		{"all", IndexCreateOptions{Unique: true, Sparse: true, Numeric: true, CaseInsensitive: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			encoded, err := EncodeIndexCreateOpts("by_email", "email", tt.opts)
			if err != nil {
				t.Fatalf("EncodeIndexCreateOpts: %v", err)
			}
			cmd, err := DecodeCommand(encoded)
			if err != nil {
				t.Fatalf("DecodeCommand: %v", err)
			}

			name, fieldName, got, err := DecodeIndexCreateOpts(cmd.Payload)
			if err != nil {
				t.Fatalf("DecodeIndexCreateOpts: %v", err)
			}
			if name != "by_email" || fieldName != "email" {
				t.Fatalf("name/field = %q/%q; want by_email/email", name, fieldName)
			}
			if got != tt.opts {
				t.Errorf("opts = %+v; want %+v", got, tt.opts)
			}
		})
	}
}

// TestIndexCreateOptions_FlagsAreDistinctBits guards the wire encoding itself.
// Two options sharing a bit would round-trip through the struct above while
// silently turning one property into another on the wire.
func TestIndexCreateOptions_FlagsAreDistinctBits(t *testing.T) {
	seen := map[byte]string{}
	for name, bit := range map[string]byte{
		"unique":           IndexFlagUnique,
		"sparse":           IndexFlagSparse,
		"numeric":          IndexFlagNumeric,
		"case_insensitive": IndexFlagCaseInsensitive,
	} {
		if bit == 0 {
			t.Errorf("%s flag is zero, so it cannot be encoded", name)
		}
		if bit&(bit-1) != 0 {
			t.Errorf("%s flag %08b is not a single bit", name, bit)
		}
		if other, dup := seen[bit]; dup {
			t.Errorf("%s and %s share bit %08b", name, other, bit)
		}
		seen[bit] = name
	}
}

// TestDecodeIndexCreateOpts_LegacyPayloadIsCaseSensitive is the compatibility
// guarantee go-qrdb#34 turns on: a command written before
// IndexFlagCaseInsensitive existed has the bit clear and must decode to a
// case-SENSITIVE index -- what those commands meant. Encoding the flag the
// other way round would reinterpret every replayed Raft log entry.
//
// The payload here is built BY HAND from the documented wire layout rather
// than by calling the encoder under test, so the assertion does not depend on
// the code under test to produce its own fixture.
func TestDecodeIndexCreateOpts_LegacyPayloadIsCaseSensitive(t *testing.T) {
	// [nameLen:2 LE][name][fieldLen:2 LE][field][flags:1]
	const name, field = "by_team", "team"
	payload := make([]byte, 0, 2+len(name)+2+len(field)+1)
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(name)))
	payload = append(payload, name...)
	payload = binary.LittleEndian.AppendUint16(payload, uint16(len(field)))
	payload = append(payload, field...)
	// A pre-#34 writer could only ever set these three bits.
	payload = append(payload, IndexFlagUnique|IndexFlagSparse|IndexFlagNumeric)

	gotName, gotField, opts, err := DecodeIndexCreateOpts(payload)
	if err != nil {
		t.Fatalf("DecodeIndexCreateOpts: %v", err)
	}
	if gotName != name || gotField != field {
		t.Fatalf("name/field = %q/%q; want %q/%q", gotName, gotField, name, field)
	}
	if opts.CaseInsensitive {
		t.Error("a payload predating IndexFlagCaseInsensitive decoded as case-INSENSITIVE; " +
			"every replayed log entry would silently change meaning")
	}
	if !opts.Unique || !opts.Sparse || !opts.Numeric {
		t.Errorf("legacy flags lost: %+v", opts)
	}
}
