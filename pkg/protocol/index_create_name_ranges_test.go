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

package protocol

import (
	"bytes"
	"errors"
	"testing"
)

// The name-range refusal round-trips in the one flags byte beside the other
// flags, with and without a cap, and a create without it decodes without it
// (go-qrdb#2753).
func TestIndexCreateOpts_NameRangesRoundTrip(t *testing.T) {
	for _, in := range []IndexCreateOptions{
		{NameRanges: true},
		{Owner: "o", MaxIndexes: 7, NameRanges: true},
		{Owner: "o", Unique: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true, NameRanges: true},
	} {
		cmd, err := EncodeIndexCreateOpts("idx", "f", in)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if got := cmd[len(cmd)-1]; got&IndexCreateFlagNameRanges == 0 {
			t.Fatalf("%+v: flags byte %#x lacks IndexCreateFlagNameRanges", in, got)
		}
		_, _, opts, err := DecodeIndexCreateOpts(cmd[1:])
		if err != nil || opts != in {
			t.Fatalf("decode = (%+v, %v), want %+v", opts, err, in)
		}
	}
	cmd, err := EncodeIndexCreateOpts("idx", "f", IndexCreateOptions{Owner: "o", KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, _, opts, err := DecodeIndexCreateOpts(cmd[1:]); err != nil || opts.NameRanges {
		t.Fatalf("a create without the flag decodes as (%+v, %v), want NameRanges unset", opts, err)
	}
}

// decodeFlagsBeforeNameRanges is the flags check of the decoder released
// with KeyOrderUnique, before IndexCreateFlagNameRanges.
func decodeFlagsBeforeNameRanges(payload []byte) error {
	flags := payload[len(payload)-1]
	if flags&^(IndexCreateFlagRescope|IndexCreateFlagKeyOrder|IndexCreateFlagKeyOrderRecord|IndexCreateFlagKeyOrderUnique) != 0 {
		return &InvalidCommandError{Reason: "index create: unknown flags"}
	}
	return nil
}

// A create carrying NameRanges carries a bit the decoder before it refuses,
// so a member of that release never adopts a create another member refuses.
func TestIndexCreateOpts_NameRangesRefusedByAnEarlierDecoder(t *testing.T) {
	cmd, err := EncodeIndexCreateOpts("idx", "f", IndexCreateOptions{KeyOrder: true, Catalog: true, NameRanges: true})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	var invalid *InvalidCommandError
	if err := decodeFlagsBeforeNameRanges(cmd[1:]); !errors.As(err, &invalid) {
		t.Fatalf("the earlier decoder accepts a NameRanges create (err %v)", err)
	}
	if _, _, _, err := DecodeIndexCreateOpts(cmd[1:]); err != nil {
		t.Fatalf("this decoder refuses a NameRanges create: %v", err)
	}
}

// The rebuild refusal round-trips in its own bit of the flags byte, which the
// decoder released with NameRanges refuses, and setting it changes nothing
// else in the command (go-qrdb#2825).
func TestIndexCreateOpts_NameRangesRebuildRoundTrip(t *testing.T) {
	const released = IndexCreateFlagRescope | IndexCreateFlagKeyOrder | IndexCreateFlagKeyOrderRecord |
		IndexCreateFlagKeyOrderUnique | IndexCreateFlagNameRanges | IndexCreateFlagUniqueStrict
	if IndexCreateFlagNameRangesRebuild&released != 0 {
		t.Fatalf("IndexCreateFlagNameRangesRebuild %#x reuses a released bit (%#x)", IndexCreateFlagNameRangesRebuild, released)
	}
	for _, in := range []IndexCreateOptions{
		{NameRanges: true},
		{Owner: "o", MaxIndexes: 7, NameRanges: true},
		{Owner: "o", Unique: true, Rescope: true, KeyOrder: true, Catalog: true, KeyOrderRecord: true, KeyOrderUnique: true, UniqueStrict: true, NameRanges: true},
	} {
		without, err := EncodeIndexCreateOpts("idx", "f", in)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if without[len(without)-1]&^released != 0 {
			t.Fatalf("%+v: flags byte %#x carries a bit no release knows", in, without[len(without)-1])
		}
		if _, _, opts, err := DecodeIndexCreateOpts(without[1:]); err != nil || opts != in {
			t.Fatalf("decode = (%+v, %v), want %+v", opts, err, in)
		}
		in.NameRangesRebuild = true
		cmd, err := EncodeIndexCreateOpts("idx", "f", in)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		without[len(without)-1] |= IndexCreateFlagNameRangesRebuild
		if !bytes.Equal(cmd, without) {
			t.Fatalf("%+v encodes as %x, want %x", in, cmd, without)
		}
		if _, _, opts, err := DecodeIndexCreateOpts(cmd[1:]); err != nil || opts != in {
			t.Fatalf("decode = (%+v, %v), want %+v", opts, err, in)
		}
	}

	// Alone, it still carries the cap and the flags byte.
	in := IndexCreateOptions{NameRangesRebuild: true}
	cmd, err := EncodeIndexCreateOpts("idx", "f", in)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if _, _, opts, err := DecodeIndexCreateOpts(cmd[1:]); err != nil || opts != in {
		t.Fatalf("decode = (%+v, %v), want %+v", opts, err, in)
	}
}
