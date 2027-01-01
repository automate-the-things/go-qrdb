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
	"errors"
	"strings"
	"testing"
)

func TestCompactionStateRoundTrip(t *testing.T) {
	cmds := []CompactionStateCommand{
		{Kind: CompactionStateSetPolicy, Scope: "acme/app/", Policy: []byte(`{"policy":{"mode":"revision","retainRevisions":5}}`)},
		{Kind: CompactionStateClear, Scope: ""},
		{Kind: CompactionStateSample, Scope: "\x00node", At: 1_700_000_000_000_000_000, Revision: 42},
	}
	for _, want := range cmds {
		encoded, err := EncodeCompactionState(want)
		if err != nil || encoded[0] != OpCompactionState {
			t.Fatalf("EncodeCompactionState(%+v) = %v, %v", want, encoded, err)
		}
		cmd, err := DecodeCommand(encoded)
		if err != nil {
			t.Fatalf("DecodeCommand: %v", err)
		}
		got, err := DecodeCompactionState(cmd.Payload)
		if err != nil {
			t.Fatalf("DecodeCompactionState: %v", err)
		}
		if got.Kind != want.Kind || got.Scope != want.Scope || string(got.Policy) != string(want.Policy) || got.At != want.At || got.Revision != want.Revision {
			t.Fatalf("round trip = %+v, want %+v", got, want)
		}
	}
}

func TestEncodeCompactionState_Refuses(t *testing.T) {
	for name, cmd := range map[string]CompactionStateCommand{
		"unknown kind":        {Kind: 99, Scope: "a/b/"},
		"set without policy":  {Kind: CompactionStateSetPolicy, Scope: "a/b/"},
		"scope too long":      {Kind: CompactionStateClear, Scope: strings.Repeat("x", 70000)},
		"clear with a policy": {Kind: CompactionStateClear, Scope: "a/b/", Policy: []byte("{}")},
	} {
		if _, err := EncodeCompactionState(cmd); err == nil {
			t.Fatalf("%s: EncodeCompactionState accepted %+v", name, cmd)
		}
	}
}

func TestDecodeCompactionState_RefusesMalformedPayloads(t *testing.T) {
	good, _ := EncodeCompactionState(CompactionStateCommand{Kind: CompactionStateSample, Scope: "a/b/", At: 1, Revision: 2})
	for name, payload := range map[string][]byte{
		"empty":            nil,
		"no scope length":  {byte(CompactionStateClear)},
		"short scope":      {byte(CompactionStateClear), 5, 0, 'a'},
		"unknown kind":     {9, 0, 0},
		"short sample":     append([]byte(nil), good[1:len(good)-1]...),
		"clear with body":  {byte(CompactionStateClear), 0, 0, 1},
		"set without body": {byte(CompactionStateSetPolicy), 0, 0},
	} {
		var ice *InvalidCommandError
		if _, err := DecodeCompactionState(payload); !errors.As(err, &ice) {
			t.Fatalf("%s: DecodeCompactionState = %v, want *InvalidCommandError", name, err)
		}
	}
}
