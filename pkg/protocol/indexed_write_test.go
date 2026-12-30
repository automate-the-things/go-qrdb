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
	"bytes"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// encoded returns cmd, failing the test when its encoder did.
func encoded(t *testing.T) func(cmd []byte, err error) []byte {
	return func(cmd []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return cmd
	}
}

// Every accepted command comes back whole, opcode included, and the form
// costs one byte in the log.
func TestIndexedWrite_RoundTrip(t *testing.T) {
	enc := encoded(t)
	key, value := []byte("user:1"), []byte(`{"email":"a@x"}`)
	for name, inner := range map[string][]byte{
		"kv put":             enc(kv.EncodePut(key, value)),
		"compare and swap":   enc(EncodeCompareAndSwap(key, value, []byte("next"))),
		"mvcc put":           enc(EncodeMVCCPut(key, value, 7)),
		"mvcc put if absent": enc(EncodeMVCCPutIfAbsent(key, value, 7)),
		"mvcc delete":        enc(EncodeMVCCDelete(key)),
	} {
		t.Run(name, func(t *testing.T) {
			before := bytes.Clone(inner)
			cmd, err := EncodeIndexedWrite(inner)
			if err != nil {
				t.Fatalf("EncodeIndexedWrite: %v", err)
			}
			if cmd[0] != OpIndexedWrite || len(cmd) != len(inner)+1 {
				t.Fatalf("command = %x, want the opcode %d before the inner command", cmd, OpIndexedWrite)
			}

			outer, err := DecodeCommand(cmd)
			if err != nil {
				t.Fatalf("DecodeCommand: %v", err)
			}
			got, err := DecodeIndexedWrite(outer.Payload)
			if err != nil {
				t.Fatalf("DecodeIndexedWrite: %v", err)
			}
			if !bytes.Equal(got, before) {
				t.Fatalf("inner command = %x, want %x", got, before)
			}

			// The command is a copy: the caller may reuse its buffer.
			inner[len(inner)-1] ^= 0xff
			if !bytes.Equal(cmd[1:], before) {
				t.Fatal("the encoded command shares the caller's buffer")
			}
		})
	}
}

// A command the form does not accept is refused by the encoder and by the
// decoder, so neither a proposer nor a log entry can carry one.
func TestIndexedWrite_OtherInnerCommandRefused(t *testing.T) {
	enc := encoded(t)
	put := enc(kv.EncodePut([]byte("k"), []byte("v")))
	absent := enc(EncodeCompare([]byte("fence"), CompareTargetVersion, CompareResultEqual, nil, 0, 0, 0))
	op := enc(EncodeOp(OpMVCCPut, []byte("k"), []byte("v"), nil, 0))
	for name, inner := range map[string][]byte{
		"empty":              {},
		"guard":              enc(EncodeGuarded([][]byte{absent}, put)),
		"second wrapper":     append([]byte{OpIndexedWrite}, put...),
		"batch":              enc(EncodeBatch([][]byte{op})),
		"index create":       enc(EncodeIndexCreateOpts("by_email", "email", IndexCreateOptions{})),
		"kv delete":          enc(kv.EncodeDelete([]byte("k"))),
		"kv put if absent":   enc(kv.EncodePutIfAbsent([]byte("k"), []byte("v"))),
		"compare and delete": enc(EncodeCompareAndDelete([]byte("k"), []byte("v"))),
	} {
		t.Run(name, func(t *testing.T) {
			var invalid *InvalidCommandError
			if cmd, err := EncodeIndexedWrite(inner); !errors.As(err, &invalid) || cmd != nil {
				t.Errorf("EncodeIndexedWrite = (%x, %v), want *InvalidCommandError", cmd, err)
			}
			invalid = nil
			if got, err := DecodeIndexedWrite(inner); !errors.As(err, &invalid) || got != nil {
				t.Errorf("DecodeIndexedWrite = (%x, %v), want *InvalidCommandError", got, err)
			}
		})
	}
}
