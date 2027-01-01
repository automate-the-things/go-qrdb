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

import "testing"

func TestTxnReadRefusal_RoundTrip(t *testing.T) {
	data := EncodeTxnReadRefusal(4<<20, 4<<20+7)
	limit, read, ok := DecodeTxnReadRefusal(data)
	if !ok || limit != 4<<20 || read != 4<<20+7 {
		t.Fatalf("DecodeTxnReadRefusal = (%d, %d, %v), want (%d, %d, true)", limit, read, ok, 4<<20, 4<<20+7)
	}
	// A generic reader still sees an application error -- never a result.
	msg, kind, isErr := DecodeAppErrorKind(data)
	if !isErr || kind != AppErrorInvalid || msg != txnReadRefusalMessage(4<<20, 4<<20+7) {
		t.Fatalf("DecodeAppErrorKind = (%q, %d, %v), want the invalid-kind refusal message", msg, kind, isErr)
	}
}

func TestTxnReadRefusal_RejectsOtherPayloads(t *testing.T) {
	short := EncodeTxnReadRefusal(1, 2)
	for name, data := range map[string][]byte{
		"nil":             nil,
		"plain result":    []byte("plain result"),
		"other refusal":   EncodeAppError(AppErrorInvalid, "x"),
		"compact refusal": EncodeCompactRefusal(CompactRefusalInvalid, 1, 2),
		"truncated body":  short[:len(short)-1],
	} {
		if _, _, ok := DecodeTxnReadRefusal(data); ok {
			t.Errorf("%s decoded as a transaction-read refusal", name)
		}
	}
}
