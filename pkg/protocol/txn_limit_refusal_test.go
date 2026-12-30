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
	"strings"
	"testing"
)

func TestTxnLimitRefusal_RoundTrip(t *testing.T) {
	for which, named := range map[TxnLimit]string{
		TxnLimitStoredBytes: TxnLimitStoredBytes.String(),
		TxnLimitVisitedKeys: TxnLimitVisitedKeys.String(),
		TxnLimitReadBytes:   TxnLimitReadBytes.String(),
	} {
		data := EncodeTxnLimitRefusal(which, 8<<20, 8<<20+7)
		// The figures are little-endian on every replica.
		figures := []byte{0, 0, 0x80, 0, 0, 0, 0, 0, 7, 0, 0x80, 0, 0, 0, 0, 0}
		if !bytes.HasSuffix(data, append([]byte{byte(which)}, figures...)) {
			t.Fatalf("EncodeTxnLimitRefusal = %x, want it to end in %x%x", data, byte(which), figures)
		}
		got, limit, need, ok := DecodeTxnLimitRefusal(data)
		if !ok || got != which || limit != 8<<20 || need != 8<<20+7 {
			t.Fatalf("DecodeTxnLimitRefusal = (%v, %d, %d, %v), want (%v, %d, %d, true)", got, limit, need, ok, which, 8<<20, 8<<20+7)
		}
		// A generic reader still sees an application error, which names
		// the bound crossed -- never a result.
		msg, kind, isErr := DecodeAppErrorKind(data)
		if !isErr || kind != AppErrorInvalid || !strings.Contains(msg, named) || !strings.Contains(msg, "8388615") {
			t.Fatalf("DecodeAppErrorKind = (%q, %d, %v), want an invalid-kind refusal naming %q", msg, kind, isErr, named)
		}
	}
}

func TestTxnLimitRefusal_RejectsOtherPayloads(t *testing.T) {
	whole := EncodeTxnLimitRefusal(TxnLimitStoredBytes, 1, 2)
	for name, data := range map[string][]byte{
		"nil":            nil,
		"plain result":   []byte("plain result"),
		"other refusal":  EncodeAppError(AppErrorInvalid, "x"),
		"read refusal":   EncodeTxnReadRefusal(1, 2),
		"truncated body": whole[:len(whole)-1],
		"trailing byte":  append(append([]byte(nil), whole...), 0),
	} {
		if _, _, _, ok := DecodeTxnLimitRefusal(data); ok {
			t.Errorf("%s decoded as a transaction-limit refusal", name)
		}
	}
}
