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
	"strings"
	"testing"
)

func TestCompactRefusal_RoundTrip(t *testing.T) {
	for _, reason := range []CompactRefusalReason{CompactRefusalInvalid, CompactRefusalFuture, CompactRefusalCompacted} {
		data := EncodeCompactRefusal(reason, -3, 1<<40)
		gotReason, requested, bound, ok := DecodeCompactRefusal(data)
		if !ok || gotReason != reason || requested != -3 || bound != 1<<40 {
			t.Fatalf("round trip of %d = %d, %d, %d, %v", reason, gotReason, requested, bound, ok)
		}
		// A generic reader still sees an application error -- never a result.
		msg, kind, isErr := DecodeAppErrorKind(data)
		if !isErr || kind != AppErrorInvalid || !strings.HasPrefix(msg, "mvcc compact: revision -3") {
			t.Fatalf("generic decode of %d = %q, %d, %v", reason, msg, kind, isErr)
		}
	}
}

func TestDecodeCompactRefusal_RejectsOtherPayloads(t *testing.T) {
	for name, data := range map[string][]byte{
		"ordinary result":     {1},
		"another app error":   EncodeAppError(AppErrorInvalid, "x"),
		"guard refusal":       EncodeGuardRefusal([]byte("k")),
		"truncated body":      EncodeCompactRefusal(CompactRefusalFuture, 1, 2)[:20],
		"trailing bytes":      append(EncodeCompactRefusal(CompactRefusalFuture, 1, 2), 0),
		"nil":                 nil,
		"prefix without body": appErrorPrefix,
		"marker without body": append(append([]byte{}, appErrorPrefix...), compactRefusalMarker...),
	} {
		if _, _, _, ok := DecodeCompactRefusal(data); ok {
			t.Errorf("%s decoded as a compaction refusal", name)
		}
	}
}

func TestCompactRefusalMessage_EveryReason(t *testing.T) {
	tests := map[CompactRefusalReason]string{
		CompactRefusalInvalid:      "is invalid",
		CompactRefusalFuture:       "future revision (current 9)",
		CompactRefusalCompacted:    "has been compacted (floor 9)",
		CompactRefusalReason(0xEE): "unknown reason 238",
	}
	for reason, want := range tests {
		if got := compactRefusalMessage(reason, 4, 9); !strings.Contains(got, want) {
			t.Errorf("compactRefusalMessage(%d) = %q, want it to contain %q", reason, got, want)
		}
	}
}
