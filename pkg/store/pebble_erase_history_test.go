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

package store

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// TestPebbleStateMachine_SwapErasingHistory: this state machine keeps no
// revisions, so the command is the plain swap for a named key's record and is
// refused, with nothing changed, for any other key.
func TestPebbleStateMachine_SwapErasingHistory(t *testing.T) {
	s, _ := openStoreWithHub(t)
	const record, other = "acme/__sys:dek/keys/pay", "acme/orders/1"
	swap := func(key, expected string) []byte {
		return mustEncode(protocol.EncodeSwapErasingHistory([]byte(key), []byte(expected), []byte("cleared")))
	}
	res := applyExtEntries(t, s, []sm.Entry{
		{Index: 1, Cmd: mustEncode(kv.EncodePutIfAbsent([]byte(record), []byte("v1")))},
		{Index: 2, Cmd: mustEncode(kv.EncodePutIfAbsent([]byte(other), []byte("v1")))},
		{Index: 3, Cmd: swap(record, "stale")},
		{Index: 4, Cmd: swap(record, "v1")},
		{Index: 5, Cmd: swap(other, "v1")},
		{Index: 6, Cmd: swap(record, "cleared")},
		{Index: 7, Cmd: mustEncode(protocol.EncodeCompareAndSwap([]byte(other), []byte("v1"), []byte("v2")))},
	})
	for i, want := range map[int]uint64{
		2: protocol.ResultNotSwapped, 3: protocol.ResultSwapped, 5: protocol.ResultSwapped,
		6: protocol.ResultSwapped, // the refused command left the other key's value
	} {
		if _, refused := protocol.DecodeAppError(res[i].Data); refused || res[i].Value != want {
			t.Errorf("entry %d = %+v, want %d", i+1, res[i], want)
		}
	}
	if _, refused := protocol.DecodeAppError(res[4].Data); !refused {
		t.Errorf("another key = %+v, want a refusal", res[4])
	}
	if _, _, err := pebbleHandleSwapErasingHistory(s, nil, []byte{9}); err == nil {
		t.Error("a malformed payload was not reported")
	}
}
