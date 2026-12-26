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
