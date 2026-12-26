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

package statemachine

import (
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

func TestSwapErasingHistoryRefusal_TakesOneNamedKeyRecord(t *testing.T) {
	longest := strings.Repeat("a", maxNamedKeyLen)
	accepted := []string{
		"__sys:dek/keys/pay", "acme/__sys:dek/keys/pay", "acme/__sys:dek/keys/A.b_c-9",
		"acme/__sys:dek/keys/" + longest,
	}
	refused := []string{
		"", "__sys:dek/keys/", "acme/__sys:dek/keys/", "__sys:dek/keyring", "acme/__sys:dek/keyring",
		"acme/", "acme/orders/1", "/__sys:dek/keys/pay", "a/b/__sys:dek/keys/pay", "acme__sys:dek/keys/pay",
		"__sys:dek/keys/pay/x", "__sys:dek/keys/.pay", "__sys:dek/keys/pa y", "__sys:dek/keys/pay\x00",
		"__sys:dek/keys/" + longest + "a", "x/__sys:dek/keys/__sys:dek/keys/pay",
	}
	check := func(key string, want bool) {
		// The payload of an empty key is built by hand: the encoder refuses it.
		cmd := mustEncode(protocol.EncodeCompareAndSwap([]byte(key), []byte("a"), []byte("b")))
		res, got, err := SwapErasingHistoryRefusal(cmd[1:])
		if err != nil {
			t.Fatalf("%q: %v", key, err)
		}
		if got != want {
			t.Errorf("%q: refused = %v, want %v", key, got, want)
		}
		if _, isErr := protocol.DecodeAppError(res.Data); isErr != want {
			t.Errorf("%q: result %q, refusal in it = %v, want %v", key, res.Data, isErr, want)
		}
	}
	for _, k := range accepted {
		check(k, false)
	}
	for _, k := range refused {
		check(k, true)
	}
	if _, _, err := SwapErasingHistoryRefusal([]byte{9}); err == nil {
		t.Error("a malformed payload was not reported")
	}
}

// TestStateMachines_SwapErasingHistory: no state machine here keeps a
// revision, so each applies the command as the plain swap and refuses a key
// that is not a named key's record without changing it.
func TestStateMachines_SwapErasingHistory(t *testing.T) {
	const record, other = "acme/__sys:dek/keys/pay", "acme/orders/1"
	encode := func(key, expected, next string) []byte {
		return mustEncode(protocol.EncodeSwapErasingHistory([]byte(key), []byte(expected), []byte(next)))
	}
	for name, build := range conformanceTargets() {
		t.Run(name, func(t *testing.T) {
			target := build(t)
			for _, k := range []string{record, other} {
				if _, err := target.apply(t, buildKVCmd(kv.OpPut, []byte(k), []byte("v1"))); err != nil {
					t.Fatalf("seed: %v", err)
				}
			}
			for _, step := range []struct {
				expected string
				want     uint64
				value    string
			}{{"stale", protocol.ResultNotSwapped, "v1"}, {"v1", protocol.ResultSwapped, "cleared"}} {
				res, err := applyGuarded(t, target, encode(record, step.expected, "cleared"))
				if err != nil || res.Value != step.want {
					t.Fatalf("expecting %q: %+v, %v, want %d", step.expected, res, err, step.want)
				}
				if got := target.lookup(t, []byte(record)); string(got) != step.value {
					t.Fatalf("expecting %q: value = %q, want %q", step.expected, got, step.value)
				}
			}
			res, err := target.apply(t, encode(other, "v1", "cleared"))
			if err != nil {
				t.Fatalf("a refusal reached Raft as an error: %v", err)
			}
			if _, refused := protocol.DecodeAppError(res.Data); !refused {
				t.Fatalf("result = %+v, want a refusal", res)
			}
			if got := target.lookup(t, []byte(other)); string(got) != "v1" {
				t.Fatalf("value after the refusal = %q", got)
			}
			// Truncated: an error, as it is for the plain swap.
			if _, err = target.apply(t, []byte{protocol.OpSwapErasingHistory, 9}); err == nil {
				t.Fatal("a malformed entry was not reported")
			}
		})
	}
}
