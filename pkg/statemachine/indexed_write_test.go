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

package statemachine

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

// must fails the test on an encode error.
func must(t *testing.T) func([]byte, error) []byte {
	return func(cmd []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return cmd
	}
}

// With an MVCC store configured the form reaches it as the inner command does:
// the same arguments, at the revision of the outer entry.
func TestStateMachines_IndexedWriteReachesTheMVCCStore(t *testing.T) {
	builds := map[string]func(ms MVCCStore) func(*testing.T, []byte) (sm.Result, error){
		"KVStateMachine": func(ms MVCCStore) func(*testing.T, []byte) (sm.Result, error) {
			k := newTestKVSM(WithKVMVCCStore(ms))
			return func(_ *testing.T, cmd []byte) (sm.Result, error) {
				results := make([]sm.Result, 1)
				err := k.Update([]sm.Entry{{Index: 1, Cmd: cmd}}, results)
				return results[0], err
			}
		},
		"RegularStateMachine": func(ms MVCCStore) func(*testing.T, []byte) (sm.Result, error) {
			return updaterWithContext(newRegularWithMVCC(ms).Update)
		},
		"FastStateMachine": func(ms MVCCStore) func(*testing.T, []byte) (sm.Result, error) {
			f, _ := newTestFSMWithMVCC(ms)
			return updaterWithContext(f.Update)
		},
	}
	for name, build := range builds {
		t.Run(name, func(t *testing.T) {
			enc := must(t)
			ms := &mockMVCCStore{}
			apply := build(ms)
			form := func(cmd []byte) uint64 {
				t.Helper()
				res, err := apply(t, enc(protocol.EncodeIndexedWrite(cmd)))
				if err != nil || res.Value == 0 {
					t.Fatalf("Update = %+v, %v, want a revision", res, err)
				}
				return res.Value
			}

			rev := form(enc(protocol.EncodeMVCCPut([]byte("k"), []byte("v"), 7)))
			wantPut := []mvccPutCall{{Key: []byte("k"), Value: []byte("v"), LeaseID: 7, Revision: rev}}
			if !reflect.DeepEqual(ms.putCalls, wantPut) {
				t.Fatalf("Put calls = %+v, want %+v", ms.putCalls, wantPut)
			}

			rev = form(enc(protocol.EncodeMVCCDelete([]byte("k"))))
			wantDelete := []mvccDeleteCall{{Key: []byte("k"), Revision: rev}}
			if !reflect.DeepEqual(ms.deleteCalls, wantDelete) {
				t.Fatalf("Delete calls = %+v, want %+v", ms.deleteCalls, wantDelete)
			}
		})
	}
}

// Every state machine honours the same contract for the indexed write form.
// None of them keeps an index, so the form is its inner command: the same
// result, the same value, the same refusal, and a guard goes around it.
func TestStateMachines_IndexedWriteContract(t *testing.T) {
	enc := must(t)
	key := []byte("k")
	served := map[string]struct {
		cmd    []byte
		want   string // value of k afterwards; empty means absent
		native bool   // served by KVStateMachine alone when no MVCC store is set
	}{
		"kv put":    {buildKVCmd(kv.OpPut, key, []byte("w")), "w", false},
		"put":       {enc(protocol.EncodeMVCCPut(key, []byte("w"), 0)), "w", true},
		"delete":    {enc(protocol.EncodeMVCCDelete(key)), "", true},
		"swap":      {enc(protocol.EncodeCompareAndSwap(key, []byte("v"), []byte("w"))), "w", false},
		"lost swap": {enc(protocol.EncodeCompareAndSwap(key, []byte("x"), []byte("w"))), "v", false},
	}
	for name, build := range conformanceTargets() {
		t.Run(name, func(t *testing.T) {
			enc := must(t)
			seeded := func(t *testing.T) conformanceTarget {
				t.Helper()
				target := build(t)
				if _, err := target.apply(t, buildKVCmd(kv.OpPut, key, []byte("v"))); err != nil {
					t.Fatalf("seed: %v", err)
				}
				return target
			}
			apply := func(t *testing.T, target conformanceTarget, cmd []byte) sm.Result {
				t.Helper()
				res, err := target.apply(t, cmd)
				if err != nil {
					t.Fatalf("Update: %v", err)
				}
				return res
			}

			t.Run("dispatches OpIndexedWrite", func(t *testing.T) {
				if _, ok := build(t).handlers[protocol.OpIndexedWrite]; !ok {
					t.Fatalf("%s has no handler for OpIndexedWrite: the write would be refused as an unknown opcode", name)
				}
			})

			for cmdName, c := range served {
				t.Run(cmdName+" applies as it does alone", func(t *testing.T) {
					alone, form := seeded(t), seeded(t)
					want := apply(t, alone, c.cmd)
					got := apply(t, form, enc(protocol.EncodeIndexedWrite(c.cmd)))
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("result = %+v, want the inner command's %+v", got, want)
					}
					// Without an MVCC store the other two refuse an MVCC
					// command, in the form as alone, and k keeps its value.
					wantRefused, wantValue := false, c.want
					if c.native && name != "KVStateMachine" {
						wantRefused, wantValue = true, "v"
					}
					if _, refused := protocol.DecodeAppError(got.Data); refused != wantRefused {
						t.Fatalf("refused = %v, want %v: %x", refused, wantRefused, got.Data)
					}
					if v := form.lookup(t, key); string(v) != wantValue {
						t.Fatalf("k = %q, want %q", v, wantValue)
					}
				})
			}

			t.Run("a guard goes around it", func(t *testing.T) {
				target := seeded(t)
				form := enc(protocol.EncodeIndexedWrite(buildKVCmd(kv.OpPut, key, []byte("w"))))
				res := apply(t, target, guardAbsent(t, "k", form))
				if at, refused := protocol.DecodeGuardRefusal(res.Data); !refused || string(at) != "k" {
					t.Fatalf("Result.Data = %x, want a guard refusal naming k", res.Data)
				}
				if v := target.lookup(t, key); string(v) != "v" {
					t.Fatalf("the refused write landed: k = %q", v)
				}
				apply(t, target, guardAbsent(t, "fence", form))
				if v := target.lookup(t, key); string(v) != "w" {
					t.Fatalf("k = %q, want %q", v, "w")
				}
			})

			t.Run("an inner command it does not serve is refused as it is alone", func(t *testing.T) {
				target := build(t)
				cmd := enc(protocol.EncodeMVCCPutIfAbsent(key, []byte("w"), 0))
				want := apply(t, target, cmd)
				got := apply(t, target, enc(protocol.EncodeIndexedWrite(cmd)))
				if _, refused := protocol.DecodeAppError(got.Data); !refused || !reflect.DeepEqual(got, want) {
					t.Fatalf("result = %+v, want the refusal %+v", got, want)
				}
				if v := target.lookup(t, key); v != nil {
					t.Fatalf("the refused write landed: k = %q", v)
				}
			})

			t.Run("a malformed form is a decode fault", func(t *testing.T) {
				for _, cmd := range [][]byte{
					{protocol.OpIndexedWrite},
					append([]byte{protocol.OpIndexedWrite}, buildKVCmd(kv.OpDelete, key, nil)...),
				} {
					target := seeded(t)
					_, err := target.apply(t, cmd)
					var incomplete *IncompleteDataError
					if !errors.As(err, &incomplete) {
						t.Fatalf("Update(%x) = %v, want *IncompleteDataError", cmd, err)
					}
					if v := target.lookup(t, key); string(v) != "v" {
						t.Fatalf("a malformed form changed k to %q", v)
					}
				}
			})
		})
	}
}
