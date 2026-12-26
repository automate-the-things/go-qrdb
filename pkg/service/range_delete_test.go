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

package service

import (
	"bytes"
	"context"
	stderrors "errors"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	memorystorage "github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
)

// rangeDeleter is the method both range-delete paths carry.
type rangeDeleter interface {
	DeleteRange(ctx context.Context, start, end []byte) error
}

// TestKVService_DeleteRange_ProposesTheRangeCommand checks the Raft path
// proposes one OpDeleteRange carrying both bounds, through a host with an
// active gate and through one with no gate to ask.
func TestKVService_DeleteRange_ProposesTheRangeCommand(t *testing.T) {
	for name, tc := range map[string]struct{ start, end []byte }{
		"bounded":   {[]byte("a/"), []byte("a0")},
		"unbounded": {[]byte("a/"), nil},
	} {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{})
			for hostName, host := range map[string]Host{
				"gated":   &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: true}},
				"ungated": inner,
			} {
				*cmds = nil
				if err := NewKVService(host, 1).(rangeDeleter).DeleteRange(context.Background(), tc.start, tc.end); err != nil {
					t.Fatalf("%s: DeleteRange: %v", hostName, err)
				}
				if len(*cmds) != 1 {
					t.Fatalf("%s: proposed %d commands, want one", hostName, len(*cmds))
				}
				op, _, err := protocol.DecodeOp((*cmds)[0])
				if err != nil {
					t.Fatalf("%s: the proposed command does not decode: %v", hostName, err)
				}
				if op.Type != protocol.OpDeleteRange || !bytes.Equal(op.Key, tc.start) || !bytes.Equal(op.RangeEnd, tc.end) {
					t.Fatalf("%s: proposed %+v, want OpDeleteRange over [%q, %q)", hostName, op, tc.start, tc.end)
				}
			}
		})
	}
}

// TestKVService_DeleteRange_RefusedUntilTheGateIsActive checks a group whose
// replicas cannot all apply OpDeleteRange is never sent one: an older binary
// would fail the entry and stall the group.
func TestKVService_DeleteRange_RefusedUntilTheGateIsActive(t *testing.T) {
	inner, cmds := recordingHost(sm.Result{})
	host := &gatedHost{mockHost: inner, enabled: map[uint64]bool{1: false}}

	err := NewKVService(host, 1).(rangeDeleter).DeleteRange(context.Background(), []byte("a"), nil)
	var notActive *feature.NotActiveError
	if !stderrors.As(err, &notActive) || notActive.Feature != featuregate.RangeDelete || notActive.ShardID != 1 {
		t.Fatalf("DeleteRange on an inactive gate = %v, want a range-delete NotActiveError for shard 1", err)
	}
	if len(*cmds) != 0 {
		t.Fatalf("an inactive gate still proposed %d commands", len(*cmds))
	}
	if len(host.asked) != 1 || host.asked[0] != featuregate.RangeDelete {
		t.Fatalf("the gate was asked %v, want [range-delete]", host.asked)
	}
}

func TestKVService_DeleteRange_Failures(t *testing.T) {
	ctx := context.Background()

	t.Run("an unframeable bound never reaches consensus", func(t *testing.T) {
		inner, cmds := recordingHost(sm.Result{})
		long := make([]byte, protocol.MaxClientKeyLength+1)
		err := NewKVService(inner, 1).(rangeDeleter).DeleteRange(ctx, []byte("a"), long)
		var encodeErr *EncodeRequestError
		if !stderrors.As(err, &encodeErr) || len(*cmds) != 0 {
			t.Fatalf("DeleteRange with an oversize end = %v after %d proposals, want an EncodeRequestError and none", err, len(*cmds))
		}
	})
	t.Run("a NotLeader proposal names the leader", func(t *testing.T) {
		host := &mockHost{syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
		}}
		var notLeader *NotLeaderError
		if err := NewKVService(host, 1).(rangeDeleter).DeleteRange(ctx, []byte("a"), nil); !stderrors.As(err, &notLeader) {
			t.Fatalf("DeleteRange = %T (%v), want *NotLeaderError", err, err)
		}
	})
	t.Run("an encoded application error is surfaced", func(t *testing.T) {
		inner, _ := recordingHost(sm.Result{Data: protocol.EncodeCapabilityError("subsystem not configured")})
		var unsupported *CapabilityUnsupportedError
		if err := NewKVService(inner, 1).(rangeDeleter).DeleteRange(ctx, []byte("a"), nil); !stderrors.As(err, &unsupported) {
			t.Fatalf("DeleteRange = %T (%v), want *CapabilityUnsupportedError", err, err)
		}
	})
}

// TestBackendKVService_DeleteRange checks the dedicated-backend path removes
// [start, end), with an empty end running to the end of the keyspace.
func TestBackendKVService_DeleteRange(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		start, end []byte
		want       []string
	}{
		"bounded keeps its exclusive end":  {[]byte("m"), []byte("z"), []string{"a", "z"}},
		"nil end reaches the keyspace end": {[]byte("m"), nil, []string{"a"}},
	} {
		t.Run(name, func(t *testing.T) {
			store := memorystorage.NewStorage()
			t.Cleanup(func() { _ = store.Close() })
			svc := NewBackendKVService(database.NewStandaloneBackend(store))
			for _, k := range []string{"a", "m", "ma", "z"} {
				if err := svc.Put(ctx, k, []byte(k)); err != nil {
					t.Fatalf("Put(%q): %v", k, err)
				}
			}
			if err := svc.DeleteRange(ctx, tc.start, tc.end); err != nil {
				t.Fatalf("DeleteRange: %v", err)
			}
			got, err := svc.List(ctx, "")
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("keys = %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("keys = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

func TestBackendKVService_DeleteRange_Refusals(t *testing.T) {
	ctx := context.Background()

	t.Run("a dropping database deletes nothing", func(t *testing.T) {
		store := memorystorage.NewStorage()
		t.Cleanup(func() { _ = store.Close() })
		dropping := &database.DroppingError{Name: "orders"}
		svc := NewNamedBackendKVService("orders", database.NewStandaloneBackend(store), func() error { return dropping })
		if err := store.Set([]byte("a"), []byte("1")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		if err := svc.DeleteRange(ctx, []byte("a"), nil); !stderrors.Is(err, dropping) {
			t.Fatalf("DeleteRange while dropping = %v, want the DroppingError", err)
		}
		if v, err := store.Get([]byte("a")); err != nil || string(v) != "1" {
			t.Fatalf("a refused range delete removed the key: %q, %v", v, err)
		}
	})
	t.Run("a sealed barrier names the database", func(t *testing.T) {
		svc := NewNamedBackendKVService("orders", &errBackend{deleteErr: &database.SealedError{}})
		var sealed *BarrierSealedError
		if err := svc.DeleteRange(ctx, []byte("a"), nil); !stderrors.As(err, &sealed) || sealed.Database != "orders" {
			t.Fatalf("DeleteRange on a sealed backend = %v, want a BarrierSealedError naming orders", err)
		}
	})
	t.Run("another backend failure is returned unchanged", func(t *testing.T) {
		fault := &backendDeleteError{}
		if err := NewBackendKVService(&errBackend{deleteErr: fault}).DeleteRange(ctx, []byte("a"), nil); err != fault {
			t.Fatalf("DeleteRange = %v, want the backend's own error", err)
		}
	})
}

// deleteServices are both Raft-backed implementations of CompareAndDelete,
// driven through one table for the reason swapServices gives.
func deleteServices(host Host) map[string]interface {
	CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
} {
	return map[string]interface {
		CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error)
	}{
		"KVService":     NewKVService(host, 1).(*KVService),
		"MVCCKVService": NewMVCCKVService(host, 1).(*MVCCKVService),
	}
}

func TestServices_CompareAndDelete(t *testing.T) {
	ctx := context.Background()
	for name := range deleteServices(&mockHost{}) {
		t.Run(name, func(t *testing.T) {
			inner, cmds := recordingHost(sm.Result{Value: protocol.ResultDeleted})
			deleted, err := deleteServices(inner)[name].CompareAndDelete(ctx, "k", []byte("old"))
			if err != nil || !deleted {
				t.Fatalf("CompareAndDelete = (%v, %v), want (true, nil)", deleted, err)
			}
			if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpCompareAndDelete {
				t.Fatalf("proposed %x, want one OpCompareAndDelete", *cmds)
			}
			key, expected, err := protocol.DecodeCompareAndDelete((*cmds)[0][1:])
			if err != nil || string(key) != "k" || string(expected) != "old" {
				t.Fatalf("the proposed command decodes as %q, %q, %v", key, expected, err)
			}

			refused, _ := recordingHost(sm.Result{Value: protocol.ResultNotDeleted})
			if deleted, err := deleteServices(refused)[name].CompareAndDelete(ctx, "k", []byte("stale")); err != nil || deleted {
				t.Fatalf("a refused delete = (%v, %v), want (false, nil)", deleted, err)
			}

			appErr, _ := recordingHost(sm.Result{Value: protocol.ResultDeleted, Data: protocol.EncodeCapabilityError("subsystem not configured")})
			var unsupported *CapabilityUnsupportedError
			if deleted, err := deleteServices(appErr)[name].CompareAndDelete(ctx, "k", []byte("old")); !stderrors.As(err, &unsupported) || deleted {
				t.Fatalf("an encoded application error = (%v, %v), want a CapabilityUnsupportedError", deleted, err)
			}

			notLeader := &mockHost{syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) {
				return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
			}}
			var nle *NotLeaderError
			if deleted, err := deleteServices(notLeader)[name].CompareAndDelete(ctx, "k", []byte("old")); !stderrors.As(err, &nle) || deleted {
				t.Fatalf("a NotLeader proposal = (%v, %v), want a *NotLeaderError", deleted, err)
			}

			unframed, unframedCmds := recordingHost(sm.Result{Value: protocol.ResultDeleted})
			var encodeErr *EncodeRequestError
			if deleted, err := deleteServices(unframed)[name].CompareAndDelete(ctx, string(make([]byte, 65536)), nil); !stderrors.As(err, &encodeErr) || deleted || len(*unframedCmds) != 0 {
				t.Fatalf("an unframeable key = (%v, %v) after %d proposals, want an EncodeRequestError and none", deleted, err, len(*unframedCmds))
			}
		})
	}
}

func TestMVCCKVService_PutIfAbsent(t *testing.T) {
	ctx := context.Background()

	inner, cmds := recordingHost(sm.Result{Value: kv.ResultStored})
	svc := NewMVCCKVService(inner, 1).(*MVCCKVService)
	stored, err := svc.PutIfAbsent(ctx, "k", []byte("v"))
	if err != nil || !stored {
		t.Fatalf("PutIfAbsent = (%v, %v), want (true, nil)", stored, err)
	}
	// The conditional opcode, not a plain MVCC put: a put would overwrite a
	// key another caller created first.
	if len(*cmds) != 1 || (*cmds)[0][0] != protocol.OpMVCCPutIfAbsent {
		t.Fatalf("proposed %x, want one OpMVCCPutIfAbsent", *cmds)
	}
	key, value, leaseID, err := protocol.DecodeMVCCPut((*cmds)[0][1:])
	if err != nil || string(key) != "k" || string(value) != "v" || leaseID != 0 {
		t.Fatalf("the proposed command decodes as %q, %q, %d, %v", key, value, leaseID, err)
	}

	declined, _ := recordingHost(sm.Result{Value: kv.ResultNotStored})
	if stored, err := NewMVCCKVService(declined, 1).(*MVCCKVService).PutIfAbsent(ctx, "k", []byte("v")); err != nil || stored {
		t.Fatalf("a declined write = (%v, %v), want (false, nil)", stored, err)
	}

	appErr, _ := recordingHost(sm.Result{Value: kv.ResultStored, Data: protocol.EncodeCapabilityError("subsystem not configured")})
	var unsupported *CapabilityUnsupportedError
	if stored, err := NewMVCCKVService(appErr, 1).(*MVCCKVService).PutIfAbsent(ctx, "k", []byte("v")); !stderrors.As(err, &unsupported) || stored {
		t.Fatalf("an encoded application error = (%v, %v), want a CapabilityUnsupportedError", stored, err)
	}

	boom := stderrors.New("consensus unavailable")
	failing := &mockHost{syncProposeFn: func(context.Context, uint64, []byte) (sm.Result, error) { return sm.Result{}, boom }}
	if stored, err := NewMVCCKVService(failing, 1).(*MVCCKVService).PutIfAbsent(ctx, "k", []byte("v")); !stderrors.Is(err, boom) || stored {
		t.Fatalf("a failed proposal = (%v, %v), want the failure wrapped", stored, err)
	}

	unframed, unframedCmds := recordingHost(sm.Result{Value: kv.ResultStored})
	var encodeErr *EncodeRequestError
	if stored, err := NewMVCCKVService(unframed, 1).(*MVCCKVService).PutIfAbsent(ctx, string(make([]byte, 65536)), nil); !stderrors.As(err, &encodeErr) || stored || len(*unframedCmds) != 0 {
		t.Fatalf("an unframeable key = (%v, %v) after %d proposals, want an EncodeRequestError and none", stored, err, len(*unframedCmds))
	}
}

// The service boundary for CompareAndSwap, on both implementations that carry
// it.
//
// KVService and MVCCKVService hold identical copies of this method, and every
// step between them and the state machine was unverified: which command is
// proposed, how ResultSwapped and ResultNotSwapped are read, whether an
// encoded application error in result.Data is surfaced or swallowed, and how a
// proposal failure is translated. Engine and protocol tests cover the ends;
// nothing covered the join (go-qrdb#56).
//
// Both are driven through one table because the requirement is that they agree
// — two copies of a method is how the two drift apart.
type swapService interface {
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
}

func swapServices(host Host) map[string]swapService {
	return map[string]swapService{
		"KVService":     NewKVService(host, 1).(swapService),
		"MVCCKVService": NewMVCCKVService(host, 1).(swapService),
	}
}

func TestServices_CompareAndSwap(t *testing.T) {
	ctx := context.Background()

	t.Run("proposes the encoded swap and reports it swapped", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				var proposed []byte
				host := &mockHost{
					syncProposeFn: func(_ context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
						proposed = append([]byte(nil), cmd...)
						if shardID != 1 {
							t.Errorf("proposed to shard %d, want 1", shardID)
						}
						return sm.Result{Value: protocol.ResultSwapped}, nil
					},
				}

				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
				if err != nil || !swapped {
					t.Fatalf("CompareAndSwap = (%v, %v), want (true, nil)", swapped, err)
				}

				// The command must be the guarded swap carrying both operands,
				// not a plain put: a put would apply unconditionally and the
				// guard would be gone with nothing reporting its absence.
				if len(proposed) == 0 {
					t.Fatal("nothing was proposed")
				}
				if proposed[0] != protocol.OpCompareAndSwap {
					t.Fatalf("proposed opcode %d, want OpCompareAndSwap (%d)",
						proposed[0], protocol.OpCompareAndSwap)
				}
				key, expected, next, derr := protocol.DecodeCompareAndSwap(proposed[1:])
				if derr != nil {
					t.Fatalf("the proposed command does not decode: %v", derr)
				}
				if string(key) != "k" || !bytes.Equal(expected, []byte("old")) || !bytes.Equal(next, []byte("new")) {
					t.Errorf("decoded (%q, %q, %q), want (%q, %q, %q)",
						key, expected, next, "k", "old", "new")
				}
			})
		}
	})

	t.Run("reports a refused swap without an error", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				host := &mockHost{
					syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
						return sm.Result{Value: protocol.ResultNotSwapped}, nil
					},
				}

				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, "k", []byte("stale"), []byte("new"))
				// A refused guard is an ANSWER. Reporting it as an error would
				// make every contended swap look like a fault, and the quota
				// wrapper above reads the two differently.
				if err != nil {
					t.Fatalf("a refused swap returned an error: %v", err)
				}
				if swapped {
					t.Error("a refused swap reported success")
				}
			})
		}
	})

	t.Run("does not read an unrelated result as swapped", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				host := &mockHost{
					syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
						// A state machine that applied something else entirely.
						return sm.Result{Value: 999}, nil
					},
				}

				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if swapped {
					t.Error("a result that is not ResultSwapped was reported as a completed swap")
				}
			})
		}
	})

	t.Run("surfaces an encoded application error", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				host := &mockHost{
					syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
						// The state machine encodes an application error in
						// Data rather than failing the apply, which is what
						// keeps Raft advancing. Swallowing it here would report
						// a swap that never happened as merely "not swapped".
						return sm.Result{
							Value: protocol.ResultSwapped,
							Data:  protocol.EncodeCapabilityError("subsystem not configured"),
						}, nil
					},
				}

				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
				if err == nil {
					t.Fatal("an encoded application error was swallowed")
				}
				var notConfigured *CapabilityUnsupportedError
				if !stderrors.As(err, &notConfigured) {
					t.Fatalf("error is %T (%v), want *CapabilityUnsupportedError", err, err)
				}
				if swapped {
					t.Error("an application error reported a completed swap")
				}
			})
		}
	})

	t.Run("translates a NotLeader proposal failure", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				host := &mockHost{
					syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
						return sm.Result{}, &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}
					},
				}

				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
				if err == nil {
					t.Fatal("a proposal failure was reported as a completed call")
				}
				var notLeader *NotLeaderError
				if !stderrors.As(err, &notLeader) {
					t.Fatalf("error is %T (%v), want *NotLeaderError — a caller that "+
						"cannot see the leader cannot retry against it", err, err)
				}
				if swapped {
					t.Error("a failed proposal reported a completed swap")
				}
			})
		}
	})

	t.Run("wraps a generic proposal failure", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				boom := stderrors.New("consensus unavailable")
				host := &mockHost{
					syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
						return sm.Result{}, boom
					},
				}

				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, "k", []byte("old"), []byte("new"))
				if err == nil {
					t.Fatal("a proposal failure was reported as a completed call")
				}
				if !stderrors.Is(err, boom) {
					t.Errorf("error %v does not wrap the underlying failure", err)
				}
				if swapped {
					t.Error("a failed proposal reported a completed swap")
				}
			})
		}
	})

	t.Run("refuses a key the length field cannot describe", func(t *testing.T) {
		for name := range swapServices(&mockHost{}) {
			t.Run(name, func(t *testing.T) {
				proposed := false
				host := &mockHost{
					syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
						proposed = true
						return sm.Result{Value: protocol.ResultSwapped}, nil
					},
				}

				// The key length field is two bytes; this key cannot be framed.
				oversized := string(make([]byte, 65536))
				swapped, err := swapServices(host)[name].CompareAndSwap(ctx, oversized, []byte("old"), []byte("new"))

				if err == nil {
					t.Fatal("an unframeable key was accepted")
				}
				var encodeErr *EncodeRequestError
				if !stderrors.As(err, &encodeErr) {
					t.Fatalf("error is %T (%v), want *EncodeRequestError", err, err)
				}
				if swapped {
					t.Error("a rejected encode reported a completed swap")
				}
				if proposed {
					t.Error("a command that could not be encoded reached consensus")
				}
			})
		}
	})
}

// ListAll is the unfiltered peer of List, and the ONE property worth testing
// on each engine is that the two disagree in exactly one way: ListAll returns
// the internal keys the discovery guard removes from List, and returns
// nothing else that List does not.
//
// It is tested per engine rather than once, because each implements List
// separately -- a prefix query, a range scan, and a backend passthrough -- and
// an engine whose ListAll accidentally filtered would make a database drop a
// silent no-op on that deployment shape alone (go-qrdb#412).

// tsKey is an internal key the guard removes: it begins with a reserved
// prefix, and that prefix is not one whose owner enumerates its own records,
// so nothing waives the filter for it.
const tsKey = timeseries.KeyPrefixPoints + "acme/reports/cpu:0001"

// userKey is an ordinary key the guard admits.
const userKey = "acme/reports/greeting"

// TestKVService_ListAll_ReturnsWhatListFilters covers the Raft-backed engine.
func TestKVService_ListAll_ReturnsWhatListFilters(t *testing.T) {
	ctx := context.Background()
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return []string{tsKey, userKey}, nil
		},
	}
	svc := NewKVService(host, 1)

	filtered, err := svc.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{userKey}, filtered,
		"List is the user-facing enumeration and must hide the internal key")

	all, err := svc.ListAll(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{tsKey, userKey}, all,
		"ListAll must return the internal key a teardown has to delete")
}

// TestKVService_ListAll_PropagatesAReadFailure is the error path: a
// reclamation must fail loudly rather than read an empty list as "nothing to
// do".
func TestKVService_ListAll_PropagatesAReadFailure(t *testing.T) {
	boom := stderrors.New("read failed")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, boom
		},
	}

	_, err := NewKVService(host, 1).ListAll(context.Background(), "")
	require.Error(t, err)
}

// TestKVService_ListAll_RefusesAnUnexpectedResult covers the type guard, which
// must not degrade to an empty list for the same reason.
func TestKVService_ListAll_RefusesAnUnexpectedResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return 42, nil
		},
	}

	_, err := NewKVService(host, 1).ListAll(context.Background(), "")
	var want *ReadError
	require.ErrorAs(t, err, &want)
}

// TestKVService_ListAll_NilResultIsEmpty pins the third branch: a shard with
// nothing under the prefix is success with no keys, which is what lets a
// re-issued drop finish an interrupted one.
func TestKVService_ListAll_NilResultIsEmpty(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, nil
		},
	}

	keys, err := NewKVService(host, 1).ListAll(context.Background(), "")
	require.NoError(t, err)
	assert.Empty(t, keys)
}

// TestMVCCKVService_ListAll_ReturnsWhatListFilters covers the MVCC engine,
// which reaches the same answer through a range scan rather than a prefix
// query.
func TestMVCCKVService_ListAll_ReturnsWhatListFilters(t *testing.T) {
	ctx := context.Background()
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return &MVCCRangeResult{KeyValues: []*KeyValue{
				{Key: []byte(tsKey)},
				{Key: []byte(userKey)},
			}}, nil
		},
	}
	svc := NewMVCCKVService(host, 1)

	filtered, err := svc.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{userKey}, filtered)

	all, err := svc.ListAll(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{tsKey, userKey}, all)
}

// TestMVCCKVService_ListAll_ScopesToThePrefix pins that dropping the filter
// does not also drop the scope: the range handed to the engine must still be
// bounded by the requested prefix.
func TestMVCCKVService_ListAll_ScopesToThePrefix(t *testing.T) {
	var gotStart, gotEnd []byte
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			q, ok := query.(MVCCRangeQuery)
			if !ok {
				t.Fatalf("query = %T, want MVCCRangeQuery", query)
			}
			gotStart, gotEnd = q.Start, q.End
			return &MVCCRangeResult{}, nil
		},
	}

	_, err := NewMVCCKVService(host, 1).ListAll(context.Background(), "ts:acme/")
	require.NoError(t, err)
	assert.Equal(t, "ts:acme/", string(gotStart))
	assert.Equal(t, "ts:acme0", string(gotEnd), "the range must end at the prefix successor")
}

// TestMVCCKVService_ListAll_PropagatesAReadFailure is the error path.
func TestMVCCKVService_ListAll_PropagatesAReadFailure(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, stderrors.New("read failed")
		},
	}

	_, err := NewMVCCKVService(host, 1).ListAll(context.Background(), "")
	require.Error(t, err)
}

// TestMVCCKVService_ListAll_RefusesAnUnexpectedResult covers the type guard.
func TestMVCCKVService_ListAll_RefusesAnUnexpectedResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not a range result", nil
		},
	}

	_, err := NewMVCCKVService(host, 1).ListAll(context.Background(), "")
	var want *ReadError
	require.ErrorAs(t, err, &want)
}

// TestBackendKVService_ListAll_ReturnsWhatListFilters covers the direct
// storage-backend engine, the one a dedicated-store database is served from.
func TestBackendKVService_ListAll_ReturnsWhatListFilters(t *testing.T) {
	ctx := context.Background()
	svc, cleanup := newBackendKVService(t)
	defer cleanup()

	require.NoError(t, svc.Put(ctx, tsKey, []byte("v")))
	require.NoError(t, svc.Put(ctx, userKey, []byte("v")))

	filtered, err := svc.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{userKey}, filtered)

	// Sorted, unlike the two engines above, which return the order the state
	// machine gave them. BackendKVService.List already sorts; ListAll matches
	// it so the two differ only in the filter.
	all, err := svc.ListAll(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{userKey, tsKey}, all)
}

// TestBackendKVService_ListAll_ScopesToThePrefix is the peer of the MVCC
// scoping test.
func TestBackendKVService_ListAll_ScopesToThePrefix(t *testing.T) {
	ctx := context.Background()
	svc, cleanup := newBackendKVService(t)
	defer cleanup()

	require.NoError(t, svc.Put(ctx, tsKey, []byte("v")))
	require.NoError(t, svc.Put(ctx, timeseries.KeyPrefixPoints+"other/db/cpu:1", []byte("v")))

	all, err := svc.ListAll(ctx, timeseries.KeyPrefixPoints+"acme/")
	require.NoError(t, err)
	assert.Equal(t, []string{tsKey}, all)
}
