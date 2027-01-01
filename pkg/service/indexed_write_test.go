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

package service

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

const (
	indexedKey   = "user:1"
	indexedLease = int64(7)
)

var (
	indexedValue = []byte(`{"email":"a"}`)
	indexedNext  = []byte(`{"email":"b"}`)
)

// recordEveryProposal returns a mockHost that keeps each proposed command,
// whichever path proposes it, in *proposed.
func recordEveryProposal(proposed *[][]byte) *mockHost {
	record := func(cmd []byte) (sm.Result, error) {
		*proposed = append(*proposed, slices.Clone(cmd))
		return sm.Result{Value: 1, Data: []byte{1}}, nil
	}
	return &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) { return record(cmd) },
		proposeWithModeFn: func(_ context.Context, _ uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
			return record(cmd)
		},
	}
}

// indexedInner returns the command the indexed form cmd holds, and fails the
// test when cmd is no indexed form.
func indexedInner(t *testing.T, cmd []byte) []byte {
	t.Helper()
	if len(cmd) == 0 || cmd[0] != protocol.OpIndexedWrite {
		t.Fatalf("proposed %x, want an indexed write (opcode %d)", cmd, protocol.OpIndexedWrite)
	}
	inner, err := protocol.DecodeIndexedWrite(cmd[1:])
	if err != nil {
		t.Fatalf("decode the indexed write: %v", err)
	}
	return inner
}

// serviceWrite is one write of a service and the plain command it encodes.
type serviceWrite struct {
	name  string
	plain func() ([]byte, error)
	run   func(ctx context.Context, host Host) error
}

func rawKV(host Host) KVServicer { return NewKVService(host, 1) }

func rawMVCC(host Host) MVCCKVServicer { return NewMVCCKVService(host, 1, WithoutRevisionHistory()) }

// indexedWrites are the writes the services propose in the indexed form.
func indexedWrites() []serviceWrite {
	mvccPut := func(lease int64) func() ([]byte, error) {
		return func() ([]byte, error) { return protocol.EncodeMVCCPut([]byte(indexedKey), indexedValue, lease) }
	}
	mvccDelete := func() ([]byte, error) { return protocol.EncodeMVCCDelete([]byte(indexedKey)) }
	kvPut := func() ([]byte, error) { return kv.EncodePut([]byte(indexedKey), indexedValue) }
	swap := func() ([]byte, error) {
		return protocol.EncodeCompareAndSwap([]byte(indexedKey), indexedValue, indexedNext)
	}
	return []serviceWrite{
		{"mvcc Put", mvccPut(0), func(ctx context.Context, h Host) error {
			return rawMVCC(h).Put(ctx, indexedKey, indexedValue)
		}},
		{"mvcc PutWithMode", mvccPut(0), func(ctx context.Context, h Host) error {
			return rawMVCC(h).PutWithMode(ctx, indexedKey, indexedValue, writemode.Sync)
		}},
		{"mvcc PutIfAbsent", func() ([]byte, error) {
			return protocol.EncodeMVCCPutIfAbsent([]byte(indexedKey), indexedValue, 0)
		}, func(ctx context.Context, h Host) error {
			_, err := rawMVCC(h).PutIfAbsent(ctx, indexedKey, indexedValue)
			return err
		}},
		{"mvcc Delete", mvccDelete, func(ctx context.Context, h Host) error {
			return rawMVCC(h).Delete(ctx, indexedKey)
		}},
		{"mvcc DeleteWithMode", mvccDelete, func(ctx context.Context, h Host) error {
			return rawMVCC(h).DeleteWithMode(ctx, indexedKey, writemode.Sync)
		}},
		{"mvcc PutWithLease", mvccPut(indexedLease), func(ctx context.Context, h Host) error {
			_, err := rawMVCC(h).PutWithLease(ctx, indexedKey, indexedValue, indexedLease)
			return err
		}},
		{"mvcc PutWithLeaseAndMode", mvccPut(indexedLease), func(ctx context.Context, h Host) error {
			_, err := rawMVCC(h).PutWithLeaseAndMode(ctx, indexedKey, indexedValue, indexedLease, writemode.Sync)
			return err
		}},
		{"mvcc CompareAndSwap", swap, func(ctx context.Context, h Host) error {
			_, err := rawMVCC(h).CompareAndSwap(ctx, indexedKey, indexedValue, indexedNext)
			return err
		}},
		{"kv Put", kvPut, func(ctx context.Context, h Host) error {
			return rawKV(h).Put(ctx, indexedKey, indexedValue)
		}},
		{"kv PutWithMode", kvPut, func(ctx context.Context, h Host) error {
			return rawKV(h).PutWithMode(ctx, indexedKey, indexedValue, writemode.Sync)
		}},
		{"kv CompareAndSwap", swap, func(ctx context.Context, h Host) error {
			_, err := rawKV(h).CompareAndSwap(ctx, indexedKey, indexedValue, indexedNext)
			return err
		}},
	}
}

// proposeOne runs w over the host build returns and answers the one command it
// proposed and the plain command of the write.
func proposeOne(ctx context.Context, t *testing.T, w serviceWrite, build func(*mockHost) Host) (got, plain []byte) {
	t.Helper()
	plain, err := w.plain()
	if err != nil {
		t.Fatalf("encode the plain command: %v", err)
	}
	var proposed [][]byte
	if err := w.run(ctx, build(recordEveryProposal(&proposed))); err != nil {
		t.Fatalf("%s: %v", w.name, err)
	}
	if len(proposed) != 1 {
		t.Fatalf("%s proposed %d commands, want 1", w.name, len(proposed))
	}
	return proposed[0], plain
}

func gatedBy(on ...feature.Feature) func(*mockHost) Host {
	return func(h *mockHost) Host {
		active := make(map[feature.Feature]bool, len(on))
		for _, f := range on {
			active[f] = true
		}
		return &gatedMockHost{mockHost: h, on: active}
	}
}

func ungated(h *mockHost) Host { return h }

// TestIndexedWrites_FollowTheGate: each write of one key proposes its plain
// command until indexed-writes is active for the group, and the indexed form
// of the same command from then on; a host without gates gets the form at once.
func TestIndexedWrites_FollowTheGate(t *testing.T) {
	everyOther := slices.DeleteFunc(featuregate.Supported(), func(f feature.Feature) bool {
		return f == featuregate.IndexedWrites || f == "upgrade-probe"
	})
	for _, w := range indexedWrites() {
		t.Run(w.name, func(t *testing.T) {
			for _, c := range []struct {
				name string
				host func(*mockHost) Host
				form bool
			}{
				{"before the feature is active", gatedBy(everyOther...), false},
				{"after the feature is active", gatedBy(featuregate.IndexedWrites), true},
				{"a host without gates", ungated, true},
			} {
				got, want := proposeOne(context.Background(), t, w, c.host)
				if c.form {
					var err error
					if want, err = protocol.EncodeIndexedWrite(want); err != nil {
						t.Fatalf("encode the form: %v", err)
					}
				}
				if !bytes.Equal(got, want) {
					t.Errorf("%s: proposed %q, want %q", c.name, got, want)
				}
			}
		})
	}
}

// TestIndexedWrites_GuardGoesAroundTheForm: a write under a guard proposes
// the guard with the indexed form inside it, and the plain command inside it
// while the feature is not active.
func TestIndexedWrites_GuardGoesAroundTheForm(t *testing.T) {
	guard, err := NewWriteGuard(Compare{Key: []byte("fence"), Target: CompareVersion, Result: CompareEqual, Version: 0})
	if err != nil {
		t.Fatalf("NewWriteGuard: %v", err)
	}
	ctx := WithWriteGuard(context.Background(), guard)
	for _, w := range indexedWrites() {
		t.Run(w.name, func(t *testing.T) {
			for _, c := range []struct {
				name string
				host func(*mockHost) Host
				form bool
			}{
				{"both features active", gatedBy(featuregate.GuardedWrites, featuregate.IndexedWrites), true},
				{"guarded writes only", gatedBy(featuregate.GuardedWrites), false},
				{"a host without gates", ungated, true},
			} {
				got, want := proposeOne(ctx, t, w, c.host)
				if got[0] != protocol.OpGuarded {
					t.Fatalf("%s: outer opcode = %d, want the guard (%d)", c.name, got[0], protocol.OpGuarded)
				}
				compares, inner, err := protocol.DecodeGuarded(got[1:])
				if err != nil {
					t.Fatalf("%s: decode the guard: %v", c.name, err)
				}
				if len(compares) != 1 {
					t.Fatalf("%s: the guard holds %d compares, want 1", c.name, len(compares))
				}
				if c.form {
					if want, err = protocol.EncodeIndexedWrite(want); err != nil {
						t.Fatalf("encode the form: %v", err)
					}
				}
				if !bytes.Equal(inner, want) {
					t.Errorf("%s: guarded command %q, want %q", c.name, inner, want)
				}
			}
		})
	}
}

// TestIndexedWrites_OtherWritesStayPlain: the writes the form does not accept
// propose their own command, with the feature active and on a host without
// gates.
func TestIndexedWrites_OtherWritesStayPlain(t *testing.T) {
	put := []Op{{Type: OpPut, Key: []byte(indexedKey), Value: indexedValue}}
	for _, w := range []struct {
		name string
		op   byte
		run  func(ctx context.Context, h Host) error
	}{
		{"kv Delete", kv.OpDelete, func(ctx context.Context, h Host) error { return rawKV(h).Delete(ctx, indexedKey) }},
		{"kv DeleteWithMode", kv.OpDelete, func(ctx context.Context, h Host) error {
			return rawKV(h).DeleteWithMode(ctx, indexedKey, writemode.Sync)
		}},
		{"kv PutIfAbsent", kv.OpPutIfAbsent, func(ctx context.Context, h Host) error {
			_, err := rawKV(h).PutIfAbsent(ctx, indexedKey, indexedValue)
			return err
		}},
		{"kv CompareAndDelete", protocol.OpCompareAndDelete, func(ctx context.Context, h Host) error {
			_, err := rawKV(h).CompareAndDelete(ctx, indexedKey, indexedValue)
			return err
		}},
		{"mvcc CompareAndDelete", protocol.OpCompareAndDelete, func(ctx context.Context, h Host) error {
			_, err := rawMVCC(h).CompareAndDelete(ctx, indexedKey, indexedValue)
			return err
		}},
		{"kv DeleteRange", protocol.OpDeleteRange, func(ctx context.Context, h Host) error {
			return NewKVService(h, 1).(*KVService).DeleteRange(ctx, []byte("user:"), []byte("user;"))
		}},
		{"batch", protocol.OpBatch, func(ctx context.Context, h Host) error {
			_, err := NewBatchService(h, 1).Execute(ctx, put)
			return err
		}},
		{"transaction", protocol.OpTransaction, func(ctx context.Context, h Host) error {
			_, err := NewTransactionService(h, 1).Execute(ctx, nil, put, nil)
			return err
		}},
	} {
		t.Run(w.name, func(t *testing.T) {
			for name, host := range map[string]func(*mockHost) Host{
				"gated": gatedBy(featuregate.IndexedWrites, featuregate.RangeDelete), "ungated": ungated,
			} {
				var proposed [][]byte
				if err := w.run(context.Background(), host(recordEveryProposal(&proposed))); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if len(proposed) != 1 || proposed[0][0] != w.op {
					t.Errorf("%s: proposed %q, want one command with opcode %d", name, proposed, w.op)
				}
			}
		})
	}
}
