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

//go:build qrdb_etcd && !integration

package etcd

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// countingHost counts the commands proposed to the local backend.
type countingHost struct {
	*backend.LocalBackend
	proposals atomic.Int64
}

func (h *countingHost) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	h.proposals.Add(1)
	return h.LocalBackend.SyncPropose(ctx, shardID, cmd)
}

func (h *countingHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	h.proposals.Add(1)
	return h.LocalBackend.ProposeWithMode(ctx, shardID, cmd, mode)
}

// viewPrefix is the prefix the accepting store's view keeps its client keys
// under, as a namespaced database does.
const viewPrefix = "p/"

// acceptingMVCC is a view whose store accepts a client key beginning with
// 0x00, as a namespaced database does: it reports so before any proposal.
type acceptingMVCC struct {
	service.MVCCKVServicer
}

func (acceptingMVCC) ReservesZeroNamespace() bool { return false }
func (acceptingMVCC) KeepsRevisionHistory() bool  { return true }

// prefixedTxn stores every key of a transaction under viewPrefix and answers
// them without it. reject, when set, refuses the next transaction as the
// state machine refuses an invalid command, proposing nothing.
type prefixedTxn struct {
	service.TransactionServicer
	reject atomic.Bool
}

func withViewPrefix(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(viewPrefix), b...)
}

func (p *prefixedTxn) Execute(ctx context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	if p.reject.CompareAndSwap(true, false) {
		return nil, &service.CommandRejectedError{Message: "statemachine: invalid command"}
	}
	cs := make([]service.Compare, len(compares))
	for i, c := range compares {
		c.Key, c.RangeEnd = withViewPrefix(c.Key), withViewPrefix(c.RangeEnd)
		cs[i] = c
	}
	prefixOps := func(in []service.Op) []service.Op {
		out := make([]service.Op, len(in))
		for i, op := range in {
			op.Key, op.RangeEnd = withViewPrefix(op.Key), withViewPrefix(op.RangeEnd)
			out[i] = op
		}
		return out
	}
	resp, err := p.TransactionServicer.Execute(ctx, cs, prefixOps(success), prefixOps(failure))
	if err != nil {
		return nil, err
	}
	for _, r := range resp.Responses {
		for _, kv := range r.Kvs {
			kv.Key = bytes.TrimPrefix(kv.Key, []byte(viewPrefix))
		}
	}
	return resp, nil
}

// newAcceptingTxnStack is newTxnStack over a view that accepts 0x00 keys.
func newAcceptingTxnStack(t *testing.T) (*txnStack, *prefixedTxn) {
	t.Helper()
	s := newTxnStack(t)
	tx := &prefixedTxn{TransactionServicer: s.kv.txSvc}
	s.kv.mvccSvc = acceptingMVCC{MVCCKVServicer: s.kv.mvccSvc}
	s.kv.txSvc = tx
	return s, tx
}

// floorStores are the two kinds of store: one that keeps the 0x00 namespace
// and one that accepts a client key there, with the keys each holds.
func floorStores(t *testing.T) []struct {
	name string
	s    *txnStack
	keys []string
} {
	t.Helper()
	reserved := newTxnStack(t)
	seedBoundsKeys(t, reserved)
	accepting, _ := newAcceptingTxnStack(t)
	// The view's prefix leaves no room for the longest key a client can
	// write; every other key of boundsKeys is there.
	keys := append([]string{string([]byte{0, 'k'})}, boundsKeys[:len(boundsKeys)-1]...)
	for _, k := range keys {
		accepting.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{putOp(k, "v")}})
	}
	return []struct {
		name string
		s    *txnStack
		keys []string
	}{
		{"0x00 reserved", reserved, boundsKeys},
		{"0x00 accepted", accepting, keys},
	}
}

// TestKeyFloor_AllKeysTxnProposesOnce: an all-keys Txn (compare, range and
// delete) and an all-keys DeleteRange each propose exactly once and cover
// every key a client wrote, on a store that keeps the 0x00 namespace and on
// one that accepts keys there.
func TestKeyFloor_AllKeysTxnProposesOnce(t *testing.T) {
	ctx := context.Background()
	for _, st := range floorStores(t) {
		t.Run(st.name, func(t *testing.T) {
			s := st.s
			before := s.host.proposals.Load()
			resp := s.txn(t, &pb.TxnRequest{
				Compare: []*pb.Compare{{
					Key: []byte{0}, RangeEnd: []byte{0}, Target: pb.Compare_CREATE,
					Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_CreateRevision{CreateRevision: 0},
				}},
				Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, KeysOnly: true})},
			})
			if n := s.host.proposals.Load() - before; n != 1 {
				t.Fatalf("all-keys Txn proposed %d times, want 1", n)
			}
			if !resp.Succeeded {
				t.Fatal("all-keys create > 0 compare failed")
			}
			if got := keysOf(resp.Responses[0].GetResponseRange()); !sameKeys(got, st.keys) {
				t.Fatalf("all-keys range = %q, want %q", got, st.keys)
			}

			before = s.host.proposals.Load()
			del, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte{0}, RangeEnd: []byte{0}})
			if err != nil {
				t.Fatalf("all-keys DeleteRange: %v", err)
			}
			if n := s.host.proposals.Load() - before; n != 1 {
				t.Fatalf("all-keys DeleteRange proposed %d times, want 1", n)
			}
			if del.Deleted != int64(len(st.keys)) {
				t.Fatalf("all-keys DeleteRange deleted %d, want %d", del.Deleted, len(st.keys))
			}
		})
	}
}

// TestKeyFloor_UnrelatedRejectionKeepsZeroNamespace: a transaction the store
// refuses as invalid for a reason of its own changes nothing the listener
// keeps; a later all-keys Txn still covers the keys that begin with 0x00.
func TestKeyFloor_UnrelatedRejectionKeepsZeroNamespace(t *testing.T) {
	s, tx := newAcceptingTxnStack(t)
	zero := string([]byte{0, 'k'})
	s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{putOp(zero, "v"), putOp("a", "v")}})

	tx.reject.Store(true)
	all := &pb.TxnRequest{Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}})}}
	if _, err := s.kv.Txn(context.Background(), all); err == nil {
		t.Fatal("refused Txn succeeded")
	}
	if !bytes.Equal(s.kv.keyFloor(), allKeysStart) {
		t.Fatalf("keyFloor after an unrelated refusal = %x, want %x", s.kv.keyFloor(), allKeysStart)
	}
	got := keysOf(s.txn(t, all).Responses[0].GetResponseRange())
	if want := []string{zero, "a"}; !sameKeys(got, want) {
		t.Fatalf("all-keys range after the refusal = %q, want %q", got, want)
	}
}

// TestKeyFloor_BelowFloorIsEmpty: on a store that keeps the 0x00 namespace,
// [0x00, 0x01) holds no key a client can write: Range reads 0 keys,
// DeleteRange deletes 0, and in a Txn a range reads 0 keys, a delete deletes
// 0 and a compare reads as one on an absent key (version 0 holds, a value
// compare fails), in one proposal.
func TestKeyFloor_BelowFloorIsEmpty(t *testing.T) {
	ctx := context.Background()
	s := newTxnStack(t)
	seedBoundsKeys(t, s)
	lo, hi := []byte{0}, []byte{1}

	rng, err := s.kv.Range(ctx, &pb.RangeRequest{Key: lo, RangeEnd: hi})
	if err != nil {
		t.Fatalf("Range: %v", err)
	}
	if rng.Count != 0 || len(rng.Kvs) != 0 {
		t.Fatalf("Range [0x00, 0x01) = %d keys (count %d), want 0", len(rng.Kvs), rng.Count)
	}
	del, err := s.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: lo, RangeEnd: hi, PrevKv: true})
	if err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if del.Deleted != 0 || len(del.PrevKvs) != 0 {
		t.Fatalf("DeleteRange [0x00, 0x01) deleted %d, want 0", del.Deleted)
	}

	before := s.host.proposals.Load()
	resp := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key: lo, RangeEnd: hi, Target: pb.Compare_VERSION,
			Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Version{Version: 0},
		}},
		Success: []*pb.RequestOp{
			rangeOp(&pb.RangeRequest{Key: lo, RangeEnd: hi}),
			deleteOp(&pb.DeleteRangeRequest{Key: lo, RangeEnd: hi}),
			putOp("ok", "1"),
		},
	})
	if n := s.host.proposals.Load() - before; n != 1 {
		t.Fatalf("Txn proposed %d times, want 1", n)
	}
	if !resp.Succeeded {
		t.Fatal("version = 0 over [0x00, 0x01) failed")
	}
	if r := resp.Responses[0].GetResponseRange(); r.Count != 0 || len(r.Kvs) != 0 {
		t.Fatalf("Txn range [0x00, 0x01) = %d keys, want 0", len(r.Kvs))
	}
	if d := resp.Responses[1].GetResponseDeleteRange(); d.Deleted != 0 {
		t.Fatalf("Txn delete [0x00, 0x01) deleted %d, want 0", d.Deleted)
	}
	if len(s.get(t, "ok").Kvs) != 1 {
		t.Fatal("success branch did not run")
	}

	before = s.host.proposals.Load()
	failed := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key: lo, RangeEnd: hi, Target: pb.Compare_VALUE,
			Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Value{Value: nil},
		}},
		Success: []*pb.RequestOp{putOp("wrong", "1")},
		Failure: []*pb.RequestOp{putOp("failed", "1"), rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("c")})},
	})
	if n := s.host.proposals.Load() - before; n != 1 {
		t.Fatalf("failing Txn proposed %d times, want 1", n)
	}
	if failed.Succeeded {
		t.Fatal("value compare over [0x00, 0x01) held")
	}
	if len(s.get(t, "failed").Kvs) != 1 || len(s.get(t, "wrong").Kvs) != 0 {
		t.Fatal("the failure branch did not run alone")
	}
	if got := keysOf(failed.Responses[1].GetResponseRange()); !sameKeys(got, []string{"a", "b"}) {
		t.Fatalf("failure range = %q, want [a b]", got)
	}
	for _, k := range boundsKeys {
		if len(s.get(t, k).Kvs) != 1 {
			t.Fatalf("key of %d bytes gone", len(k))
		}
	}
}

// TestKeyFloor_OpenEndsShareOneBound: every compare to the end of the
// keyspace shares the one allKeysEnd, never a copy of it, and a transaction
// whose compares expand past one Raft entry is refused with etcd's
// request-too-large status before anything is proposed.
func TestKeyFloor_OpenEndsShareOneBound(t *testing.T) {
	// maxTxnOps compares, the most a Txn may carry: each open end is one
	// longest client key, so they expand past one Raft entry.
	const n = maxTxnOps
	in := make([]*pb.Compare, n)
	for i := range in {
		in[i] = &pb.Compare{
			Key: []byte("k"), RangeEnd: []byte{0}, Target: pb.Compare_VERSION,
			Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_Version{Version: 0},
		}
	}
	out, _, err := txnCompares(in, clientKeysStart)
	if err != nil {
		t.Fatalf("txnCompares: %v", err)
	}
	for i, c := range out {
		if &c.RangeEnd[0] != &allKeysEnd[0] {
			t.Fatalf("compare %d has its own copy of the open end", i)
		}
	}

	s := newTxnStack(t)
	before := s.host.proposals.Load()
	_, err = s.kv.Txn(context.Background(), &pb.TxnRequest{Compare: in, Success: []*pb.RequestOp{putOp("a", "v")}})
	if !errors.Is(err, rpctypes.ErrGRPCRequestTooLarge) {
		t.Fatalf("Txn of %d open-ended compares: err = %v, want %v", n, err, rpctypes.ErrGRPCRequestTooLarge)
	}
	if p := s.host.proposals.Load() - before; p != 0 {
		t.Fatalf("over-limit Txn proposed %d times, want 0", p)
	}
}
