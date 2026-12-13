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

package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// engineHost proposes every command to a real MVCC engine as the next
// applied entry. Its cluster features are active unless inactive is set or
// off names them.
type engineHost struct {
	service.Host
	eng       *engine.MVCCEngine
	index     uint64
	inactive  bool
	off       map[feature.Feature]bool
	proposals int
}

func (h *engineHost) SyncPropose(ctx context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.proposals++
	h.index++
	results := make([]sm.Result, 1)
	if err := h.eng.Update(ctx, []sm.Entry{{Index: h.index, Cmd: cmd}}, results); err != nil {
		return sm.Result{}, err
	}
	return results[0], nil
}

func (h *engineHost) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, _ writemode.Mode) (sm.Result, error) {
	return h.SyncPropose(ctx, shardID, cmd)
}

func (h *engineHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return !h.inactive && !h.off[f]
}

func newEngineTxn(t *testing.T) (service.TransactionServicer, *engineHost) {
	t.Helper()
	stg := memory.NewStorage()
	eng, err := engine.NewMVCCEngine(stg, engine.WithMVCCLessor(lease.NewLessor()))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	t.Cleanup(func() {
		_ = eng.Close(context.Background())
		_ = stg.Close()
	})
	host := &engineHost{eng: eng}
	return service.NewTransactionService(host, 1), host
}

func put(key, value string) service.Op {
	return service.Op{Type: service.OpPut, Key: []byte(key), Value: []byte(value)}
}

func mustTxn(t *testing.T, svc service.TransactionServicer, compares []service.Compare, success, failure []service.Op) *service.TransactionResponse {
	t.Helper()
	resp, err := svc.Execute(context.Background(), compares, success, failure)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return resp
}

func keysOf(kvs []*service.KeyValue) []string {
	out := make([]string, len(kvs))
	for i, kv := range kvs {
		out[i] = string(kv.Key)
	}
	return out
}

func TestTransaction_RangedGet(t *testing.T) {
	svc, _ := newEngineTxn(t)
	seed := mustTxn(t, svc, nil, []service.Op{put("a", "1"), put("b", "2"), put("c", "3")}, nil)

	resp := mustTxn(t, svc, nil, []service.Op{
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("c")},
		put("b", "2b"),
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("z")},
	}, nil)
	first, last := resp.Responses[0], resp.Responses[2]
	if got := keysOf(first.Kvs); first.Count != 2 || len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("ranged get [a, c) = %v (count %d), want a and b", got, first.Count)
	}
	if string(first.Kvs[1].Value) != "2" || string(last.Kvs[1].Value) != "2b" || last.Count != 3 {
		t.Fatalf("reads = %+v / %+v, want the later read to see the branch's put", first, last)
	}
	if resp.Revision != seed.Revision+1 {
		t.Fatalf("revision = %d, want %d", resp.Revision, seed.Revision+1)
	}
}

func TestTransaction_DeleteRange(t *testing.T) {
	svc, _ := newEngineTxn(t)
	seed := mustTxn(t, svc, nil, []service.Op{put("k1", "1"), put("k2", "2"), put("k3", "3"), put("l", "4")}, nil)

	resp := mustTxn(t, svc, nil, []service.Op{
		{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("l"), PrevKV: true},
		{Type: service.OpDelete, Key: []byte("absent")},
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("z")},
	}, nil)
	del := resp.Responses[0]
	if got := keysOf(del.PrevKvs); del.Deleted != 3 || len(got) != 3 || got[0] != "k1" || got[2] != "k3" {
		t.Fatalf("delete-range = deleted %d prev %v, want k1..k3", del.Deleted, got)
	}
	if resp.Responses[1].Deleted != 0 {
		t.Fatalf("absent delete deleted %d, want 0", resp.Responses[1].Deleted)
	}
	if got := keysOf(resp.Responses[2].Kvs); len(got) != 1 || got[0] != "l" {
		t.Fatalf("keys after the delete-range = %v, want only l", got)
	}
	if resp.Revision != seed.Revision+1 {
		t.Fatalf("revision = %d, want one revision %d", resp.Revision, seed.Revision+1)
	}
}

func TestTransaction_PutWithLease(t *testing.T) {
	svc, host := newEngineTxn(t)
	grant, err := host.SyncPropose(context.Background(), 1, mustBytes(t)(protocol.EncodeLeaseGrant(60)))
	if err != nil {
		t.Fatalf("lease grant: %v", err)
	}
	leaseID := int64(grant.Value)

	resp := mustTxn(t, svc, nil, []service.Op{
		{Type: service.OpPut, Key: []byte("lk"), Value: []byte("v"), LeaseID: leaseID, PrevKV: true},
	}, nil)
	if len(resp.Responses[0].PrevKvs) != 0 {
		t.Fatalf("first put prev = %v, want none", resp.Responses[0].PrevKvs)
	}
	leased := []service.Compare{{Key: []byte("lk"), Target: service.CompareLease, Result: service.CompareEqual, Lease: leaseID}}
	resp = mustTxn(t, svc, leased, []service.Op{
		{Type: service.OpPut, Key: []byte("lk"), Value: []byte("v2"), PrevKV: true},
		{Type: service.OpGet, Key: []byte("lk")},
	}, nil)
	if !resp.Succeeded {
		t.Fatal("lease compare on the leased key failed")
	}
	if prev := resp.Responses[0].PrevKvs; len(prev) != 1 || prev[0].LeaseID != leaseID || string(prev[0].Value) != "v" {
		t.Fatalf("prev = %+v, want v under lease %d", prev, leaseID)
	}
	if got := resp.Responses[1].Kvs; len(got) != 1 || got[0].LeaseID != 0 {
		t.Fatalf("after a put without a lease = %+v, want lease 0", got)
	}
	resp = mustTxn(t, svc, leased, nil, nil)
	if resp.Succeeded {
		t.Fatal("lease compare held after the lease was dropped")
	}
}

func TestTransaction_CompareRangeEnd(t *testing.T) {
	svc, _ := newEngineTxn(t)
	mustTxn(t, svc, nil, []service.Op{put("p/1", "x"), put("p/2", "x"), put("q", "y")}, nil)

	allX := []service.Compare{{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: service.CompareValue, Result: service.CompareEqual, Value: []byte("x")}}
	if resp := mustTxn(t, svc, allX, nil, nil); !resp.Succeeded {
		t.Fatal("every key in p/ holds x, compare failed")
	}
	mustTxn(t, svc, nil, []service.Op{put("p/3", "z")}, nil)
	if resp := mustTxn(t, svc, allX, nil, nil); resp.Succeeded {
		t.Fatal("p/3 holds z, compare over the range held")
	}
	// An empty range compares as one absent key: version 0.
	empty := []service.Compare{{Key: []byte("r/"), RangeEnd: []byte("r0"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 0}}
	if resp := mustTxn(t, svc, empty, nil, nil); !resp.Succeeded {
		t.Fatal("an empty range did not compare as an absent key")
	}
}

func TestTransaction_Nested(t *testing.T) {
	svc, host := newEngineTxn(t)
	seed := mustTxn(t, svc, nil, []service.Op{put("a", "1")}, nil)

	nested := service.Op{Type: service.OpTxn, Txn: &service.TxnOp{
		// Decided before the outer branch's put of b: b is absent.
		Compares: []service.Compare{{Key: []byte("b"), Target: service.CompareVersion, Result: service.CompareEqual, Version: 0}},
		Success:  []service.Op{put("c", "3"), {Type: service.OpGet, Key: []byte("b")}},
		Failure:  []service.Op{put("never", "x")},
	}}
	resp := mustTxn(t, svc, nil, []service.Op{put("b", "2"), nested}, nil)
	inner := resp.Responses[1].Txn
	if inner == nil || !inner.Succeeded || len(inner.Responses) != 2 {
		t.Fatalf("nested = %+v, want its success branch", inner)
	}
	if got := inner.Responses[1].Kvs; len(got) != 1 || string(got[0].Value) != "2" || got[0].ModRevision != resp.Revision {
		t.Fatalf("nested read = %+v, want b=2 at revision %d", got, resp.Revision)
	}
	if resp.Revision != seed.Revision+1 || inner.Revision != resp.Revision {
		t.Fatalf("revisions = %d / %d, want both %d", resp.Revision, inner.Revision, seed.Revision+1)
	}

	// With the cluster gate inactive the nested op is refused unproposed.
	host.inactive = true
	before := host.proposals
	_, err := svc.Execute(context.Background(), nil, []service.Op{nested}, nil)
	var notActive *feature.NotActiveError
	if !errors.As(err, &notActive) || host.proposals != before {
		t.Fatalf("gate off: err = %v, %d proposals; want NotActiveError and none", err, host.proposals-before)
	}
}

func mustBytes(t *testing.T) func([]byte, error) []byte {
	return func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		return b
	}
}
