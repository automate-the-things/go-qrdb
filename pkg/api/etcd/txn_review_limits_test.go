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
	"context"
	"errors"
	"fmt"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestTxn_EtcdTxnInactiveFallsBack pins that a shaped Txn on a cluster which
// has not activated the extended transaction itself (the EtcdTxn gate, not
// only its read options) goes again unshaped instead of failing.
func TestTxn_EtcdTxnInactiveFallsBack(t *testing.T) {
	calls := 0
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		calls++
		if calls == 1 {
			return nil, &feature.NotActiveError{Feature: featuregate.EtcdTxn}
		}
		return &service.TransactionResponse{Succeeded: true, Revision: 2, Responses: []service.OpResponse{{}}}, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := s.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z"), CountOnly: true}),
	}})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if calls != 2 {
		t.Fatalf("Execute ran %d times, want 2 (shaped, then unshaped)", calls)
	}
}

// TestTxn_TooManyOpsRefused pins etcd's per-branch op limit, checked before
// anything is planned.
func TestTxn_TooManyOpsRefused(t *testing.T) {
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		t.Fatal("Execute ran for an oversized Txn")
		return nil, nil
	}}
	s := newTestKVServer(&mockMVCCKVServicer{}, tx)
	ops := make([]*pb.RequestOp, maxTxnOps+1)
	for i := range ops {
		ops[i] = putOp(fmt.Sprintf("k%03d", i), "v")
	}
	if _, err := s.Txn(context.Background(), &pb.TxnRequest{Success: ops}); !errors.Is(err, rpctypes.ErrGRPCTooManyOps) {
		t.Fatalf("Txn err = %v, want ErrGRPCTooManyOps", err)
	}
}

// TestRefuseDuplicateTxnKeys_MergedIntervals pins the interval check across
// overlapping, adjacent and open delete ranges.
func TestRefuseDuplicateTxnKeys_MergedIntervals(t *testing.T) {
	r := func(a, b string) [2][]byte {
		if b == "" {
			return [2][]byte{[]byte(a), nil}
		}
		return [2][]byte{[]byte(a), []byte(b)}
	}
	dels := [][2][]byte{r("m", "p"), r("c", "f"), r("e", "h"), r("x", "")}
	for key, dup := range map[string]bool{
		"b": false, "c": true, "g": true, "h": false, "n": true, "p": false, "w": false, "x": true, "zz": true,
	} {
		err := refuseDuplicateTxnKeys([][]byte{[]byte(key)}, dels)
		if got := errors.Is(err, rpctypes.ErrGRPCDuplicateKey); got != dup {
			t.Errorf("put %q: duplicate = %v, want %v", key, got, dup)
		}
	}
	if err := refuseDuplicateTxnKeys([][]byte{[]byte("a"), []byte("a")}, nil); !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
		t.Errorf("double put err = %v", err)
	}
}
