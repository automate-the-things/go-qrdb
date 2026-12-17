//go:build qrdb_etcd && !integration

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

package etcd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recordingTx records the one Execute call a Txn makes and answers it.
type recordingTx struct {
	service.TransactionServicer
	calls    int
	compares []service.Compare
	success  []service.Op
	failure  []service.Op
	resp     *service.TransactionResponse
	err      error
}

func (r *recordingTx) Execute(_ context.Context, compares []service.Compare, success, failure []service.Op) (*service.TransactionResponse, error) {
	r.calls++
	r.compares, r.success, r.failure = compares, success, failure
	markDeletedCounted(r.resp)
	return r.resp, r.err
}

// markDeletedCounted marks resp, nested responses included, as an etcd-txn
// entry's answer, which counts each delete's removed keys in Deleted, as the
// transaction service answers every etcd Txn.
func markDeletedCounted(resp *service.TransactionResponse) {
	if resp == nil {
		return
	}
	resp.DeletedCounted = true
	for _, r := range resp.Responses {
		markDeletedCounted(r.Txn)
	}
}

// noReadsMVCC fails the test on any read or write: a Txn goes to the
// transaction service as one entry and touches the MVCC service not at all.
func noReadsMVCC(t *testing.T) *mockMVCCKVServicer {
	t.Helper()
	fail := func(what string) { t.Errorf("Txn called the MVCC service's %s", what) }
	return &mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*service.KeyValue, error) {
			fail("GetRevision")
			return nil, errors.New("no")
		},
		putWithLeaseFn: func(context.Context, string, []byte, int64) (*service.KeyValue, error) {
			fail("PutWithLease")
			return nil, errors.New("no")
		},
		deleteFn: func(context.Context, string) error { fail("Delete"); return errors.New("no") },
	}
}

// TestTxn_IsOneTransactionServiceEntry: an etcd Txn is translated whole,
// compares (range_end and lease included, a range end of one 0x00 byte as
// the explicit bound rangeUpperBound), every op kind and a nested
// transaction, into one TransactionService.Execute call; the MVCC service is
// not read or written, and the answer carries the entry's revision and each
// op's own response.
func TestTxn_IsOneTransactionServiceEntry(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{
		Succeeded: true,
		Revision:  42,
		Responses: []service.OpResponse{
			{Kvs: []*kv.KeyValue{{Key: []byte("a"), Value: []byte("1"), ModRevision: 40}, {Key: []byte("b"), Value: []byte("2"), ModRevision: 41}}, Count: 2},
			{PrevKvs: []*kv.KeyValue{{Key: []byte("k"), Value: []byte("old"), ModRevision: 39}}},
			{Txn: &service.TransactionResponse{Succeeded: true, Revision: 42, Responses: []service.OpResponse{
				{Deleted: 2, PrevKvs: []*kv.KeyValue{{Key: []byte("d1")}, {Key: []byte("d2")}}},
				{Deleted: 1, PrevKvs: []*kv.KeyValue{{Key: []byte("d3")}}},
			}}},
			{Txn: &service.TransactionResponse{Succeeded: false, Revision: 42, Responses: []service.OpResponse{{Kvs: []*kv.KeyValue{{Key: []byte("n")}}, Count: 1}}}},
		},
	}}
	srv := newTestKVServer(noReadsMVCC(t), tx)
	req := &pb.TxnRequest{
		Compare: []*pb.Compare{
			{Key: []byte("k"), Target: pb.Compare_MOD, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_ModRevision{ModRevision: 0}},
			{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: pb.Compare_VALUE, Result: pb.Compare_NOT_EQUAL, TargetUnion: &pb.Compare_Value{Value: []byte("x")}},
			{Key: []byte("l"), Target: pb.Compare_LEASE, Result: pb.Compare_GREATER, TargetUnion: &pb.Compare_Lease{Lease: 7}},
			{Key: []byte("v"), RangeEnd: []byte{0}, Target: pb.Compare_VERSION, Result: pb.Compare_LESS, TargetUnion: &pb.Compare_Version{Version: 3}},
		},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("c")}}},
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("b"), Value: []byte("new"), Lease: 9, PrevKv: true}}},
			{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("d"), RangeEnd: []byte{0}, PrevKv: true}}},
			{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
				Compare: []*pb.Compare{{Key: []byte("n"), Target: pb.Compare_CREATE, Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_CreateRevision{CreateRevision: 5}}},
				Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("c0"), Value: []byte("x")}}}},
				Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("n")}}}},
			}}},
		},
		Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("f"), Value: []byte("y")}}}},
	}
	resp, err := srv.Txn(context.Background(), req)
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if tx.calls != 1 {
		t.Fatalf("Execute called %d times, want once", tx.calls)
	}

	wantCompares := []service.Compare{
		{Key: []byte("k"), Target: service.CompareModRevision, Result: service.CompareEqual},
		{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: service.CompareValue, Result: service.CompareNotEqual, Value: []byte("x")},
		{Key: []byte("p/"), RangeEnd: []byte("p0"), Target: service.CompareVersion, Result: service.CompareGreater},
		{Key: []byte("l"), Target: service.CompareLease, Result: service.CompareGreater, Lease: 7},
		{Key: []byte("v"), RangeEnd: rangeUpperBound(), Target: service.CompareVersion, Result: service.CompareLess, Version: 3},
	}
	if !reflect.DeepEqual(tx.compares, wantCompares) {
		t.Fatalf("compares = %+v\nwant %+v", tx.compares, wantCompares)
	}
	wantSuccess := []service.Op{
		{Type: service.OpGet, Key: []byte("a"), RangeEnd: []byte("c")},
		{Type: service.OpPut, Key: []byte("b"), Value: []byte("new"), LeaseID: 9, PrevKV: true},
		// The open range from "d" spans the SQLite key space, so it deletes
		// the parts on either side of it, as one nested transaction.
		{Type: service.OpTxn, Txn: &service.TxnOp{Success: []service.Op{
			{Type: service.OpDelete, Key: []byte("d"), RangeEnd: []byte("sqlite/"), PrevKV: true},
			{Type: service.OpDelete, Key: []byte("sqlite0"), RangeEnd: rangeUpperBound(), PrevKV: true},
		}}},
		{Type: service.OpTxn, Txn: &service.TxnOp{
			Compares: []service.Compare{{Key: []byte("n"), Target: service.CompareCreateRevision, Result: service.CompareEqual, CreateRevision: 5}},
			Success:  []service.Op{{Type: service.OpPut, Key: []byte("c0"), Value: []byte("x")}},
			Failure:  []service.Op{{Type: service.OpGet, Key: []byte("n")}},
		}},
	}
	if !reflect.DeepEqual(tx.success, wantSuccess) {
		t.Fatalf("success = %+v\nwant %+v", tx.success, wantSuccess)
	}
	if wantFailure := []service.Op{{Type: service.OpPut, Key: []byte("f"), Value: []byte("y")}}; !reflect.DeepEqual(tx.failure, wantFailure) {
		t.Fatalf("failure = %+v, want %+v", tx.failure, wantFailure)
	}

	if !resp.Succeeded || resp.Header.Revision != 42 || len(resp.Responses) != 4 {
		t.Fatalf("resp = %+v, want succeeded at revision 42 with 4 responses", resp)
	}
	rng := resp.Responses[0].GetResponseRange()
	if rng == nil || rng.Count != 2 || len(rng.Kvs) != 2 || string(rng.Kvs[1].Value) != "2" || rng.Header.Revision != 42 {
		t.Fatalf("range response = %+v", rng)
	}
	put := resp.Responses[1].GetResponsePut()
	if put == nil || put.PrevKv == nil || string(put.PrevKv.Value) != "old" || put.Header.Revision != 42 {
		t.Fatalf("put response = %+v, want prev_kv old at revision 42", put)
	}
	del := resp.Responses[2].GetResponseDeleteRange()
	if del == nil || del.Deleted != 3 || len(del.PrevKvs) != 3 {
		t.Fatalf("delete response = %+v, want 3 deleted with their prev_kvs", del)
	}
	nested := resp.Responses[3].GetResponseTxn()
	if nested == nil || nested.Succeeded || nested.Header.Revision != 42 || len(nested.Responses) != 1 ||
		!bytes.Equal(nested.Responses[0].GetResponseRange().Kvs[0].Key, []byte("n")) {
		t.Fatalf("nested response = %+v, want its failure branch's read of n", nested)
	}
}

// TestTxn_OpenRangeReachesTheHardConfinedCheckBounded: an etcd range end of
// one 0x00 byte ("every key from key on") reaches the embedded store's
// hard-confined check as the explicit bound the store applies, so an open
// range from below a confined prefix is refused before the transaction
// service sees it, as a compare and as a range read.
func TestTxn_OpenRangeReachesTheHardConfinedCheckBounded(t *testing.T) {
	cases := map[string]*pb.TxnRequest{
		"compare": {Compare: []*pb.Compare{{
			Key: []byte("_"), RangeEnd: []byte{0}, Target: pb.Compare_VERSION, Result: pb.Compare_GREATER,
			TargetUnion: &pb.Compare_Version{Version: 0},
		}}},
		"range read": {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{
			RequestRange: &pb.RangeRequest{Key: []byte("_"), RangeEnd: []byte{0}},
		}}}},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			inner := &recordingTx{resp: &service.TransactionResponse{Succeeded: true, Revision: 1}}
			srv := newTestKVServer(noReadsMVCC(t), service.NewHardConfinedTransaction(inner))
			if _, err := srv.Txn(context.Background(), req); err == nil {
				t.Fatal("an open range over the confined keys was answered, want a refusal")
			}
			if inner.calls != 0 {
				t.Fatalf("the transaction service ran %d times, want the refusal before it", inner.calls)
			}
		})
	}
}

// TestTxn_FailureBranchAnswersItsOwnOps: when the compares fail the
// responses follow the failure ops, and a put asked for no prev_kv answers
// none.
func TestTxn_FailureBranchAnswersItsOwnOps(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{
		Succeeded: false, Revision: 8,
		Responses: []service.OpResponse{{PrevKvs: []*kv.KeyValue{{Key: []byte("f")}}}},
	}}
	srv := newTestKVServer(noReadsMVCC(t), tx)
	resp, err := srv.Txn(context.Background(), &pb.TxnRequest{
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("s")}}},
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("s2")}}},
		},
		Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("f"), Value: []byte("v")}}}},
	})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if resp.Succeeded || resp.Header.Revision != 8 || len(resp.Responses) != 1 {
		t.Fatalf("resp = %+v, want the failure branch at revision 8", resp)
	}
	if put := resp.Responses[0].GetResponsePut(); put == nil || put.PrevKv != nil {
		t.Fatalf("put response = %+v, want no prev_kv", put)
	}
}

// TestTxn_RefusesWhatTheServiceCannotExpress: requests the transaction
// service has no field for are refused InvalidArgument before anything is
// executed.
func TestTxn_RefusesWhatTheServiceCannotExpress(t *testing.T) {
	get := func(r *pb.RangeRequest) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: r}}
	}
	cases := map[string]*pb.TxnRequest{
		"empty compare key":   {Compare: []*pb.Compare{{Target: pb.Compare_VERSION}}},
		"unknown target":      {Compare: []*pb.Compare{{Key: []byte("k"), Target: pb.Compare_CompareTarget(99)}}},
		"unknown result":      {Compare: []*pb.Compare{{Key: []byte("k"), Result: pb.Compare_CompareResult(99)}}},
		"empty range key":     {Success: []*pb.RequestOp{get(&pb.RangeRequest{})}},
		"put ignore value":    {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k"), IgnoreValue: true}}}}},
		"empty put key":       {Failure: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{}}}}},
		"empty delete key":    {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{}}}}},
		"unknown op":          {Success: []*pb.RequestOp{{}}},
		"bad op in a nested":  {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: []*pb.RequestOp{{}}}}}}},
		"bad compare, nested": {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Compare: []*pb.Compare{{}}}}}}},
	}
	for name, req := range cases {
		tx := &recordingTx{}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument || tx.calls != 0 {
			t.Errorf("%s: err = %v, %d Execute calls; want InvalidArgument and none", name, err, tx.calls)
		}
	}
}

// TestTxn_ServiceErrorsMapToStatus: the service's refusals keep their kind.
func TestTxn_ServiceErrorsMapToStatus(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"encode refusal", &service.EncodeRequestError{Err: errors.New("inverted range")}, codes.InvalidArgument},
		{"rejected write", &service.CommandRejectedError{}, codes.FailedPrecondition},
		{"inactive feature", &feature.NotActiveError{}, codes.Unavailable},
		{"other", errors.New("boom"), codes.Internal},
	}
	for _, c := range cases {
		tx := &recordingTx{err: c.err}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{})
		if status.Code(err) != c.want {
			t.Errorf("%s: code = %v (%v), want %v", c.name, status.Code(err), err, c.want)
		}
	}
}

// TestTxn_LeaseNotFoundIsEtcdsError: a put whose lease was never granted,
// expired or was revoked answers etcd's lease-not-found status, whether the
// service or the lessor names it and however it is wrapped.
func TestTxn_LeaseNotFoundIsEtcdsError(t *testing.T) {
	put := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k"), Value: []byte("v"), Lease: 7}}}}}
	for name, svcErr := range map[string]error{
		"service":         &service.LeaseNotFoundError{LeaseID: 7},
		"wrapped service": fmt.Errorf("apply: %w", &service.LeaseNotFoundError{LeaseID: 7}),
		"lessor":          &lease.NotFoundError{ID: 7},
	} {
		tx := &recordingTx{err: svcErr}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), put)
		if !errors.Is(err, rpctypes.ErrGRPCLeaseNotFound) {
			t.Errorf("%s: err = %v, want %v", name, err, rpctypes.ErrGRPCLeaseNotFound)
		}
	}
}

// TestTxn_SingleKeyDeleteIsCounted: a single-key delete is proposed as the
// one-key range, in the format that answers the keys removed, and a cluster
// that has not activated that format refuses it Unavailable.
func TestTxn_SingleKeyDeleteIsCounted(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{{Deleted: 1}}}}
	req := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("k")}}}}}
	resp, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), req)
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if want := []service.Op{{Type: service.OpDelete, Key: []byte("k"), RangeEnd: []byte("k\x00")}}; !reflect.DeepEqual(tx.success, want) {
		t.Fatalf("success = %+v, want %+v", tx.success, want)
	}
	if d := resp.Responses[0].GetResponseDeleteRange(); d == nil || d.Deleted != 1 {
		t.Fatalf("delete response = %+v, want 1 deleted", d)
	}
	tx = &recordingTx{err: &feature.NotActiveError{}}
	if _, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), req); status.Code(err) != codes.Unavailable {
		t.Fatalf("inactive extended format: err = %v, want Unavailable", err)
	}
}

// TestTxn_DuplicateKeys: etcd's duplicate-key rule holds on every execution
// path before anything is proposed, and mutually exclusive branches may
// write the same key.
func TestTxn_DuplicateKeys(t *testing.T) {
	put := func(k string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(k)}}}
	}
	del := func(k, end string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(k), RangeEnd: []byte(end)}}}
	}
	nested := func(then []*pb.RequestOp, els ...*pb.RequestOp) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: then, Failure: els}}}
	}
	refused := map[string][]*pb.RequestOp{
		"two puts":                   {put("k"), put("k")},
		"put then its delete":        {put("k"), del("k", "")},
		"put inside a deleted range": {del("a", "c"), put("b")},
		"put past an open delete":    {del("a", "\x00"), put("\xff\xff\xff\xff\xff\xff\xff\xffz")},
		"nested put of a put key":    {put("k"), nested([]*pb.RequestOp{put("k")})},
		"nested delete of a put":     {put("b"), nested([]*pb.RequestOp{del("a", "c")})},
		"else put of an outer put":   {put("k"), nested(nil, put("k"))},
	}
	for name, ops := range refused {
		tx := &recordingTx{}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{Success: ops})
		if !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) || tx.calls != 0 {
			t.Errorf("%s: err = %v, %d Execute calls; want %v and none", name, err, tx.calls, rpctypes.ErrGRPCDuplicateKey)
		}
	}
	allowed := map[string][]*pb.RequestOp{
		"exclusive branches":       {nested([]*pb.RequestOp{put("k")}, put("k"))},
		"deletes overlap":          {del("a", "c"), del("b", "d"), put("d")},
		"success and failure path": {put("k")},
		"put past a closed delete": {del("a", "c"), put("c")},
	}
	for name, ops := range allowed {
		tx := &recordingTx{err: errors.New("stop")}
		_, _ = newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{Success: ops, Failure: []*pb.RequestOp{put("k")}})
		if tx.calls != 1 {
			t.Errorf("%s: refused before Execute", name)
		}
	}
}

// TestTxn_RangeOptions: a range in a transaction answers its limit, sort,
// filters, keys_only and count_only as etcd's Range does, from every key the
// entry read; count stays the range's.
func TestTxn_RangeOptions(t *testing.T) {
	kvs := []*kv.KeyValue{
		{Key: []byte("a"), Value: []byte("3"), CreateRevision: 2, ModRevision: 5},
		{Key: []byte("b"), Value: []byte("1"), CreateRevision: 3, ModRevision: 3},
		{Key: []byte("c"), Value: []byte("2"), CreateRevision: 4, ModRevision: 4},
	}
	get := func(g *pb.RangeRequest) *pb.RequestOp {
		g.Key, g.RangeEnd = []byte("a"), []byte("d")
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: g}}
	}
	reqs := []*pb.RequestOp{
		get(&pb.RangeRequest{Limit: 2}),
		get(&pb.RangeRequest{CountOnly: true}),
		get(&pb.RangeRequest{KeysOnly: true, SortOrder: pb.RangeRequest_DESCEND}),
		get(&pb.RangeRequest{SortTarget: pb.RangeRequest_VALUE, Limit: 1}),
		get(&pb.RangeRequest{MinModRevision: 4}),
	}
	answers := make([]service.OpResponse, len(reqs))
	for i := range answers {
		answers[i] = service.OpResponse{Kvs: kvs, Count: 3}
	}
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true, Revision: 9, Responses: answers}}
	resp, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{Success: reqs})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	keys := func(i int) string {
		var out []byte
		for _, k := range resp.Responses[i].GetResponseRange().Kvs {
			out = append(out, k.Key...)
			out = append(out, k.Value...)
		}
		return string(out)
	}
	rng := func(i int) *pb.RangeResponse { return resp.Responses[i].GetResponseRange() }
	if keys(0) != "a3b1" || !rng(0).More || rng(0).Count != 3 {
		t.Errorf("limit 2 = %q more %v count %d, want a3b1, more, 3", keys(0), rng(0).More, rng(0).Count)
	}
	if keys(1) != "" || rng(1).Count != 3 {
		t.Errorf("count_only = %q count %d, want no keys and 3", keys(1), rng(1).Count)
	}
	if keys(2) != "cba" {
		t.Errorf("keys_only descending = %q, want cba", keys(2))
	}
	if keys(3) != "b1" {
		t.Errorf("by value, limit 1 = %q, want b1", keys(3))
	}
	if keys(4) != "a3c2" || rng(4).Count != 3 {
		t.Errorf("min mod revision 4 = %q count %d, want a3c2 and 3", keys(4), rng(4).Count)
	}
	if tx.success[0].RangeEnd == nil || len(tx.success) != len(reqs) {
		t.Errorf("the entry did not read each range: %+v", tx.success)
	}
}

// TestTxn_FutureRevisionRead: a range at a revision past the store's is
// refused before anything is proposed.
func TestTxn_FutureRevisionRead(t *testing.T) {
	m := noReadsMVCC(t)
	m.currentRevisionFn = func(context.Context) (int64, error) { return 5, nil }
	tx := &recordingTx{}
	_, err := newTestKVServer(m, tx).Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a"), Revision: 6}}},
	}})
	if !errors.Is(err, rpctypes.ErrGRPCFutureRev) || tx.calls != 0 {
		t.Fatalf("err = %v, %d Execute calls; want %v and none", err, tx.calls, rpctypes.ErrGRPCFutureRev)
	}
}

// TestTxn_ResponseCountMismatchIsInternal: a service answer that does not
// match the chosen branch op for op is an internal error, not a short reply.
func TestTxn_ResponseCountMismatchIsInternal(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true}}
	_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{
		Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a")}}}},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
	tx.resp = &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{{}}}
	_, err = newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{
		Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{}}}},
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("nested without its response: err = %v, want Internal", err)
	}
}

// TestTxn_NilTxSvcReturnsUnimplemented: without a transaction service a Txn
// is Unimplemented.
func TestTxn_NilTxSvcReturnsUnimplemented(t *testing.T) {
	_, err := newTestKVServer(noReadsMVCC(t), nil).Txn(context.Background(), &pb.TxnRequest{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("err = %v, want Unimplemented", err)
	}
}

// TestTxn_DuplicateKeysInNestedBranches: the duplicate-key rule reaches
// into a nested transaction's own branches, holds between two nested
// transactions on one path and between a nested failure branch and an outer
// delete.
func TestTxn_DuplicateKeysInNestedBranches(t *testing.T) {
	put := func(k string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(k)}}}
	}
	nested := func(then []*pb.RequestOp, els ...*pb.RequestOp) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: then, Failure: els}}}
	}
	delAC := &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("c")}}}
	refused := map[string][]*pb.RequestOp{
		"duplicate inside a nested success":  {nested([]*pb.RequestOp{put("k"), put("k")})},
		"duplicate inside a nested failure":  {nested(nil, put("k"), put("k"))},
		"two nested puts of one key":         {nested([]*pb.RequestOp{put("k")}), nested([]*pb.RequestOp{put("k")})},
		"nested else put in a deleted range": {delAC, nested(nil, put("b"))},
	}
	for name, ops := range refused {
		tx := &recordingTx{}
		_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{Success: ops})
		if !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) || tx.calls != 0 {
			t.Errorf("%s: err = %v, %d Execute calls; want %v and none", name, err, tx.calls, rpctypes.ErrGRPCDuplicateKey)
		}
	}
}

// TestTxn_RangeSortTargets: a range in a transaction sorts by version,
// create and mod revision as etcd's Range does, and a get answered without
// a count counts the keys it returned.
func TestTxn_RangeSortTargets(t *testing.T) {
	kvs := []*kv.KeyValue{
		{Key: []byte("a"), CreateRevision: 3, ModRevision: 2, Version: 1},
		{Key: []byte("b"), CreateRevision: 1, ModRevision: 3, Version: 2},
		{Key: []byte("c"), CreateRevision: 2, ModRevision: 1, Version: 3},
	}
	get := func(target pb.RangeRequest_SortTarget) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("d"), SortTarget: target, SortOrder: pb.RangeRequest_DESCEND}}}
	}
	reqs := []*pb.RequestOp{get(pb.RangeRequest_VERSION), get(pb.RangeRequest_CREATE), get(pb.RangeRequest_MOD)}
	answers := make([]service.OpResponse, len(reqs))
	for i := range answers {
		answers[i] = service.OpResponse{Kvs: kvs}
	}
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true, Revision: 9, Responses: answers}}
	resp, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{Success: reqs})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	for i, want := range []string{"cba", "acb", "bac"} {
		r := resp.Responses[i].GetResponseRange()
		var got []byte
		for _, k := range r.Kvs {
			got = append(got, k.Key...)
		}
		if string(got) != want || r.Count != 3 || r.More {
			t.Errorf("sort %d = %q count %d more %v, want %q, 3, no more", i, got, r.Count, r.More, want)
		}
	}
}

// TestTxn_RangeAtRevisionReadsHistory: a range at a past revision answers
// from the store's history at that revision, a single key as the one-key
// range; a history read that fails fails the Txn.
func TestTxn_RangeAtRevisionReadsHistory(t *testing.T) {
	m := noReadsMVCC(t)
	m.currentRevisionFn = func(context.Context) (int64, error) { return 10, nil }
	var ends []string
	m.rangeFn = func(_ context.Context, start, end []byte, _ ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
		ends = append(ends, string(end))
		return []*kv.KeyValue{{Key: start, Value: []byte("old"), ModRevision: 4}}, 1, 10, nil
	}
	reqs := []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("k"), Revision: 4}}},
		{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("b"), Revision: 4}}},
	}
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true, Revision: 10, Responses: []service.OpResponse{
		{Kvs: []*kv.KeyValue{{Key: []byte("k"), Value: []byte("new")}}, Count: 1}, {},
	}}}
	resp, err := newTestKVServer(m, tx).Txn(context.Background(), &pb.TxnRequest{Success: reqs})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	if want := []string{"k\x00", "b"}; !reflect.DeepEqual(ends, want) {
		t.Errorf("history range ends = %q, want %q", ends, want)
	}
	for i, k := range []string{"k", "a"} {
		r := resp.Responses[i].GetResponseRange()
		if len(r.Kvs) != 1 || string(r.Kvs[0].Key) != k || string(r.Kvs[0].Value) != "old" || r.Count != 1 {
			t.Errorf("range %d = %+v, want %s=old at revision 4", i, r, k)
		}
	}

	m.rangeFn = func(context.Context, []byte, []byte, ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
		return nil, 0, 0, errors.New("history read failed")
	}
	if _, err := newTestKVServer(m, tx).Txn(context.Background(), &pb.TxnRequest{Success: reqs}); err == nil {
		t.Fatal("a failed history read answered the Txn")
	}
}

// TestTxn_CurrentRevisionErrorFailsHistoricRead: a range at a revision
// needs the store's current revision; when that read fails nothing is
// proposed.
func TestTxn_CurrentRevisionErrorFailsHistoricRead(t *testing.T) {
	m := noReadsMVCC(t)
	m.currentRevisionFn = func(context.Context) (int64, error) { return 0, errors.New("no revision") }
	tx := &recordingTx{}
	_, err := newTestKVServer(m, tx).Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a"), Revision: 2}}},
	}})
	if err == nil || tx.calls != 0 {
		t.Fatalf("err = %v, %d Execute calls; want an error and none", err, tx.calls)
	}
}

// TestTxn_NestedResponseCountMismatchIsInternal: a nested transaction whose
// answer does not match its chosen branch fails the whole Txn as internal.
func TestTxn_NestedResponseCountMismatchIsInternal(t *testing.T) {
	tx := &recordingTx{resp: &service.TransactionResponse{Succeeded: true, Responses: []service.OpResponse{
		{Txn: &service.TransactionResponse{Succeeded: true}},
	}}}
	_, err := newTestKVServer(noReadsMVCC(t), tx).Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: []byte("a")}}}},
		}}},
	}})
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
}
