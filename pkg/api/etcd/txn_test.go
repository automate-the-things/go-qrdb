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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/engine"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// txnStack is a real kvServer over a real MVCC engine: every Txn below goes
// through TransactionService.Execute and the engine's one-proposal apply.
type txnStack struct {
	host     *countingHost
	kv       *kvServer
	leaseSvc service.LeaseServicer
	watchSvc service.WatchServicer
}

func newTxnStack(t *testing.T) *txnStack {
	t.Helper()
	hub := watch.NewHub()
	lessor := lease.NewLessor()
	eng, err := engine.NewMVCCEngine(memory.NewStorage(),
		engine.WithMVCCLessor(lessor), engine.WithMVCCWatchHub(hub))
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := &countingHost{LocalBackend: backend.NewLocalBackend(eng)}
	t.Cleanup(func() { _ = host.Close() })
	return &txnStack{
		host: host,
		kv: &kvServer{
			mvccSvc: service.NewMVCCKVService(host, 1),
			txSvc:   service.NewTransactionService(host, 1),
		},
		leaseSvc: service.NewLeaseService(host, 1),
		watchSvc: service.NewWatchService(hub),
	}
}

func (s *txnStack) put(t *testing.T, key, value string) *pb.PutResponse {
	t.Helper()
	resp, err := s.kv.Put(context.Background(), &pb.PutRequest{Key: []byte(key), Value: []byte(value)})
	if err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
	return resp
}

func (s *txnStack) get(t *testing.T, key string) *pb.RangeResponse {
	t.Helper()
	resp, err := s.kv.Range(context.Background(), &pb.RangeRequest{Key: []byte(key)})
	if err != nil {
		t.Fatalf("Range(%q): %v", key, err)
	}
	return resp
}

func (s *txnStack) txn(t *testing.T, req *pb.TxnRequest) *pb.TxnResponse {
	t.Helper()
	resp, err := s.kv.Txn(context.Background(), req)
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	return resp
}

func putOp(key, value string) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{
		RequestPut: &pb.PutRequest{Key: []byte(key), Value: []byte(value)}}}
}

func rangeOp(r *pb.RangeRequest) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestRange{RequestRange: r}}
}

func deleteOp(r *pb.DeleteRangeRequest) *pb.RequestOp {
	return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: r}}
}

func versionCmp(key string, result pb.Compare_CompareResult, v int64) *pb.Compare {
	return &pb.Compare{Key: []byte(key), Result: result, Target: pb.Compare_VERSION,
		TargetUnion: &pb.Compare_Version{Version: v}}
}

func createCmp(key string, result pb.Compare_CompareResult, v int64) *pb.Compare {
	return &pb.Compare{Key: []byte(key), Result: result, Target: pb.Compare_CREATE,
		TargetUnion: &pb.Compare_CreateRevision{CreateRevision: v}}
}

func modCmp(key string, result pb.Compare_CompareResult, v int64) *pb.Compare {
	return &pb.Compare{Key: []byte(key), Result: result, Target: pb.Compare_MOD,
		TargetUnion: &pb.Compare_ModRevision{ModRevision: v}}
}

func valueCmp(key string, result pb.Compare_CompareResult, v string) *pb.Compare {
	return &pb.Compare{Key: []byte(key), Result: result, Target: pb.Compare_VALUE,
		TargetUnion: &pb.Compare_Value{Value: []byte(v)}}
}

func TestTxn_CreateIfAbsentSucceedsOnceThenFails(t *testing.T) {
	s := newTxnStack(t)
	req := func(v string) *pb.TxnRequest {
		return &pb.TxnRequest{
			Compare: []*pb.Compare{createCmp("lock", pb.Compare_EQUAL, 0)},
			Success: []*pb.RequestOp{putOp("lock", v)},
			Failure: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte("lock")})},
		}
	}

	first := s.txn(t, req("a"))
	if !first.Succeeded {
		t.Fatal("first create-if-absent: Succeeded = false, want true")
	}
	second := s.txn(t, req("b"))
	if second.Succeeded {
		t.Fatal("second create-if-absent: Succeeded = true, want false")
	}
	got := second.Responses[0].GetResponseRange()
	if got == nil || len(got.Kvs) != 1 || string(got.Kvs[0].Value) != "a" {
		t.Fatalf("failure branch range = %+v, want the first writer's value", got)
	}
	if v := string(s.get(t, "lock").Kvs[0].Value); v != "a" {
		t.Fatalf("lock = %q, want %q", v, "a")
	}
}

func TestTxn_AbsentKeyRevisionComparesReadZero(t *testing.T) {
	cases := []struct {
		name string
		cmp  func(string, pb.Compare_CompareResult, int64) *pb.Compare
	}{
		{"version", versionCmp},
		{"create", createCmp},
		{"mod", modCmp},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTxnStack(t)
			checks := []struct {
				result pb.Compare_CompareResult
				target int64
				want   bool
			}{
				{pb.Compare_EQUAL, 0, true},
				{pb.Compare_GREATER, 0, false},
				{pb.Compare_LESS, 1, true},
				{pb.Compare_NOT_EQUAL, 0, false},
			}
			for _, c := range checks {
				resp := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{tc.cmp("absent", c.result, c.target)}})
				if resp.Succeeded != c.want {
					t.Errorf("%s %v %d on absent key: Succeeded = %v, want %v",
						tc.name, c.result, c.target, resp.Succeeded, c.want)
				}
			}
		})
	}
}

// TestTxn_ValueCompareOnAbsentKeyFails: etcd fails every value compare on
// an absent key, equality with an empty value included, so a guarded write
// never runs once its key is gone; a present key holding an empty value
// compares as empty.
func TestTxn_ValueCompareOnAbsentKeyFails(t *testing.T) {
	s := newTxnStack(t)
	if _, err := s.kv.Put(context.Background(), &pb.PutRequest{Key: []byte("empty"), Value: []byte{}}); err != nil {
		t.Fatalf("Put: %v", err)
	}
	checks := []struct {
		result pb.Compare_CompareResult
		target string
		want   bool
	}{
		{pb.Compare_EQUAL, "", true},
		{pb.Compare_EQUAL, "x", false},
		{pb.Compare_NOT_EQUAL, "x", true},
		{pb.Compare_LESS, "x", true},
		{pb.Compare_GREATER, "", false},
	}
	for _, c := range checks {
		guarded := &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("guarded"), Value: []byte("v")}}}
		resp := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{valueCmp("absent", c.result, c.target)}, Success: []*pb.RequestOp{guarded}})
		if resp.Succeeded {
			t.Errorf("value %v %q on absent key: Succeeded = true, want false", c.result, c.target)
		}
		resp = s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{valueCmp("empty", c.result, c.target)}})
		if resp.Succeeded != c.want {
			t.Errorf("value %v %q on a key holding an empty value: Succeeded = %v, want %v",
				c.result, c.target, resp.Succeeded, c.want)
		}
	}
	if r, err := s.kv.Range(context.Background(), &pb.RangeRequest{Key: []byte("guarded")}); err != nil || r.Count != 0 {
		t.Fatalf("guarded key after failed compares: count %v err %v, want absent", r.GetCount(), err)
	}
}

// TestTxn_RangeLimitTakesKeysInByteOrder: the engine visits a range's keys
// by length and then by bytes; a limited Txn range answers the first keys in
// byte order, so "aa" comes before "b" and a client paging on from the last
// key it saw skips none.
func TestTxn_RangeLimitTakesKeysInByteOrder(t *testing.T) {
	s := newTxnStack(t)
	for _, k := range []string{"b", "aa", "c"} {
		if _, err := s.kv.Put(context.Background(), &pb.PutRequest{Key: []byte(k), Value: []byte("v")}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	var got []string
	from := []byte("a")
	for i := 0; i < 4 && from != nil; i++ {
		resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: from, RangeEnd: []byte("d"), Limit: 1}}}}})
		r := resp.Responses[0].GetResponseRange()
		from = nil
		for _, kv := range r.Kvs {
			got = append(got, string(kv.Key))
			if r.More {
				from = append(append([]byte(nil), kv.Key...), 0)
			}
		}
	}
	if strings.Join(got, ",") != "aa,b,c" {
		t.Fatalf("paged keys %q, want [aa b c]", got)
	}
}

// TestTxn_DuplicateKeysInABranchAreRefused: as etcd, a branch that puts one
// key twice, or puts a key a delete of the same branch covers, is refused
// with ErrGRPCDuplicateKey before anything is written; distinct branches
// may name the same key.
func TestTxn_DuplicateKeysInABranchAreRefused(t *testing.T) {
	s := newTxnStack(t)
	put := func(k string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(k), Value: []byte("v")}}}
	}
	del := func(k, end string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(k), RangeEnd: []byte(end)}}}
	}
	for name, ops := range map[string][]*pb.RequestOp{
		"two puts":              {put("a"), put("a")},
		"put then delete key":   {put("a"), del("a", "")},
		"delete range then put": {del("a", "c"), put("b")},
		"put then all keys":     {put("a"), del("\x00", "\x00")},
	} {
		for _, req := range []*pb.TxnRequest{{Success: ops}, {Failure: ops}} {
			if _, err := s.kv.Txn(context.Background(), req); !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
				t.Errorf("%s: Txn err = %v, want ErrGRPCDuplicateKey", name, err)
			}
		}
	}
	if _, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{put("a"), del("b", "")}, Failure: []*pb.RequestOp{put("a")}}); err != nil {
		t.Fatalf("distinct keys per branch: %v", err)
	}
}

// TestTxn_DuplicateKeysAcrossNestedTxnsAreRefused pins that the duplicate
// key check reaches into nested transactions, as etcd's interval check does:
// a nested branch writes at the outer branch's revision, so a key it puts
// that the outer branch, or another nested transaction, also writes is
// refused before anything is proposed, and nothing is stored. The success
// and failure branches of one nested transaction may write the same key:
// only one of them runs.
func TestTxn_DuplicateKeysAcrossNestedTxnsAreRefused(t *testing.T) {
	s := newTxnStack(t)
	put := func(k string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(k), Value: []byte("v")}}}
	}
	del := func(k, end string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(k), RangeEnd: []byte(end)}}}
	}
	nested := func(success ...*pb.RequestOp) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Success: success}}}
	}
	both := func(success, failure *pb.RequestOp) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
			Success: []*pb.RequestOp{success}, Failure: []*pb.RequestOp{failure}}}}
	}
	onlyFailure := func(failure ...*pb.RequestOp) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Failure: failure}}}
	}
	for name, ops := range map[string][]*pb.RequestOp{
		"outer put, nested success put":     {put("k"), nested(put("k"))},
		"nested success put, outer put":     {nested(put("k")), put("k")},
		"outer put, nested failure put":     {put("k"), onlyFailure(put("k"))},
		"outer delete, nested put":          {del("a", "z"), nested(put("k"))},
		"outer put, nested delete":          {put("k"), nested(del("a", "z"))},
		"two nested txns put one key":       {nested(put("k")), nested(put("k"))},
		"nested put, later nested delete":   {nested(put("k")), onlyFailure(del("k", ""))},
		"outer put, doubly nested put":      {put("k"), nested(nested(put("k")))},
		"outer all keys, nested put":        {del("\x00", "\x00"), nested(put("k"))},
		"nested put, outer open-end delete": {nested(put("k")), del("a", "\x00")},
	} {
		for _, req := range []*pb.TxnRequest{{Success: ops}, {Failure: ops}} {
			if _, err := s.kv.Txn(context.Background(), req); !errors.Is(err, rpctypes.ErrGRPCDuplicateKey) {
				t.Errorf("%s: Txn err = %v, want ErrGRPCDuplicateKey", name, err)
			}
		}
	}
	if got := s.get(t, "k"); len(got.Kvs) != 0 {
		t.Fatalf("a refused txn stored k = %q", got.Kvs[0].Value)
	}
	// One nested transaction's branches are exclusive: both may put k, and
	// the outer branch may write other keys.
	resp, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		put("j"),
		both(put("k"), put("k")),
		{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
			Compare: []*pb.Compare{versionCmp("absent", pb.Compare_GREATER, 0)},
			Success: []*pb.RequestOp{del("k", "")},
			Failure: []*pb.RequestOp{put("m")},
		}}},
	}})
	if err == nil {
		t.Fatalf("a nested delete of a key another nested txn puts: err = nil, want ErrGRPCDuplicateKey (resp %v)", resp)
	}
	resp, err = s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		put("j"),
		both(put("k"), put("k")),
		both(put("m"), del("n", "")),
	}})
	if err != nil {
		t.Fatalf("exclusive nested branches writing one key: %v", err)
	}
	if !resp.Succeeded {
		t.Fatalf("Succeeded = false, want true")
	}
	for _, k := range []string{"j", "k", "m"} {
		if got := s.get(t, k); len(got.Kvs) != 1 {
			t.Fatalf("%s: %d kvs, want 1", k, len(got.Kvs))
		}
	}
}

// TestTxn_SQLiteKeysAreNotWritten: a Txn put of a SQLite database's key is
// refused, as GuardedMVCC refuses a plain put, and a delete range spanning
// the SQLite keyspace removes the keys around it and leaves the SQLite keys.
func TestTxn_SQLiteKeysAreNotWritten(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	page := "sqlite/app/p/1"
	if _, err := s.kv.mvccSvc.PutWithLease(ctx, page, []byte("page"), 0); err != nil {
		t.Fatalf("seed page: %v", err)
	}
	for _, k := range []string{"a", "z"} {
		if _, err := s.kv.Put(ctx, &pb.PutRequest{Key: []byte(k), Value: []byte("v")}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	_, err := s.kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte(page), Value: []byte("x")}}}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("put of a SQLite page: err = %v, want InvalidArgument", err)
	}
	_, err = s.kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte(page)}}}}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("delete of a SQLite page: err = %v, want InvalidArgument", err)
	}
	resp, err := s.kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte{0}, PrevKv: true}}}}})
	if err != nil {
		t.Fatalf("delete from a: %v", err)
	}
	d := resp.Responses[0].GetResponseDeleteRange()
	if d.Deleted != 2 || len(d.PrevKvs) != 2 {
		t.Fatalf("delete from a: Deleted %d, %d prev_kvs, want 2 and 2 (a, z)", d.Deleted, len(d.PrevKvs))
	}
	if kv, err := s.kv.mvccSvc.GetRevision(ctx, page); err != nil || string(kv.Value) != "page" {
		t.Fatalf("SQLite page after the delete: %v %v, want it kept", kv, err)
	}
}

func TestTxn_ResponseRevisionIsTheWriteRevision(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "x", "0")

	resp := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{versionCmp("x", pb.Compare_EQUAL, 1)},
		Success: []*pb.RequestOp{putOp("a", "1"), putOp("b", "2"), putOp("x", "3")},
	})
	if !resp.Succeeded {
		t.Fatal("Succeeded = false, want true")
	}
	rev := resp.Header.Revision
	for _, key := range []string{"a", "b", "x"} {
		kvs := s.get(t, key).Kvs
		if len(kvs) != 1 || kvs[0].ModRevision != rev {
			t.Fatalf("%s = %+v, want ModRevision %d (the response revision)", key, kvs, rev)
		}
	}
	if cur := s.get(t, "x").Header.Revision; cur != rev {
		t.Fatalf("store revision = %d, want %d: the txn must write one revision", cur, rev)
	}

	// A branch with no writes answers the current revision.
	readOnly := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte("a")})}})
	if readOnly.Header.Revision != rev {
		t.Fatalf("read-only txn revision = %d, want %d", readOnly.Header.Revision, rev)
	}
}

func TestTxn_ConcurrentCompareAndSwap(t *testing.T) {
	s := newTxnStack(t)
	ctx := context.Background()
	const rounds = 200
	s.put(t, "cas", "init")

	for round := 0; round < rounds; round++ {
		modRev := s.get(t, "cas").Kvs[0].ModRevision
		var (
			wg   sync.WaitGroup
			mu   sync.Mutex
			wins []string
			errs []error
		)
		for w := 0; w < 2; w++ {
			value := fmt.Sprintf("r%d-w%d", round, w)
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := s.kv.Txn(ctx, &pb.TxnRequest{
					Compare: []*pb.Compare{modCmp("cas", pb.Compare_EQUAL, modRev)},
					Success: []*pb.RequestOp{putOp("cas", value)},
				})
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					errs = append(errs, err)
					return
				}
				if resp.Succeeded {
					wins = append(wins, value)
				}
			}()
		}
		wg.Wait()
		if len(errs) != 0 {
			t.Fatalf("round %d: Txn errors: %v", round, errs)
		}
		if len(wins) != 1 {
			t.Fatalf("round %d: %d writers won the CAS on ModRevision %d, want exactly 1 (%v)",
				round, len(wins), modRev, wins)
		}
		if v := string(s.get(t, "cas").Kvs[0].Value); v != wins[0] {
			t.Fatalf("round %d: value = %q, want the winner's %q", round, v, wins[0])
		}
	}
}

func TestTxn_WatchSeesMultiOpTxnAtOneRevision(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "w/gone", "old")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, err := s.watchSvc.WatchPrefix(ctx, "w/")
	if err != nil {
		t.Fatalf("WatchPrefix: %v", err)
	}
	defer func() { _ = w.Close() }()

	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		putOp("w/a", "1"),
		putOp("w/b", "2"),
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("w/gone")}),
	}})
	rev := resp.Header.Revision

	var events []*watch.Event
	deadline := time.After(10 * time.Second)
	for len(events) < 3 {
		select {
		case wr, ok := <-w.Events():
			if !ok {
				t.Fatalf("watch closed after %d events: %v", len(events), w.Err())
			}
			events = append(events, wr.Events...)
		case <-deadline:
			t.Fatalf("watch saw %d events, want 3", len(events))
		}
	}
	for _, ev := range events {
		if ev.Kv.ModRevision != rev {
			t.Fatalf("event %q at revision %d, want the txn revision %d", ev.Kv.Key, ev.Kv.ModRevision, rev)
		}
	}
	if events[2].Type != watch.EventDelete || string(events[2].Kv.Key) != "w/gone" {
		t.Fatalf("third event = %v %q, want the delete of w/gone", events[2].Type, events[2].Kv.Key)
	}
}

func TestTxn_LeasePutKeepsLease(t *testing.T) {
	s := newTxnStack(t)
	l, err := s.leaseSvc.Grant(context.Background(), 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
		RequestPut: &pb.PutRequest{Key: []byte("leased"), Value: []byte("v"), Lease: l.ID}}}}})
	if !resp.Succeeded || resp.Responses[0].GetResponsePut() == nil {
		t.Fatalf("lease put txn = %+v", resp)
	}
	kvs := s.get(t, "leased").Kvs
	if len(kvs) != 1 || kvs[0].Lease != l.ID {
		t.Fatalf("leased = %+v, want lease %d", kvs, l.ID)
	}
}

func TestTxn_PutPrevKv(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "p", "before")
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
		RequestPut: &pb.PutRequest{Key: []byte("p"), Value: []byte("after"), PrevKv: true}}}}})
	put := resp.Responses[0].GetResponsePut()
	if put == nil || put.PrevKv == nil || string(put.PrevKv.Value) != "before" {
		t.Fatalf("put prev_kv = %+v, want value %q", put, "before")
	}
	if put.Header.Revision != resp.Header.Revision {
		t.Fatalf("put header revision %d, txn revision %d", put.Header.Revision, resp.Header.Revision)
	}
}

func TestTxn_DeleteRangeCountsAndPrevKvs(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "d/1", "a")
	s.put(t, "d/2", "b")
	s.put(t, "e", "keep")
	before := s.get(t, "e").Header.Revision

	absent := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("nope")})}})
	if d := absent.Responses[0].GetResponseDeleteRange(); d == nil || d.Deleted != 0 {
		t.Fatalf("delete of an absent key = %+v, want Deleted 0", d)
	}
	if absent.Header.Revision != before {
		t.Fatalf("delete of an absent key moved the revision %d -> %d", before, absent.Header.Revision)
	}

	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("d/"), RangeEnd: []byte("d0"), PrevKv: true})}})
	d := resp.Responses[0].GetResponseDeleteRange()
	if d == nil || d.Deleted != 2 || len(d.PrevKvs) != 2 {
		t.Fatalf("ranged delete = %+v, want Deleted 2 with 2 prev_kvs", d)
	}
	if string(d.PrevKvs[0].Value) != "a" || string(d.PrevKvs[1].Value) != "b" {
		t.Fatalf("prev_kvs = %+v", d.PrevKvs)
	}
	if n := len(s.get(t, "d/1").Kvs) + len(s.get(t, "d/2").Kvs); n != 0 {
		t.Fatalf("%d deleted keys still live", n)
	}
	if len(s.get(t, "e").Kvs) != 1 {
		t.Fatal("key outside the range was deleted")
	}
}

// proposalRecorder is the local backend with every proposed command kept, so
// a test can see the transaction entry a Txn proposed.
type proposalRecorder struct {
	*backend.LocalBackend
	mu   sync.Mutex
	cmds [][]byte
}

func (r *proposalRecorder) keep(cmd []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cmds = append(r.cmds, append([]byte(nil), cmd...))
}

func (r *proposalRecorder) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error) {
	r.keep(cmd)
	return r.LocalBackend.SyncPropose(ctx, shardID, cmd)
}

func (r *proposalRecorder) ProposeWithMode(ctx context.Context, shardID uint64, cmd []byte, mode writemode.Mode) (sm.Result, error) {
	r.keep(cmd)
	return r.LocalBackend.ProposeWithMode(ctx, shardID, cmd, mode)
}

// lastTxn decodes the last command proposed, which must be a transaction.
func (r *proposalRecorder) lastTxn(t *testing.T) protocol.DecodedTransaction {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.cmds) == 0 {
		t.Fatal("nothing was proposed")
	}
	cmd, err := protocol.DecodeCommand(r.cmds[len(r.cmds)-1])
	if err != nil || cmd.Op != protocol.OpTransaction {
		t.Fatalf("last proposal = op %d, %v; want a transaction", cmd.Op, err)
	}
	txn, err := protocol.DecodeTransaction(cmd.Payload)
	if err != nil {
		t.Fatalf("DecodeTransaction: %v", err)
	}
	return txn
}

// TestTxn_DeleteRangeIsOneExtendedTransaction proves a Txn delete with a
// range_end goes to the engine as a ranged delete inside one extended
// transaction entry (protocol.CmdFlagTxnExtended, #2218) and removes every
// live key in [key, range_end) and nothing else, and that a single-key delete
// of an absent key answers Deleted 0 without writing a tombstone.
func TestTxn_DeleteRangeIsOneExtendedTransaction(t *testing.T) {
	eng, err := engine.NewMVCCEngine(memory.NewStorage())
	if err != nil {
		t.Fatalf("NewMVCCEngine: %v", err)
	}
	host := backend.NewLocalBackend(eng)
	t.Cleanup(func() { _ = host.Close() })
	rec := &proposalRecorder{LocalBackend: host}
	s := &txnStack{kv: &kvServer{
		mvccSvc: service.NewMVCCKVService(host, 1),
		txSvc:   service.NewTransactionService(rec, 1),
	}}
	for _, k := range []string{"a", "b/1", "b/2", "b/3", "c"} {
		s.put(t, k, "v")
	}

	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("b/"), RangeEnd: []byte("c")})}})
	if d := resp.Responses[0].GetResponseDeleteRange(); d == nil || d.Deleted != 3 || len(d.PrevKvs) != 0 {
		t.Fatalf("ranged delete = %+v, want Deleted 3 without prev_kvs", d)
	}
	txn := rec.lastTxn(t)
	if txn.Flags&protocol.CmdFlagTxnExtended == 0 {
		t.Fatalf("transaction flags = %#x, want CmdFlagTxnExtended", txn.Flags)
	}
	if len(txn.SuccessOps) != 1 || string(txn.SuccessOps[0].Key) != "b/" || string(txn.SuccessOps[0].RangeEnd) != "c" {
		t.Fatalf("proposed ops = %+v, want one delete of [b/, c)", txn.SuccessOps)
	}
	for _, k := range []string{"b/1", "b/2", "b/3"} {
		if got := s.get(t, k); len(got.Kvs) != 0 {
			t.Fatalf("%s survived the ranged delete", k)
		}
	}
	for _, k := range []string{"a", "c"} {
		if got := s.get(t, k); len(got.Kvs) != 1 {
			t.Fatalf("%s, outside [b/, c), was deleted", k)
		}
	}

	before := s.get(t, "a").Header.Revision
	absent := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("b/1")})}})
	if d := absent.Responses[0].GetResponseDeleteRange(); d == nil || d.Deleted != 0 {
		t.Fatalf("delete of an absent key = %+v, want Deleted 0", d)
	}
	// A single-key delete is the key itself in the extended format, which
	// answers its count; with no prev_kv asked it carries none, so the
	// previous value is neither read nor charged to the reply.
	if txn := rec.lastTxn(t); txn.Flags&protocol.CmdFlagTxnExtended == 0 || len(txn.SuccessOps) != 1 ||
		string(txn.SuccessOps[0].Key) != "b/1" || len(txn.SuccessOps[0].RangeEnd) != 0 || txn.SuccessOps[0].Flags&protocol.OpFlagPrevKV != 0 {
		t.Fatalf("single-key delete proposed %+v (flags %#x), want an extended delete of b/1 alone without prev_kv", txn.SuccessOps, txn.Flags)
	}
	if after := s.get(t, "a").Header.Revision; absent.Header.Revision != before || after != before {
		t.Fatalf("delete of an absent key wrote revision %d (store %d -> %d), want no write", absent.Header.Revision, before, after)
	}
	present := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("a")})}})
	if d := present.Responses[0].GetResponseDeleteRange(); d == nil || d.Deleted != 1 || len(d.PrevKvs) != 0 {
		t.Fatalf("delete of a present key = %+v, want Deleted 1 without prev_kvs", d)
	}
	if got := s.get(t, "a"); len(got.Kvs) != 0 {
		t.Fatal("a survived its single-key delete")
	}
}

func TestTxn_RangeLimitCountOnlyKeysOnly(t *testing.T) {
	s := newTxnStack(t)
	for _, k := range []string{"r/1", "r/2", "r/3"} {
		s.put(t, k, "v"+k)
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("r/"), RangeEnd: []byte("r0"), Limit: 2}),
		rangeOp(&pb.RangeRequest{Key: []byte("r/"), RangeEnd: []byte("r0"), CountOnly: true}),
		rangeOp(&pb.RangeRequest{Key: []byte("r/"), RangeEnd: []byte("r0"), KeysOnly: true}),
	}})
	limited := resp.Responses[0].GetResponseRange()
	if len(limited.Kvs) != 2 || !limited.More || limited.Count != 3 {
		t.Fatalf("limit 2 = %d kvs more=%v count=%d, want 2 true 3", len(limited.Kvs), limited.More, limited.Count)
	}
	counted := resp.Responses[1].GetResponseRange()
	if len(counted.Kvs) != 0 || counted.Count != 3 {
		t.Fatalf("count_only = %d kvs count=%d, want 0 and 3", len(counted.Kvs), counted.Count)
	}
	keysOnly := resp.Responses[2].GetResponseRange()
	if len(keysOnly.Kvs) != 3 || len(keysOnly.Kvs[0].Value) != 0 {
		t.Fatalf("keys_only = %+v, want 3 keys without values", keysOnly.Kvs)
	}
}

func TestTxn_FailureBranchRuns(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "f", "1")
	resp := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{valueCmp("f", pb.Compare_EQUAL, "2")},
		Success: []*pb.RequestOp{putOp("ok", "x")},
		Failure: []*pb.RequestOp{putOp("fallback", "y")},
	})
	if resp.Succeeded {
		t.Fatal("Succeeded = true, want false")
	}
	if len(s.get(t, "ok").Kvs) != 0 {
		t.Fatal("success op ran on a failed compare")
	}
	kvs := s.get(t, "fallback").Kvs
	if len(kvs) != 1 || kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("fallback = %+v, want written at %d", kvs, resp.Header.Revision)
	}
}

func TestTxn_UnsupportedRequestsAreUnimplemented(t *testing.T) {
	s := newTxnStack(t)
	reqs := map[string]*pb.TxnRequest{
		"range at a past revision": {Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte("a"), Revision: 1})}},
		// A put keeping the stored value or lease is served in the
		// request's own branches (txnKeepingCurrent), not in a nested txn.
		"nested put with ignore_value": {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
				RequestPut: &pb.PutRequest{Key: []byte("a"), IgnoreValue: true}}}}}}}}},
		"nested put with ignore_lease": {Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
			Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestPut{
				RequestPut: &pb.PutRequest{Key: []byte("a"), Value: []byte("v"), IgnoreLease: true}}}}}}}}},
	}
	for name, req := range reqs {
		if _, err := s.kv.Txn(context.Background(), req); status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: err = %v, want Unimplemented", name, err)
		}
	}
}

// A range compare holds when every key of its range satisfies it, an empty
// range comparing as one absent key, and fails when one key does not.
func TestTxn_RangeCompare(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "r/a", "x")
	s.put(t, "r/b", "x")
	s.put(t, "s", "y")
	rangeCmp := func(c *pb.Compare, end string) *pb.Compare {
		c.RangeEnd = []byte(end)
		return c
	}
	cases := []struct {
		name string
		cmp  *pb.Compare
		want bool
	}{
		{"every value matches", rangeCmp(valueCmp("r/", pb.Compare_EQUAL, "x"), "r0"), true},
		{"one value mismatches", rangeCmp(valueCmp("r/", pb.Compare_EQUAL, "x"), "t"), false},
		{"every version is 1", rangeCmp(versionCmp("r/", pb.Compare_EQUAL, 1), "r0"), true},
		{"empty range reads version 0", rangeCmp(versionCmp("q/", pb.Compare_EQUAL, 0), "q0"), true},
		{"empty range fails a value compare", rangeCmp(valueCmp("q/", pb.Compare_EQUAL, ""), "q0"), false},
		{"open end includes s", rangeCmp(valueCmp("r/", pb.Compare_EQUAL, "x"), "\x00"), false},
		{"open end past s is empty", rangeCmp(versionCmp("t", pb.Compare_EQUAL, 0), "\x00"), true},
	}
	for _, tc := range cases {
		resp := s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{tc.cmp}, Success: []*pb.RequestOp{putOp("done/"+tc.name, "1")}})
		if resp.Succeeded != tc.want {
			t.Errorf("%s: Succeeded = %v, want %v", tc.name, resp.Succeeded, tc.want)
		}
	}
}

// TestTxn_OpenEndCompareReachesHighestKey pins that a compare with an open
// range end ("\x00") covers the same keys a range op with those bounds reads,
// up to the highest key a client can write (protocol.MaxClientKeyLength bytes
// of 0xff), which sorts below the compare's bound allKeysEnd.
func TestTxn_OpenEndCompareReachesHighestKey(t *testing.T) {
	s := newTxnStack(t)
	highest := string(bytes.Repeat([]byte{0xff}, protocol.MaxClientKeyLength))
	s.put(t, highest, "x")
	open := func(c *pb.Compare) *pb.Compare {
		c.RangeEnd = []byte{0}
		return c
	}
	resp := s.txn(t, &pb.TxnRequest{
		Compare: []*pb.Compare{open(versionCmp("t", pb.Compare_EQUAL, 0))},
		Success: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte("t"), RangeEnd: []byte{0}})},
		Failure: []*pb.RequestOp{rangeOp(&pb.RangeRequest{Key: []byte("t"), RangeEnd: []byte{0}})},
	})
	if resp.Succeeded {
		t.Fatal("an open-ended version == 0 compare from t held over the highest client key")
	}
	kvs := resp.Responses[0].GetResponseRange().GetKvs()
	if len(kvs) != 1 || string(kvs[0].Key) != highest {
		t.Fatalf("the open range from t read %d keys, want the highest client key alone", len(kvs))
	}
	resp = s.txn(t, &pb.TxnRequest{Compare: []*pb.Compare{open(valueCmp("t", pb.Compare_EQUAL, "x"))}})
	if !resp.Succeeded {
		t.Fatal("an open-ended value compare from t did not see the highest client key's value")
	}
}

// A nested transaction runs in the outer one's apply, at its revision: its
// compares choose its branch, and it answers that branch's own responses.
func TestTxn_NestedTxn(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "n/x", "1")
	nested := func(v string) *pb.RequestOp {
		return &pb.RequestOp{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{
			Compare: []*pb.Compare{valueCmp("n/x", pb.Compare_EQUAL, v)},
			Success: []*pb.RequestOp{putOp("n/b", "s"), rangeOp(&pb.RangeRequest{Key: []byte("n/x")})},
			Failure: []*pb.RequestOp{putOp("n/c", "f")},
		}}}
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("n/a", "o"), nested("1")}})
	if !resp.Succeeded || len(resp.Responses) != 2 {
		t.Fatalf("outer txn = %+v, want success with two responses", resp)
	}
	inner := resp.Responses[1].GetResponseTxn()
	if inner == nil || !inner.Succeeded || len(inner.Responses) != 2 {
		t.Fatalf("nested txn = %+v, want its success branch's two responses", inner)
	}
	if rng := inner.Responses[1].GetResponseRange(); rng == nil || len(rng.Kvs) != 1 || string(rng.Kvs[0].Value) != "1" {
		t.Fatalf("nested range = %+v, want n/x=1", rng)
	}
	rev := resp.Header.Revision
	for _, k := range []string{"n/a", "n/b"} {
		if got := s.get(t, k).Kvs[0].ModRevision; got != rev {
			t.Fatalf("%s ModRevision = %d, want the outer revision %d", k, got, rev)
		}
	}

	resp = s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{nested("2")}})
	inner = resp.Responses[0].GetResponseTxn()
	if inner == nil || inner.Succeeded || len(inner.Responses) != 1 || inner.Responses[0].GetResponsePut() == nil {
		t.Fatalf("nested txn with a failing compare = %+v, want its failure branch's put", inner)
	}
	if got := s.get(t, "n/c"); len(got.Kvs) != 1 || got.Kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("n/c = %+v, want written at revision %d", got.Kvs, resp.Header.Revision)
	}
}

// Nesting past the protocol's depth limit, or a nested branch past the op
// limit, is refused before anything is proposed.
func TestTxn_NestedTxnLimits(t *testing.T) {
	s := newTxnStack(t)
	deep := &pb.TxnRequest{Success: []*pb.RequestOp{putOp("deep", "v")}}
	for range protocol.MaxTxnDepth {
		deep = &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: deep}}}}
	}
	if _, err := s.kv.Txn(context.Background(), deep); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("too deep: err = %v, want InvalidArgument", err)
	}
	wide := make([]*pb.RequestOp, maxTxnOps+1)
	for i := range wide {
		wide[i] = putOp(fmt.Sprintf("w%03d", i), "v")
	}
	req := &pb.TxnRequest{Success: []*pb.RequestOp{{Request: &pb.RequestOp_RequestTxn{RequestTxn: &pb.TxnRequest{Failure: wide}}}}}
	if _, err := s.kv.Txn(context.Background(), req); !errors.Is(err, rpctypes.ErrGRPCTooManyOps) {
		t.Fatalf("too wide: err = %v, want ErrGRPCTooManyOps", err)
	}
	if got := s.get(t, "deep"); len(got.Kvs) != 0 {
		t.Fatal("a refused nested txn wrote")
	}
}

func TestTxn_NoTransactionServiceIsUnimplemented(t *testing.T) {
	srv := &kvServer{}
	if _, err := srv.Txn(context.Background(), &pb.TxnRequest{}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("err = %v, want Unimplemented", err)
	}
}

// TestTxn_MalformedRequestsAreRefusedBeforeExecuting: a compare or op the
// etcd API cannot translate is refused with etcd's code, in either branch,
// and nothing is written.
func TestTxn_MalformedRequestsAreRefusedBeforeExecuting(t *testing.T) {
	s := newTxnStack(t)
	written := putOp("written", "v")
	cases := []struct {
		name string
		req  *pb.TxnRequest
		want codes.Code
	}{
		{"compare without key", &pb.TxnRequest{
			Compare: []*pb.Compare{versionCmp("", pb.Compare_EQUAL, 0)},
			Success: []*pb.RequestOp{written}}, codes.InvalidArgument},
		{"compare on lease target", &pb.TxnRequest{
			Compare: []*pb.Compare{{Key: []byte("k"), Result: pb.Compare_EQUAL, Target: pb.Compare_LEASE,
				TargetUnion: &pb.Compare_Lease{Lease: 1}}},
			Success: []*pb.RequestOp{written}}, codes.Unimplemented},
		{"compare with unknown result", &pb.TxnRequest{
			Compare: []*pb.Compare{versionCmp("k", pb.Compare_CompareResult(99), 0)},
			Success: []*pb.RequestOp{written}}, codes.InvalidArgument},
		{"range without key", &pb.TxnRequest{
			Success: []*pb.RequestOp{written, rangeOp(&pb.RangeRequest{})}}, codes.InvalidArgument},
		{"range at a past revision", &pb.TxnRequest{
			Success: []*pb.RequestOp{written, rangeOp(&pb.RangeRequest{Key: []byte("k"), Revision: 1})}}, codes.Unimplemented},
		{"put without key", &pb.TxnRequest{
			Success: []*pb.RequestOp{putOp("", "v")}}, codes.InvalidArgument},
		{"delete without key", &pb.TxnRequest{
			Success: []*pb.RequestOp{written, deleteOp(&pb.DeleteRangeRequest{})}}, codes.InvalidArgument},
		{"op without a request", &pb.TxnRequest{
			Success: []*pb.RequestOp{written, {}}}, codes.Unimplemented},
		{"malformed failure branch", &pb.TxnRequest{
			Success: []*pb.RequestOp{written},
			Failure: []*pb.RequestOp{putOp("", "v")}}, codes.InvalidArgument},
		// A compare, range or delete below the key floor reads the empty
		// intersection (TestKeyFloor_BelowFloorIsEmpty); a put there is
		// refused.
		{"put of a reserved key", &pb.TxnRequest{
			Success: []*pb.RequestOp{written, putOp("\x00meta", "v")}}, codes.InvalidArgument},
		{"reserved key in the failure branch", &pb.TxnRequest{
			Success: []*pb.RequestOp{written},
			Failure: []*pb.RequestOp{putOp("\x00meta", "v")}}, codes.InvalidArgument},
	}
	for _, tc := range cases {
		if _, err := s.kv.Txn(context.Background(), tc.req); status.Code(err) != tc.want {
			t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
	}
	if got := s.get(t, "written"); len(got.Kvs) != 0 {
		t.Fatalf("a refused txn wrote %q", got.Kvs[0].Value)
	}
}

// The all-keys pair ("\x00", "\x00") starts with a reserved byte but means the
// whole client keyspace; it must still be served, not refused.
// TestTxn_NestedBelowFloorCompareChoosesFailure: a nested txn whose compare
// over the empty intersection fails (a value compare on [0x00, 0x01) of a
// store that keeps the 0x00 namespace) runs its failure branch, in the outer
// txn's one apply, and answers Succeeded false.
func TestTxn_NestedBelowFloorCompareChoosesFailure(t *testing.T) {
	s := newTxnStack(t)
	nested := &pb.TxnRequest{
		Compare: []*pb.Compare{{
			Key: []byte{0}, RangeEnd: []byte{1}, Target: pb.Compare_VALUE,
			Result: pb.Compare_EQUAL, TargetUnion: &pb.Compare_Value{Value: nil},
		}},
		Success: []*pb.RequestOp{putOp("nested-ok", "1")},
		Failure: []*pb.RequestOp{putOp("nested-failed", "1")},
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		putOp("outer", "1"),
		{Request: &pb.RequestOp_RequestTxn{RequestTxn: nested}},
	}})
	if !resp.Succeeded {
		t.Fatal("outer txn without compares failed")
	}
	if got := resp.Responses[1].GetResponseTxn(); got == nil || got.Succeeded {
		t.Fatalf("nested txn response = %+v, want Succeeded false", got)
	}
	if len(s.get(t, "nested-failed").Kvs) != 1 || len(s.get(t, "nested-ok").Kvs) != 0 {
		t.Fatal("the nested failure branch did not run alone")
	}
	kvs := s.get(t, "outer").Kvs
	if len(kvs) != 1 || kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("outer = %+v, want written at %d", kvs, resp.Header.Revision)
	}
}

func TestTxn_AllKeysPairIsNotRefusedAsReserved(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "a", "1")
	s.put(t, "b", "2")
	allKeys := func() *pb.RequestOp {
		return rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}})
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{allKeys()}})
	if got := resp.Responses[0].GetResponseRange(); got.Count != 2 || len(got.Kvs) != 2 {
		t.Fatalf("all-keys range = count %d, %d kvs; want 2, 2", got.Count, len(got.Kvs))
	}
	resp = s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte{0}, RangeEnd: []byte{0}}),
	}})
	if got := resp.Responses[0].GetResponseDeleteRange().Deleted; got != 2 {
		t.Fatalf("all-keys delete removed %d keys, want 2", got)
	}
	if got := s.get(t, "a"); len(got.Kvs) != 0 {
		t.Fatalf("all-keys delete kept %q", got.Kvs[0].Key)
	}
}

// A Txn read's reply is capped at service.MaxReplyBytes, charged on the
// answer the read asks for: a whole range past the cap is refused as
// ResourceExhausted and nothing in the transaction commits, while the same
// range with a limit, keys_only or count_only is answered.
func TestTxn_ReadPastMaxReplyBytesIsResourceExhausted(t *testing.T) {
	s := newTxnStack(t)
	value := strings.Repeat("v", 1<<20)
	n := 0
	for ; n*(1<<20) <= service.MaxReplyBytes; n++ {
		s.put(t, fmt.Sprintf("big/%02d", n), value)
	}
	_, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("big/"), RangeEnd: []byte("big0")}),
		putOp("written", "v"),
	}})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("whole range: err = %v, want ResourceExhausted", err)
	}
	if got := s.get(t, "written"); len(got.Kvs) != 0 {
		t.Fatalf("a refused txn wrote %q", got.Kvs[0].Value)
	}
	for _, req := range []*pb.RangeRequest{
		{Key: []byte("big/"), RangeEnd: []byte("big0"), Limit: 1},
		{Key: []byte("big/"), RangeEnd: []byte("big0"), KeysOnly: true},
		{Key: []byte("big/"), RangeEnd: []byte("big0"), CountOnly: true},
	} {
		resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{rangeOp(req)}})
		got := resp.Responses[0].GetResponseRange()
		if got.Count != int64(n) {
			t.Fatalf("%v: count %d, want %d", req, got.Count, n)
		}
		switch {
		case req.Limit == 1:
			if len(got.Kvs) != 1 || string(got.Kvs[0].Key) != "big/00" || len(got.Kvs[0].Value) != 1<<20 || !got.More {
				t.Fatalf("limit 1: %d kvs, more %v", len(got.Kvs), got.More)
			}
		case req.KeysOnly:
			if len(got.Kvs) != n || len(got.Kvs[0].Value) != 0 {
				t.Fatalf("keys_only: %d kvs", len(got.Kvs))
			}
		default:
			if len(got.Kvs) != 0 || got.More {
				t.Fatalf("count_only: %d kvs, more %v", len(got.Kvs), got.More)
			}
		}
	}
}

func TestTxn_ReadResultTooLargeMapsToResourceExhausted(t *testing.T) {
	tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
		return nil, &service.TxnReadResultTooLargeError{Limit: service.MaxReplyBytes, Read: service.MaxReplyBytes + 1}
	}}
	kv := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("a"), RangeEnd: []byte("z")}),
	}})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("err = %v, want ResourceExhausted", err)
	}
}

// A single-key range in a Txn is a service get, which reports no count; the
// etcd reply must still count the key, as Range does, including count_only.
func TestTxn_SingleKeyRangeCountsTheKey(t *testing.T) {
	s := newTxnStack(t)
	s.put(t, "k", "v")
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte("k")}),
		rangeOp(&pb.RangeRequest{Key: []byte("k"), CountOnly: true}),
		rangeOp(&pb.RangeRequest{Key: []byte("absent")}),
	}})
	want := []int64{1, 1, 0}
	for i, w := range want {
		if got := resp.Responses[i].GetResponseRange().Count; got != w {
			t.Errorf("response %d: count = %d, want %d", i, got, w)
		}
	}
	if kvs := resp.Responses[1].GetResponseRange().Kvs; len(kvs) != 0 {
		t.Errorf("count_only returned %d kvs", len(kvs))
	}
}

// A service reply whose op responses do not match the executed branch's ops
// is answered as Internal, not indexed (which would panic or misreport).
func TestTxn_ResponseCountMismatchIsInternal(t *testing.T) {
	cases := []struct {
		name      string
		responses []service.OpResponse
		req       *pb.TxnRequest
	}{
		{"range with no response", nil, &pb.TxnRequest{Success: []*pb.RequestOp{
			rangeOp(&pb.RangeRequest{Key: []byte("k")})}}},
		{"put with prev_kv short one response", []service.OpResponse{{}}, &pb.TxnRequest{Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("k"), Value: []byte("v"), PrevKv: true}}}}}},
		{"delete with no response", nil, &pb.TxnRequest{Success: []*pb.RequestOp{
			deleteOp(&pb.DeleteRangeRequest{Key: []byte("k")})}}},
		{"one response too many", []service.OpResponse{{}, {}}, &pb.TxnRequest{Success: []*pb.RequestOp{
			rangeOp(&pb.RangeRequest{Key: []byte("k")})}}},
	}
	for _, tc := range cases {
		tx := &mockTransactionServicer{executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return &service.TransactionResponse{Succeeded: true, Responses: tc.responses}, nil
		}}
		kv := newTestKVServer(&mockMVCCKVServicer{}, tx)
		if _, err := kv.Txn(context.Background(), tc.req); status.Code(err) != codes.Internal {
			t.Errorf("%s: err = %v, want Internal", tc.name, err)
		}
	}
}

// TestTxn_WriteRefusesAStoreWithoutRevisionHistory: a txn that writes needs
// a revision to answer with, as Put does, so a history-less store refuses it.
func TestTxn_WriteRefusesAStoreWithoutRevisionHistory(t *testing.T) {
	s := newTxnStack(t)
	s.kv.mvccSvc = newHistorylessMVCC()
	_, err := s.kv.Txn(context.Background(), &pb.TxnRequest{
		Failure: []*pb.RequestOp{putOp("k", "v")},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Txn = %v, want FailedPrecondition", err)
	}
}

// TestTxn_ExecuteErrorIsReturned: a txn the transaction service refuses
// (a put under a lease that was never granted) answers an error and writes
// nothing.
func TestTxn_ExecuteErrorIsReturned(t *testing.T) {
	s := newTxnStack(t)
	op := putOp("leased", "v")
	op.GetRequestPut().Lease = 0x7777
	if _, err := s.kv.Txn(context.Background(), &pb.TxnRequest{Success: []*pb.RequestOp{op}}); err == nil {
		t.Fatal("Txn under an ungranted lease succeeded")
	}
	if got := s.get(t, "leased"); len(got.Kvs) != 0 {
		t.Fatalf("the refused txn wrote %q", got.Kvs[0].Value)
	}
}

// TestTxn_RangesToTheEndOfTheKeyspace: etcd's range_end "\x00" means every
// key from key on, and key "\x00" with range_end "\x00" means all keys.
func TestTxn_RangesToTheEndOfTheKeyspace(t *testing.T) {
	s := newTxnStack(t)
	for _, k := range []string{"a", "m/1", "m/2", "z"} {
		s.put(t, k, "v")
	}
	all := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		rangeOp(&pb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, CountOnly: true}),
	}})
	if got := all.Responses[0].GetResponseRange().Count; got != 4 {
		t.Fatalf("range over all keys counted %d, want 4", got)
	}
	resp := s.txn(t, &pb.TxnRequest{Success: []*pb.RequestOp{
		deleteOp(&pb.DeleteRangeRequest{Key: []byte("m/"), RangeEnd: []byte{0}}),
	}})
	if got := resp.Responses[0].GetResponseDeleteRange().Deleted; got != 3 {
		t.Fatalf("delete from m/ to the end = %d, want 3", got)
	}
	if got := s.get(t, "a"); len(got.Kvs) != 1 {
		t.Fatal("delete from m/ to the end removed a key before m/")
	}
}
