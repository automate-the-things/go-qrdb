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
	"context"
	"errors"
	"strings"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// wantInternal fails unless err is codes.Internal whose message starts with
// prefix: a store failure reaches the client as the listener's Internal
// answer, prefixed with the operation.
func wantInternal(t *testing.T, name string, err error, prefix string) {
	t.Helper()
	st := status.Convert(err)
	if err == nil || st.Code() != codes.Internal || !strings.HasPrefix(st.Message(), prefix) {
		t.Fatalf("%s: err = %v, want Internal %q...", name, err, prefix)
	}
}

func TestPut_RefusesIgnoreValueWithAValueAndAnEmptyKey(t *testing.T) {
	t.Parallel()
	srv := newTestKVServer(&mockMVCCKVServicer{}, &mockTransactionServicer{})
	_, err := srv.Put(context.Background(), &pb.PutRequest{
		Key: []byte("k"), Value: []byte("v"), IgnoreValue: true})
	wantEtcdError(t, "ignore_value with a value", err, rpctypes.ErrGRPCValueProvided)

	if _, err := srv.Put(context.Background(), &pb.PutRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty key: err = %v, want InvalidArgument", err)
	}
}

func TestPut_KeepReadFailureIsInternal(t *testing.T) {
	t.Parallel()
	mvcc := &mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
			return nil, errors.New("disk gone")
		},
	}
	srv := newTestKVServer(mvcc, &mockTransactionServicer{})
	_, err := srv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), IgnoreValue: true})
	wantInternal(t, "ignore_value read failure", err, "put: disk gone")
}

// A key that changes between every read and write fails the compare on
// each attempt; the put gives up with Aborted and writes nothing.
func TestPut_KeepGivesUpWhenTheKeyKeepsChanging(t *testing.T) {
	t.Parallel()
	reads := 0
	mvcc := &mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
			reads++
			return &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: int64(reads)}, nil
		},
	}
	executes := 0
	tx := &mockTransactionServicer{
		executeFn: func(_ context.Context, compares []service.Compare, _, _ []service.Op) (*service.TransactionResponse, error) {
			executes++
			if len(compares) != 1 || compares[0].Target != service.CompareModRevision {
				t.Errorf("compares = %+v, want one mod-revision compare", compares)
			}
			return &service.TransactionResponse{Succeeded: false, Revision: 50}, nil
		},
	}
	srv := newTestKVServer(mvcc, tx)
	_, err := srv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), IgnoreValue: true})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("err = %v, want Aborted", err)
	}
	if executes != putKeepRetries || reads != putKeepRetries {
		t.Fatalf("attempts: %d reads, %d writes, want %d of each", reads, executes, putKeepRetries)
	}
}

func TestPut_TransactionFailureIsInternal(t *testing.T) {
	t.Parallel()
	tx := &mockTransactionServicer{
		executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return nil, errors.New("no quorum")
		},
	}
	srv := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := srv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
	wantInternal(t, "put txn failure", err, "txn: no quorum")
}

// Without a transaction service, prev_kv of an absent key is empty and the
// put still writes.
func TestPut_WithoutTransactionServicePrevKvOfAbsentKey(t *testing.T) {
	s := newTxnStack(t)
	s.kv.txSvc = nil
	resp, err := s.kv.Put(context.Background(), &pb.PutRequest{
		Key: []byte("new"), Value: []byte("v"), PrevKv: true})
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if resp.PrevKv != nil {
		t.Fatalf("prev_kv = %+v, want none for an absent key", resp.PrevKv)
	}
	if got := s.get(t, "new"); len(got.Kvs) != 1 || got.Kvs[0].ModRevision != resp.Header.Revision {
		t.Fatalf("new = %+v, want written at %d", got.Kvs, resp.Header.Revision)
	}
}

func TestPut_WithoutTransactionServiceStoreFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	readFails := newTestKVServer(&mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
			return nil, errors.New("disk gone")
		},
	}, nil)
	_, err := readFails.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v"), PrevKv: true})
	wantInternal(t, "prev_kv read failure", err, "put: disk gone")

	writeFails := newTestKVServer(&mockMVCCKVServicer{
		putWithLeaseFn: func(context.Context, string, []byte, int64) (*kv.KeyValue, error) {
			return nil, errors.New("read only")
		},
	}, nil)
	_, err = writeFails.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
	wantInternal(t, "write failure", err, "put: read only")
}

func TestDeleteRange_TransactionFailureIsInternal(t *testing.T) {
	t.Parallel()
	tx := &mockTransactionServicer{
		executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return nil, errors.New("no quorum")
		},
	}
	srv := newTestKVServer(&mockMVCCKVServicer{}, tx)
	_, err := srv.DeleteRange(context.Background(), &pb.DeleteRangeRequest{Key: []byte("k")})
	wantInternal(t, "delete txn failure", err, "txn: no quorum")
}

// A transaction service answering in the plain entry format reports the
// keys a delete removed in Count, not Deleted.
func TestDeleteRange_PlainFormatCountIsTheDeletedCount(t *testing.T) {
	t.Parallel()
	tx := &mockTransactionServicer{}
	tx.executeFn = func(_ context.Context, _ []service.Compare, ops, _ []service.Op) (*service.TransactionResponse, error) {
		resp := &service.TransactionResponse{Succeeded: true, Revision: 9, Responses: make([]service.OpResponse, len(ops))}
		resp.Responses[len(ops)-1].Count = 2
		return resp, nil
	}
	srv := newTestKVServer(&mockMVCCKVServicer{}, tx)
	resp, err := srv.DeleteRange(context.Background(), &pb.DeleteRangeRequest{Key: []byte("a"), RangeEnd: []byte("c")})
	if err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if resp.Deleted != 2 || resp.Header.Revision != 9 {
		t.Fatalf("DeleteRange = %+v, want 2 deleted at 9", resp)
	}
}

func TestDeleteRange_WithoutTransactionServiceStoreFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	present := func(context.Context, string) (*kv.KeyValue, error) {
		return &kv.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 3}, nil
	}

	for name, mvcc := range map[string]*mockMVCCKVServicer{
		"read": {getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
			return nil, errors.New("disk gone")
		}},
		"delete": {getRevisionFn: present, deleteFn: func(context.Context, string) error {
			return errors.New("disk gone")
		}},
		"revision": {getRevisionFn: present, currentRevisionFn: func(context.Context) (int64, error) {
			return 0, errors.New("disk gone")
		}},
	} {
		_, err := newTestKVServer(mvcc, nil).DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("k")})
		wantInternal(t, name+" failure", err, "delete: disk gone")
	}
}
