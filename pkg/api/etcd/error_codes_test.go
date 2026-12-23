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
	"fmt"
	"io"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/kv"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// etcdCalls runs every KV and lease call that can meet a service failure
// against services that fail each request with fail, and returns each call's
// error by name.
func etcdCalls(ctx context.Context, fail error) map[string]error {
	mvcc := &mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) { return nil, fail },
		putWithLeaseFn: func(context.Context, string, []byte, int64) (*kv.KeyValue, error) {
			return nil, fail
		},
		rangeFn: func(context.Context, []byte, []byte, ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			return nil, 0, 0, fail
		},
		rangeConsistentFn: func(context.Context, []byte, []byte, consistency.ReadOptions, ...service.RangeOption) ([]*kv.KeyValue, int64, int64, error) {
			return nil, 0, 0, fail
		},
		compactFn:         func(context.Context, int64) error { return fail },
		currentRevisionFn: func(context.Context) (int64, error) { return 0, fail },
	}
	tx := &mockTransactionServicer{
		executeFn: func(context.Context, []service.Compare, []service.Op, []service.Op) (*service.TransactionResponse, error) {
			return nil, fail
		},
	}
	kvSrv := newTestKVServer(mvcc, tx)
	plain := newTestKVServer(mvcc, nil)
	leases := newTestLeaseServer(&mockLeaseServicer{
		grantFn:      func(context.Context, int64) (*lease.Lease, error) { return nil, fail },
		revokeFn:     func(context.Context, int64) error { return fail },
		keepAliveFn:  func(context.Context, int64) (*lease.Lease, error) { return nil, fail },
		timeToLiveFn: func(context.Context, int64) (*lease.Lease, error) { return nil, fail },
		leasesFn:     func(context.Context) ([]*lease.Lease, error) { return nil, fail },
	})

	key := []byte("k")
	out := map[string]error{}
	_, out["range"] = kvSrv.Range(ctx, &pb.RangeRequest{Key: key})
	_, out["put"] = kvSrv.Put(ctx, &pb.PutRequest{Key: key, Value: key})
	_, out["put without transactions"] = plain.Put(ctx, &pb.PutRequest{Key: key, Value: key})
	_, out["delete"] = kvSrv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: key})
	_, out["delete without transactions"] = plain.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: key})
	_, out["txn"] = kvSrv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{putOp("k", "v")}})
	_, out["compact"] = kvSrv.Compact(ctx, &pb.CompactionRequest{Revision: 1})
	_, out["lease grant"] = leases.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: 10})
	_, out["lease revoke"] = leases.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: 7})
	_, out["lease time-to-live"] = leases.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: 7})
	_, out["lease list"] = leases.LeaseLeases(ctx, &pb.LeaseLeasesRequest{})
	out["lease keepalive"] = leases.LeaseKeepAlive(newMockKeepAliveStream(ctx, []*pb.LeaseKeepAliveRequest{{ID: 7}}))
	return out
}

// maybe wraps err as quicraft reports a proposal that failed after it was
// handed to Raft: it may still be committed.
func maybe(err error) error {
	return &service.ProposeError{Err: &quicraft.MaybeAppliedError{Err: err}}
}

func TestErrorCodes_EachConditionAnswersAsEtcdDoes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		fail error
		want error
	}{
		{"not the leader", &service.NotLeaderError{ShardID: 1, LeaderID: 2}, rpctypes.ErrGRPCLeaderChanged},
		{"leader unknown", &service.NotLeaderError{ShardID: 1}, rpctypes.ErrGRPCNoLeader},
		{"no leader", &service.ReadError{Err: quicraft.ErrNoLeader}, rpctypes.ErrGRPCNoLeader},
		{"read aborted by an election", &service.ReadError{Err: quicraft.ErrAborted}, rpctypes.ErrGRPCLeaderChanged},
		{"leader not ready for reads", &service.ReadError{Err: quicraft.ErrReadIndexNotReady}, rpctypes.ErrGRPCLeaderChanged},
		{"leadership changed", quicraft.ErrLeadershipChanged, rpctypes.ErrGRPCLeaderChanged},
		{"leader lost under a proposal", maybe(quicraft.ErrNotLeader), rpctypes.ErrGRPCTimeoutDueToLeaderFail},
		{"proposal timed out", maybe(quicraft.ErrTimeout), rpctypes.ErrGRPCTimeout},
		{"read timed out", &service.ReadError{Err: quicraft.ErrTimeout}, rpctypes.ErrGRPCTimeout},
		{"attempt deadline", cluster.ErrAttemptDeadline, rpctypes.ErrGRPCTimeout},
		{"node closed", service.ErrNodeClosed, rpctypes.ErrGRPCStopped},
		{"raft closed", maybe(quicraft.ErrClosed), rpctypes.ErrGRPCStopped},
		{"raft stopped", quicraft.ErrStopped, rpctypes.ErrGRPCStopped},
		{"raft draining", quicraft.ErrDraining, rpctypes.ErrGRPCStopped},
		{"lessor closed", &lease.LessorClosedError{}, rpctypes.ErrGRPCStopped},
		{"subsystem closed", &service.SubsystemClosedError{Message: "closed"}, rpctypes.ErrGRPCStopped},
		{"shard busy", &service.ProposeError{Err: quicraft.ErrBusy}, rpctypes.ErrGRPCRequestTooManyRequests},
		{"host busy", &service.ProposeError{Err: quicraft.ErrSystemBusy}, rpctypes.ErrGRPCRequestTooManyRequests},
		{"disk full", &service.ProposeError{Err: quicraft.ErrDiskFull}, rpctypes.ErrGRPCNoSpace},
		{"resource quota", &quota.ExceededError{TenantID: "t"}, rpctypes.ErrGRPCNoSpace},
		{"tenant quota", &tenant.QuotaExceededError{TenantID: "t", Resource: "storage"}, rpctypes.ErrGRPCNoSpace},
		{"pool capacity", &volume.PoolCapacityExceededError{Pool: "p"}, rpctypes.ErrGRPCNoSpace},
	}
	for _, tc := range cases {
		for call, err := range etcdCalls(context.Background(), tc.fail) {
			wantEtcdError(t, tc.name+" on "+call, err, tc.want)
		}
	}
}

// A request the caller ended answers for the caller's own context, however
// the layer below reports it.
func TestErrorCodes_CallerEndedTheRequest(t *testing.T) {
	t.Parallel()
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stop := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer stop()

	for _, tc := range []struct {
		name string
		ctx  context.Context
		fail error
		want error
	}{
		{"cancelled", canceled, context.Canceled, rpctypes.ErrGRPCCanceled},
		{"cancelled in raft", canceled, maybe(quicraft.ErrCanceled), rpctypes.ErrGRPCCanceled},
		{"deadline passed", expired, context.DeadlineExceeded, rpctypes.ErrGRPCDeadlineExceeded},
		{"deadline passed in raft", expired, maybe(quicraft.ErrTimeout), rpctypes.ErrGRPCDeadlineExceeded},
	} {
		for call, err := range etcdCalls(tc.ctx, tc.fail) {
			wantEtcdError(t, tc.name+" on "+call, err, tc.want)
		}
	}
}

// A context that ended below the listener while the caller still waits is not
// the caller's: clientv3 sends a write answered CANCELED or DEADLINE_EXCEEDED
// again while its own context is live, and this one may have been applied.
func TestErrorCodes_InnerContextIsNotTheCallers(t *testing.T) {
	t.Parallel()
	for call, err := range etcdCalls(context.Background(), maybe(context.DeadlineExceeded)) {
		wantEtcdError(t, "inner deadline on "+call, err, rpctypes.ErrGRPCTimeout)
	}
	for call, err := range etcdCalls(context.Background(), maybe(context.Canceled)) {
		if status.Code(err) != codes.Unavailable {
			t.Errorf("inner cancel on %s: err = %v, want Unavailable", call, err)
		}
	}
}

// RESOURCE_EXHAUSTED tells the client its write was refused, so a write that
// reached Raft before the leader ran out of space or slots never gets it.
func TestErrorCodes_UnknownOutcomeIsNotARefusal(t *testing.T) {
	t.Parallel()
	for _, fail := range []error{quicraft.ErrDiskFull, quicraft.ErrBusy} {
		for call, err := range etcdCalls(context.Background(), maybe(fail)) {
			wantEtcdError(t, fmt.Sprintf("%v on %s", fail, call), err, rpctypes.ErrGRPCTimeout)
		}
	}
}

// Without a transaction service a write is followed by a read. That read's
// refusal is not the write's: the write is already applied.
func TestErrorCodes_ReadAfterAppliedWriteIsNotARefusal(t *testing.T) {
	t.Parallel()
	busy := &service.ReadError{Err: quicraft.ErrBusy}
	srv := newTestKVServer(&mockMVCCKVServicer{
		getRevisionFn: func(context.Context, string) (*kv.KeyValue, error) {
			return &kv.KeyValue{Key: []byte("k"), ModRevision: 1}, nil
		},
		putWithLeaseFn: func(context.Context, string, []byte, int64) (*kv.KeyValue, error) {
			return nil, busy
		},
		deleteFn:          func(context.Context, string) error { return nil },
		currentRevisionFn: func(context.Context) (int64, error) { return 0, busy },
	}, nil)
	_, err := srv.Put(context.Background(), &pb.PutRequest{Key: []byte("k"), Value: []byte("v")})
	wantEtcdError(t, "put", err, rpctypes.ErrGRPCTimeout)
	_, err = srv.DeleteRange(context.Background(), &pb.DeleteRangeRequest{Key: []byte("k")})
	wantEtcdError(t, "delete", err, rpctypes.ErrGRPCTimeout)
}

// Another transient condition keeps the operation's name and is retryable.
func TestErrorCodes_OtherTransientFaultIsUnavailable(t *testing.T) {
	t.Parallel()
	for call, err := range etcdCalls(context.Background(), quicraft.ErrShardPaused) {
		if status.Code(err) != codes.Unavailable {
			t.Errorf("paused shard on %s: err = %v, want Unavailable", call, err)
		}
	}
}

func TestErrorCodes_UnknownFaultStaysInternal(t *testing.T) {
	t.Parallel()
	prefix := map[string]string{
		"put":                         "txn",
		"put without transactions":    "put",
		"delete":                      "txn",
		"delete without transactions": "delete",
	}
	for call, err := range etcdCalls(context.Background(), errors.New("disk gone")) {
		op := prefix[call]
		if op == "" {
			op = call
		}
		wantEtcdError(t, call, err, status.Error(codes.Internal, op+": disk gone"))
	}
}

func TestErrorCodes_EmptyKey(t *testing.T) {
	t.Parallel()
	srv := newTxnStack(t).kv
	ctx := context.Background()
	calls := map[string]error{}
	_, calls["range"] = srv.Range(ctx, &pb.RangeRequest{})
	_, calls["put"] = srv.Put(ctx, &pb.PutRequest{})
	_, calls["delete"] = srv.DeleteRange(ctx, &pb.DeleteRangeRequest{})
	_, calls["txn compare"] = srv.Txn(ctx, &pb.TxnRequest{Compare: []*pb.Compare{{}}})
	for name, op := range map[string]*pb.RequestOp{
		"txn range":  {Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{}}},
		"txn put":    putOp("", "v"),
		"txn delete": {Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{}}},
	} {
		_, calls[name] = srv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{op}})
	}
	for call, err := range calls {
		wantEtcdError(t, call, err, rpctypes.ErrGRPCEmptyKey)
	}
}

// A lease that is already gone is revoked, answers TTL 0 to a keep-alive and
// TTL -1 to a time-to-live, in either form the layers below report it.
func TestErrorCodes_MissingLease(t *testing.T) {
	t.Parallel()
	for _, fail := range []error{&service.LeaseNotFoundError{LeaseID: 7}, &lease.NotFoundError{ID: 7}} {
		got := etcdCalls(context.Background(), fail)
		if err := got["lease revoke"]; err != nil {
			t.Errorf("%T: revoke = %v, want success", fail, err)
		}
		if err := got["lease time-to-live"]; err != nil {
			t.Errorf("%T: time-to-live = %v, want success", fail, err)
		}
		if err := got["lease keepalive"]; err != nil && !errors.Is(err, io.EOF) {
			t.Errorf("%T: keepalive = %v, want an open stream", fail, err)
		}
		wantEtcdError(t, "put", got["put"], rpctypes.ErrGRPCLeaseNotFound)
	}
}
