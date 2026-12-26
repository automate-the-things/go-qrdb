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

package grpc

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// followerService refuses every membership change the way a follower of the
// system shard does: *service.NotLeaderError naming the leader's Raft address.
type followerService struct {
	pb.UnimplementedQRDBServiceServer
	leaderAddr string
	calls      atomic.Int32
}

func (f *followerService) RemoveMember(context.Context, *pb.RemoveMemberRequest) (*emptypb.Empty, error) {
	f.calls.Add(1)
	return nil, mapServiceError(&service.NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: f.leaderAddr})
}

// newFollowerIngress serves a follower of the system shard behind the same
// interceptor chain a node runs -- authentication admitting alice/acme, the
// served-by marker, then the forwarding interceptor -- with leader as the one
// member it can resolve. It returns a client of the follower.
func newFollowerIngress(t *testing.T, ca *replicaforwardtest.CA, leader *fakeTarget, leaderAddr string) (pb.QRDBServiceClient, *followerService) {
	t.Helper()
	c, follower := newFollowerCluster(t, ca, 5*time.Second, leader, leaderAddr)
	return c.client, follower
}

// newFollowerIngressWithTimeout is newFollowerIngress with the forward
// bound (replicaforward.Config.Timeout) set to timeout.
func newFollowerIngressWithTimeout(t *testing.T, ca *replicaforwardtest.CA, leader *fakeTarget, leaderAddr string, timeout time.Duration) (pb.QRDBServiceClient, *followerService) {
	t.Helper()
	c, follower := newFollowerCluster(t, ca, timeout, leader, leaderAddr)
	return c.client, follower
}

// newFollowerCluster is newFollowerIngress with the forward's timeout, and
// returns the forwarder too.
func newFollowerCluster(t *testing.T, ca *replicaforwardtest.CA, timeout time.Duration, leader *fakeTarget, leaderAddr string) (*fwdCluster, *followerService) {
	t.Helper()
	members := replicaforwardtest.Members{
		{NodeID: 3, Address: leader.raftAddr, APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolGRPC: leader.addr}},
	}
	ingressTLS := ca.TLS(t, "node-a")
	fwd := NewReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: timeout,
	}, ingressTLS)
	t.Cleanup(fwd.Close)
	authn := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		return h(auth.WithIdentity(ctx, &auth.Identity{Subject: "alice", TenantID: "acme"}), req)
	}
	follower := &followerService{leaderAddr: leaderAddr}
	addr := serveGRPC(t, ingressTLS, follower, authn, servedByUnary("node-a"), fwd.UnaryInterceptor())
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(ca.TLS(t, ""))))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return &fwdCluster{forwarder: fwd, client: pb.NewQRDBServiceClient(cc)}, follower
}

func TestReplicaForwardGRPC_NotLeaderForwardsToTheLeaderAsTheCaller(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := startTarget(t, ca, "node-3", "raft-leader")
	client, follower := newFollowerIngress(t, ca, leader, "raft-leader")

	if _, err := client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7}); err != nil {
		t.Fatalf("RemoveMember on a follower = %v; want the leader's answer", err)
	}
	if n := follower.calls.Load(); n != 1 {
		t.Fatalf("follower handler ran %d times; want 1", n)
	}
	seen := leader.lastSeen(t)
	if seen.verifyErr != nil || seen.subject != "alice" || seen.tenant != "acme" {
		t.Fatalf("leader saw %+v; want a verified assertion for alice/acme", seen)
	}
}

func TestReplicaForwardGRPC_NotLeaderRelaysTheLeadersOwnError(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := startTarget(t, ca, "node-3", "raft-leader")
	leader.setAnswer(func(context.Context) error {
		return status.Error(codes.FailedPrecondition, "replica 7 is not a member")
	})
	client, _ := newFollowerIngress(t, ca, leader, "raft-leader")

	_, err := client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("RemoveMember on a follower = %v; want the leader's FailedPrecondition relayed", err)
	}
}

// A leader may hold a membership change for up to
// service.MembershipLeaderWait while its shard elects, then answer the
// retryable "no raft leader known". The forward allows that wait on top of
// its own bound, so the follower relays the leader's answer instead of
// giving up at the forward bound and answering with its own refusal.
func TestReplicaForwardGRPC_NotLeaderWaitsOutTheLeadersElectionWait(t *testing.T) {
	const forwardBound = 300 * time.Millisecond
	ca := replicaforwardtest.NewCA(t)
	leader := startTarget(t, ca, "node-3", "raft-leader")
	leader.setAnswer(func(ctx context.Context) error {
		select {
		case <-time.After(3 * forwardBound):
		case <-ctx.Done():
			return ctx.Err()
		}
		return status.Error(codes.Unavailable, "service: shard 9: no raft leader known after 10s")
	})
	client, _ := newFollowerIngressWithTimeout(t, ca, leader, "raft-leader", forwardBound)

	_, err := client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 9, ReplicaId: 7})
	if status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), "no raft leader known") {
		t.Fatalf("RemoveMember on a follower = %v; want the leader's retryable Unavailable relayed after its election wait", err)
	}
}

func TestReplicaForwardGRPC_AForwardedNotLeaderIsNeverForwardedAgain(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := startTarget(t, ca, "node-3", "raft-leader")
	client, _ := newFollowerIngress(t, ca, leader, "raft-leader")

	ctx := metadata.AppendToOutgoingContext(context.Background(), forward.MetadataAssertion, "a", forward.MetadataSignature, "s")
	_, err := client.RemoveMember(ctx, &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7})
	if reason, _, ok := refusalFromStatus(status.Convert(err)); !ok || reason != replicaforward.ReasonNotLeader {
		t.Fatalf("a forwarded request = %v; want the follower's NotLeader refusal", err)
	}
	if n := leader.calls.Load(); n != 0 {
		t.Fatalf("a forwarded request was forwarded again (%d leader calls)", n)
	}
}

func TestReplicaForwardGRPC_NotLeaderNamingAnUnknownLeaderIsTheAnswer(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := startTarget(t, ca, "node-3", "raft-leader")

	for _, leaderAddr := range []string{"raft-unknown", ""} {
		client, _ := newFollowerIngress(t, ca, leader, leaderAddr)
		_, err := client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7})
		if reason, _, ok := refusalFromStatus(status.Convert(err)); !ok || reason != replicaforward.ReasonNotLeader {
			t.Fatalf("leader %q: RemoveMember = %v; want the follower's NotLeader refusal", leaderAddr, err)
		}
	}
	if n := leader.calls.Load(); n != 0 {
		t.Fatalf("an unresolvable leader was forwarded to (%d leader calls)", n)
	}
}

// assertLostLeaderAnswer fails unless err is the failure want of a forward
// the leader may have applied: no refusal reason and no leader hint, which
// would tell the caller to send the write again.
func assertLostLeaderAnswer(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("RemoveMember on a follower = %v; want %s", err, want)
	}
	if reason, md, ok := refusalFromStatus(status.Convert(err)); ok {
		t.Fatalf("RemoveMember on a follower = %v (%s %v); want no refusal", err, reason, md)
	}
}

// TestReplicaForwardGRPC_ALostLeaderAnswerIsNotTheRefusal: the leader took
// the write and its answer never came. The write may have been applied, so
// the follower answers the failure, once, and not that it is not the leader.
func TestReplicaForwardGRPC_ALostLeaderAnswerIsNotTheRefusal(t *testing.T) {
	for name, tc := range map[string]struct {
		lose    func(t *testing.T, leader *fakeTarget)
		timeout time.Duration
		want    codes.Code
	}{
		"connection dropped": {
			lose: func(_ *testing.T, leader *fakeTarget) {
				stop := leader.srv.Stop
				leader.setAnswer(func(ctx context.Context) error {
					go stop()
					<-ctx.Done()
					return nil
				})
			},
			timeout: 20 * time.Second,
			want:    codes.Unavailable,
		},
		"deadline passed": {
			lose: func(t *testing.T, leader *fakeTarget) {
				hold := make(chan struct{})
				t.Cleanup(func() { close(hold) })
				leader.setAnswer(func(context.Context) error { <-hold; return nil })
			},
			timeout: time.Second,
			want:    codes.DeadlineExceeded,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ca := replicaforwardtest.NewCA(t)
			leader := startTarget(t, ca, "node-3", "raft-leader")
			tc.lose(t, leader)
			c, _ := newFollowerCluster(t, ca, tc.timeout, leader, "raft-leader")
			c.awaitConnected(t, leader)

			_, err := c.client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7})
			assertLostLeaderAnswer(t, err, tc.want)
			if n := leader.calls.Load(); n != 1 {
				t.Fatalf("the leader was sent the write %d times; want once", n)
			}
		})
	}
}

// TestReplicaForwardGRPC_TheLeadersInterceptorRefusalIsTheAnswer: an
// interceptor of the leader's outside its served-by marker -- authentication,
// authorization -- refuses the forwarded caller. That is the leader's answer,
// with its own code, not this node's NOT_LEADER.
func TestReplicaForwardGRPC_TheLeadersInterceptorRefusalIsTheAnswer(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := &fakeTarget{raftAddr: "raft-leader"}
	refuse := func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		return nil, status.Error(codes.PermissionDenied, "alice may not remove members")
	}
	leader.addr = serveGRPC(t, ca.TLS(t, "node-3"), leader, refuse, servedByUnary("node-3"))
	client, _ := newFollowerIngress(t, ca, leader, "raft-leader")

	_, err := client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7})
	assertLostLeaderAnswer(t, err, codes.PermissionDenied)
}

// TestReplicaForwardGRPC_AnUnreachableLeaderIsTheRefusal: nothing was sent,
// so the follower's own refusal is the answer.
func TestReplicaForwardGRPC_AnUnreachableLeaderIsTheRefusal(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	c, _ := newFollowerCluster(t, ca, 200*time.Millisecond, &fakeTarget{raftAddr: "raft-leader", addr: replicaforwardtest.ClosedAddr(t)}, "raft-leader")

	_, err := c.client.RemoveMember(context.Background(), &pb.RemoveMemberRequest{ShardId: 1, ReplicaId: 7})
	reason, md, ok := refusalFromStatus(status.Convert(err))
	if !ok || reason != replicaforward.ReasonNotLeader || replicaforward.LeaderRaftAddr(md) != "raft-leader" {
		t.Fatalf("RemoveMember = %v; want the follower's NOT_LEADER refusal naming the leader", err)
	}
}
