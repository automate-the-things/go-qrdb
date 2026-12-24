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

package mcp

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/internal/tlstest"
	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// mcpLeader is the system shard's leader: a real MCP server whose admin
// service accepts every member removal and records who asked for it.
type mcpLeader struct {
	srv    *Server
	calls  atomic.Int32
	caller atomic.Value // string: the subject the leader authorized
}

func startMCPLeader(t *testing.T, ca *replicaforwardtest.CA) *mcpLeader {
	t.Helper()
	l := &mcpLeader{}
	admin := &mockAdminService{removeMemberFn: func(ctx context.Context, _, _ uint64) error {
		l.calls.Add(1)
		if id := auth.IdentityFromContext(ctx); id != nil {
			l.caller.Store(id.Subject)
		}
		return nil
	}}
	mw := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithUserService(authtest.NewBindingUsers()))
	l.srv = NewServer(newMockKVService(), admin, "127.0.0.1:0", WithTLS(tlstest.Rebuild(t, ca.TLS(t, "node-3"))), WithAuthMiddleware(mw))
	if err := l.srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.srv.Stop)
	return l
}

// startMCPFollower serves a follower of the system shard: its admin service
// refuses every member removal with *service.NotLeaderError naming
// leaderAddr, and leader, at raft-leader, is the one member it can resolve.
func startMCPFollower(t *testing.T, ca *replicaforwardtest.CA, leader *mcpLeader, leaderAddr string) *Server {
	t.Helper()
	members := replicaforwardtest.Members{
		{NodeID: 3, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: leader.srv.Addr()}},
	}
	admin := &mockAdminService{removeMemberFn: func(context.Context, uint64, uint64) error {
		return &service.NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: leaderAddr}
	}}
	caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
	mw := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller), authmw.WithUserService(authtest.NewBindingUsers()))
	follower := NewServer(newMockKVService(), admin, "127.0.0.1:0", WithTLS(tlstest.Rebuild(t, ca.TLS(t, "node-a"))), WithAuthMiddleware(mw),
		WithReplicaForwarding(replicaforward.Config{Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil), RootCAs: ca.Pool, Timeout: 5 * time.Second}))
	if err := follower.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(follower.Stop)
	return follower
}

func callRemoveMember(t *testing.T, ca *replicaforwardtest.CA, srv *Server) (*mcpgo.CallToolResult, error) {
	t.Helper()
	client := dialMCP(t, srv.Addr(), &http.Client{Transport: &http.Transport{TLSClientConfig: ca.TLS(t, "")}})
	req := mcpgo.CallToolRequest{}
	req.Params.Name = "qrdb_remove_member"
	req.Params.Arguments = map[string]any{"shard_id": 1, "replica_id": 7}
	return client.CallTool(callCtx(t), req)
}

func TestReplicaForwardMCP_NotLeaderForwardsToTheLeaderAsTheCaller(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := startMCPLeader(t, ca)
	follower := startMCPFollower(t, ca, leader, "raft-leader")

	res, err := callRemoveMember(t, ca, follower)
	if err != nil {
		t.Fatalf("qrdb_remove_member on a follower: %v; want the leader's answer", err)
	}
	if res.IsError {
		t.Fatalf("result = %+v; want the leader's success", res)
	}
	if n := leader.calls.Load(); n != 1 {
		t.Fatalf("leader removed %d members; want 1", n)
	}
	// The caller resolved to alice's account, so the leader sees her user id.
	want := auth.UserSubject(authtest.UserInBindingTenant)
	if got, _ := leader.caller.Load().(string); got != want {
		t.Fatalf("leader authorized %q; want the original caller alice's user id %q", got, want)
	}
}

func TestReplicaForwardMCP_NotLeaderNamingAnUnknownLeaderIsTheAnswer(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	leader := startMCPLeader(t, ca)

	for _, leaderAddr := range []string{"raft-unknown", ""} {
		follower := startMCPFollower(t, ca, leader, leaderAddr)
		res, err := callRemoveMember(t, ca, follower)
		var answer string
		switch {
		case err != nil:
			answer = err.Error()
		case res.IsError:
			answer = resultText(t, res)
		default:
			t.Fatalf("leader %q: qrdb_remove_member succeeded; want the follower's own NotLeader refusal", leaderAddr)
		}
		if !strings.Contains(answer, "not leader") {
			t.Fatalf("leader %q: answer %q; want the follower's own NotLeader refusal", leaderAddr, answer)
		}
	}
	if n := leader.calls.Load(); n != 0 {
		t.Fatalf("an unresolvable leader was forwarded to (%d leader calls)", n)
	}
}

// newMCPFollowerOf starts a follower whose KV refuses every write naming
// leader, the one member it can resolve.
func newMCPFollowerOf(t *testing.T, ca *replicaforwardtest.CA, timeout time.Duration, leader *mcpTarget) *mcpFwdCluster {
	t.Helper()
	members := replicaforwardtest.Members{{NodeID: 3, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: leader.endpoint()}}}
	return newMCPIngress(t, ca, timeout, members, &service.NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: "raft-leader"})
}

// TestReplicaForwardMCP_ALostLeaderAnswerIsNotTheRefusal: the leader took the
// call and its answer never came. The write may have been applied, so the
// follower answers the failure, once, with no NOT_LEADER reason and no leader
// hint, which would tell the caller to make the call again.
func TestReplicaForwardMCP_ALostLeaderAnswerIsNotTheRefusal(t *testing.T) {
	for name, tc := range map[string]struct {
		lose    func(t *testing.T, leader *mcpTarget)
		timeout time.Duration
		want    wire.Code
	}{
		"connection dropped": {
			lose: func(_ *testing.T, leader *mcpTarget) {
				drop := leader.srv.httpSrv.Close
				leader.setAnswer(func(context.Context) error { return drop() })
			},
			timeout: 20 * time.Second,
			want:    wire.CodeUnavailable,
		},
		"deadline passed": {
			lose: func(t *testing.T, leader *mcpTarget) {
				hold := make(chan struct{})
				t.Cleanup(func() { close(hold) })
				leader.setAnswer(func(context.Context) error { <-hold; return nil })
			},
			timeout: time.Second,
			want:    wire.CodeDeadlineExceeded,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ca := replicaforwardtest.NewCA(t)
			leader := startMCPTarget(t, ca, "node-3", "raft-leader")
			tc.lose(t, leader)
			c := newMCPFollowerOf(t, ca, tc.timeout, leader)
			c.awaitConnected(t, leader)

			res := putCall(t, c.client)
			p, ok := wire.DecodeErrorPayload(res.StructuredContent)
			if !res.IsError || !ok || p.Code != tc.want {
				t.Fatalf("result %+v (%+v); want code %d", res, p, tc.want)
			}
			if p.Reason != "" || replicaforward.LeaderRaftAddr(p.Metadata) != "" {
				t.Fatalf("result %+v; want no refusal reason and no leader hint", p)
			}
			if n := leader.calls.Load(); n != 1 {
				t.Fatalf("the leader was sent the call %d times; want once", n)
			}
		})
	}
}

// TestReplicaForwardMCP_AnUnreachableLeaderIsTheRefusal: nothing was sent, so
// the follower's own refusal, naming the leader, is the answer.
func TestReplicaForwardMCP_AnUnreachableLeaderIsTheRefusal(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	c := newMCPFollowerOf(t, ca, 200*time.Millisecond, &mcpTarget{raftAddr: replicaforwardtest.ClosedAddr(t)})

	res := putCall(t, c.client)
	p, ok := wire.DecodeErrorPayload(res.StructuredContent)
	if !res.IsError || !ok || p.Reason != replicaforward.ReasonNotLeader || replicaforward.LeaderRaftAddr(p.Metadata) != "raft-leader" {
		t.Fatalf("result %+v (%+v); want the NOT_LEADER refusal naming the leader", res, p)
	}
}
