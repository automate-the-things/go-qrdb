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

package mcp

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mcpclient "github.com/mark3labs/mcp-go/client"
	mcpgo "github.com/mark3labs/mcp-go/mcp"

	"github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward/replicaforwardtest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp/mcphttp"
)

// mcpTarget is a replica's MCP listener: the real server, authenticating a
// forwarded call by its on-behalf assertion against the node's user store,
// over a KV that answers with answer.
type mcpTarget struct {
	srv      *Server
	raftAddr string
	calls    atomic.Int32
	answer   atomic.Pointer[func(ctx context.Context) error]

	mu   sync.Mutex
	seen []string
}

// setAnswer sets how the target answers. The serve goroutine reads it, so a
// test may change it while the target serves.
func (mt *mcpTarget) setAnswer(answer func(context.Context) error) { mt.answer.Store(&answer) }

func startMCPTarget(t *testing.T, ca *replicaforwardtest.CA, nodeID, raftAddr string, opts ...mcpTargetOption) *mcpTarget {
	t.Helper()
	return startMCPTargetTLS(t, ca.TLS(t, nodeID), raftAddr, opts...)
}

// mcpTargetOption configures an mcpTarget before its server starts, so
// the handler reads the field without a race.
type mcpTargetOption func(*mcpTarget)

// withMCPAnswer sets the target's answer at construction.
func withMCPAnswer(answer func(context.Context) error) mcpTargetOption {
	return func(mt *mcpTarget) { mt.setAnswer(answer) }
}

// startMCPTargetTLS starts a target serving tlsCfg.
func startMCPTargetTLS(t *testing.T, tlsCfg *tls.Config, raftAddr string, opts ...mcpTargetOption) *mcpTarget {
	t.Helper()
	mt := &mcpTarget{raftAddr: raftAddr}
	for _, opt := range opts {
		opt(mt)
	}
	kv := newMockKVService()
	kv.putFn = func(ctx context.Context, _ string, _ []byte) error {
		mt.calls.Add(1)
		subject := ""
		if id := auth.IdentityFromContext(ctx); id != nil && authmw.IsOnBehalf(id) {
			subject = id.Subject
		}
		mt.mu.Lock()
		mt.seen = append(mt.seen, subject)
		mt.mu.Unlock()
		if answer := mt.answer.Load(); answer != nil {
			return (*answer)(ctx)
		}
		return nil
	}
	mw := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithUserService(authtest.NewBindingUsers()))
	mt.srv = NewServer(kv, nil, "127.0.0.1:0", WithTLS(tlsCfg), WithAuthMiddleware(mw))
	if err := mt.srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mt.srv.Stop)
	return mt
}

func (mt *mcpTarget) lastSeen(t *testing.T) string {
	t.Helper()
	mt.mu.Lock()
	defer mt.mu.Unlock()
	if len(mt.seen) == 0 {
		t.Fatal("the target saw no call")
	}
	return mt.seen[len(mt.seen)-1]
}

// mcpFwdCluster is an ingress node holding no replica -- a real listener
// whose KV refuses every write as a non-replica -- in front of the replicas.
type mcpFwdCluster struct {
	cache  *replicaforward.LeaderCache
	srv    *Server
	client *mcpclient.Client
}

func newMCPFwdCluster(t *testing.T, ca *replicaforwardtest.CA, timeout time.Duration, targets ...*mcpTarget) *mcpFwdCluster {
	t.Helper()
	refusal := &placement.NotAReplicaError{TenantID: authtest.BindingTenant, Database: "orders", ShardID: 42, NodeID: "node-a", LeaderReplicaID: 1}
	var members replicaforwardtest.Members
	for i, mt := range targets {
		refusal.Replicas = append(refusal.Replicas, placement.Replica{ReplicaID: uint64(i + 1), NodeID: "node-" + strconv.Itoa(i+1), RaftAddr: mt.raftAddr})
		members = append(members, cluster.Member{NodeID: uint64(i + 1), Address: mt.raftAddr,
			APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: mt.endpoint()}})
	}
	return newMCPIngress(t, ca, timeout, members, refusal)
}

// newMCPIngress starts the node a client reaches: a real listener whose KV
// refuses every write with refusal, and which resolves members.
func newMCPIngress(t *testing.T, ca *replicaforwardtest.CA, timeout time.Duration, members replicaforwardtest.Members, refusal error) *mcpFwdCluster {
	t.Helper()
	c := &mcpFwdCluster{cache: replicaforward.NewLeaderCache()}
	kv := newMockKVService()
	kv.putFn = func(context.Context, string, []byte) error { return refusal }
	caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
	mw := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller), authmw.WithUserService(authtest.NewBindingUsers()))
	c.srv = NewServer(kv, nil, "127.0.0.1:0", WithTLS(ca.TLS(t, "node-a")), WithAuthMiddleware(mw),
		WithReplicaForwarding(replicaforward.Config{Locator: replicaforward.NewLocator(members, c.cache, "raft-a", nil), RootCAs: ca.Pool, Timeout: timeout}))
	if err := c.srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.srv.Stop)
	c.client = dialMCP(t, c.srv.Addr(), &http.Client{Transport: &http.Transport{TLSClientConfig: ca.TLS(t, "")}})
	return c
}

// awaitConnected leaves the forwarder holding an idle connection to target,
// so a forward to it starts with its session rather than a handshake. A
// handshake slower than the connect budget leaves the target unreachable,
// with nothing sent, and the forward rightly goes on to the next replica.
func (c *mcpFwdCluster) awaitConnected(t *testing.T, target *mcpTarget) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+target.endpoint()+"/", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: c.srv.forwarder.base}
	// Each attempt has the same connect budget a forward has; a loaded
	// machine may need more than one.
	for {
		resp, err := client.Do(req)
		if err == nil {
			// A body read to EOF has returned the connection to the pool.
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			return
		}
		if ctx.Err() != nil {
			t.Fatalf("the forwarder opened no connection to %s: %v", target.endpoint(), err)
		}
	}
}

// endpoint is the target's MCP endpoint as a member record names it; a
// target that was never started has a closed one.
func (mt *mcpTarget) endpoint() string {
	if mt.srv == nil {
		return mt.raftAddr
	}
	return mt.srv.Addr()
}

func dialMCP(t *testing.T, addr string, hc *http.Client) *mcpclient.Client {
	t.Helper()
	client := mcpclient.NewClient(mcphttp.New("https://"+addr+"/mcp", hc))
	t.Cleanup(func() { _ = client.Close() })
	ctx := callCtx(t)
	if err := client.Start(ctx); err != nil {
		t.Fatal(err)
	}
	init := mcpgo.InitializeRequest{}
	init.Params.ProtocolVersion = mcpgo.LATEST_PROTOCOL_VERSION
	init.Params.ClientInfo = mcpgo.Implementation{Name: "replica-forward-test", Version: "1"}
	if _, err := client.Initialize(ctx, init); err != nil {
		t.Fatalf("initialize: %v", err)
	}
	return client
}

func putCall(t *testing.T, client *mcpclient.Client) *mcpgo.CallToolResult {
	t.Helper()
	req := mcpgo.CallToolRequest{}
	req.Params.Name = "qrdb_put"
	req.Params.Arguments = map[string]any{"key": "k1", "value": base64.StdEncoding.EncodeToString([]byte("v1")), "database": "orders"}
	res, err := client.CallTool(callCtx(t), req)
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	return res
}

func forwardedTo(res *mcpgo.CallToolResult) string {
	if res.Meta == nil {
		return ""
	}
	v, _ := res.Meta.AdditionalFields[replicaforward.MetadataForwardedTo].(string)
	return v
}

// mcpRefusal decodes res as the NOT_A_REPLICA refusal.
func mcpRefusal(t *testing.T, res *mcpgo.CallToolResult) *placement.NotAReplicaError {
	t.Helper()
	p, ok := wire.DecodeErrorPayload(res.StructuredContent)
	if !res.IsError || !ok || p.Reason != replicaforward.ReasonNotAReplica || p.Code != wire.CodeUnavailable {
		t.Fatalf("result %+v (%+v); want the NOT_A_REPLICA refusal", res, p)
	}
	refusal, err := replicaforward.ParseNotAReplica(p.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	return refusal
}

// fixedCeremonyService is a service.CeremonyServicer double that answers
// every call with a fixed result or error.
type fixedCeremonyService struct {
	result *service.CeremonyInitResult
	err    error
}

func (f fixedCeremonyService) CeremonyInitialize(context.Context, ceremony.CeremonyCA, *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	return f.result, f.err
}

func (f fixedCeremonyService) CeremonySignCSR(context.Context, string, string, string, string) (*service.CeremonySignCSRResult, error) {
	return nil, f.err
}

func (f fixedCeremonyService) CeremonyStatus(context.Context) (*service.CeremonyStatusInfo, error) {
	return nil, f.err
}

// TestReplicaForwardMCP_CeremonyInitializeForwardsOnAdminCredentialNotLeaderError
// is the node-parity regression guard (owner ruling 2026-10-06): the admin-
// credential step of qrdb_ceremony_initialize must run on the system shard's
// leader (service.CeremonyServiceWithLeaderGate); a follower forwards the
// identical call to the leader through the SAME session machinery the
// per-database NotAReplicaError path uses, rather than answering its own
// refusal.
func TestReplicaForwardMCP_CeremonyInitializeForwardsOnAdminCredentialNotLeaderError(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)

	leaderMW := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithUserService(authtest.NewBindingUsers()))
	leader := NewServer(newMockKVService(), nil, "127.0.0.1:0", WithTLS(ca.TLS(t, "node-1")), WithAuthMiddleware(leaderMW),
		WithCeremonyService(fixedCeremonyService{result: &service.CeremonyInitResult{SPKIPin: "leader-answered"}}))
	if err := leader.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(leader.Stop)

	cache := replicaforward.NewLeaderCache()
	members := replicaforwardtest.Members{
		{NodeID: 1, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: leader.Addr()}},
	}
	caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
	ingressMW := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller), authmw.WithUserService(authtest.NewBindingUsers()))
	ingress := NewServer(newMockKVService(), nil, "127.0.0.1:0", WithTLS(ca.TLS(t, "node-a")), WithAuthMiddleware(ingressMW),
		WithCeremonyService(fixedCeremonyService{err: &service.AdminCredentialNotLeaderError{LeaderAddress: "raft-leader"}}),
		WithReplicaForwarding(replicaforward.Config{Locator: replicaforward.NewLocator(members, cache, "raft-a", nil), RootCAs: ca.Pool, Timeout: 5 * time.Second}))
	if err := ingress.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ingress.Stop)

	client := dialMCP(t, ingress.Addr(), &http.Client{Transport: &http.Transport{TLSClientConfig: ca.TLS(t, "")}})
	req := mcpgo.CallToolRequest{}
	req.Params.Name = "qrdb_ceremony_initialize"
	req.Params.Arguments = map[string]any{"admin_generate": true}
	res, err := client.CallTool(callCtx(t), req)
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if res.IsError {
		t.Fatalf("result = %+v; want the leader's success", res)
	}
	if text := resultText(t, res); !strings.Contains(text, "leader-answered") {
		t.Fatalf("result text = %q; want the leader's spki_pin", text)
	}
}

// TestForwardToLeader_EmptyLeaderAddressDoesNotForward proves forwardToLeader
// refuses to forward when the refusal names no leader at all.
func TestForwardToLeader_EmptyLeaderAddressDoesNotForward(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	f := newReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(replicaforwardtest.Members{}, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: time.Second,
	}, ca.TLS(t, "node-a"))
	defer f.close()

	if _, _, ok := f.forwardToLeader(context.Background(), mcpgo.CallToolRequest{}, ""); ok {
		t.Fatal("forwardToLeader forwarded with an empty leader address")
	}
}

// TestForwardToLeader_UnresolvableLeaderDoesNotForward proves forwardToLeader
// falls back when the named leader has no member record.
func TestForwardToLeader_UnresolvableLeaderDoesNotForward(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	f := newReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(replicaforwardtest.Members{}, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: time.Second,
	}, ca.TLS(t, "node-a"))
	defer f.close()

	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	if _, _, ok := f.forwardToLeader(ctx, mcpgo.CallToolRequest{}, "raft-unknown"); ok {
		t.Fatal("forwardToLeader forwarded to a leader with no member record")
	}
}

// notLeaderStore is a role store's KV whose node loses the lead of its shard:
// it refuses what follows a hook's write as a former leader does. Its role
// stores rename with single keys.
type notLeaderStore struct {
	*kvstore.MemoryKVStore
	refusal error
	// swap is the answer to a CompareAndSwap, after the write when lands.
	swap  error
	lands bool
	// refuseReads and refuseRemovals are what the node refuses from the
	// first CompareAndSwap on.
	refuseReads, refuseRemovals bool
	swapped                     atomic.Bool
}

func (s *notLeaderStore) HasGuardedBatch() bool { return false }

func (s *notLeaderStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	s.swapped.Store(true)
	if s.lands {
		if applied, err := s.MemoryKVStore.CompareAndSwap(ctx, key, expected, next); err != nil || !applied || s.swap == nil {
			return applied, err
		}
	}
	return false, s.swap
}

func (s *notLeaderStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	if s.refuseRemovals {
		return false, &kvstore.NotAppliedError{Err: s.refusal}
	}
	return s.MemoryKVStore.CompareAndDelete(ctx, key, expected)
}

func (s *notLeaderStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.refuseReads && s.swapped.Load() {
		return nil, s.refusal
	}
	return s.MemoryKVStore.Get(ctx, key)
}

// TestReplicaForwardMCP_RoleUpdateIsForwardedOnlyWhenItsWriteWasRefused: a
// role update goes to the leader when the node refused its write. An update
// that wrote something, or may have, is answered here, whatever a later step
// of it met, and the answer still tells the reader what that was.
func TestReplicaForwardMCP_RoleUpdateIsForwardedOnlyWhenItsWriteWasRefused(t *testing.T) {
	refusal := &service.NotLeaderError{ShardID: 1, LeaderID: 3, LeaderAddress: "raft-leader"}
	refused := &kvstore.NotAppliedError{Err: refusal}
	lost := &service.ProposeError{Err: errors.New("the answer was lost")}

	for name, tc := range map[string]struct {
		store     *notLeaderStore
		rename    bool
		forwarded int32
	}{
		"the write is refused":                       {store: &notLeaderStore{swap: refused}, forwarded: 1},
		"the rename's write is refused":              {store: &notLeaderStore{swap: refused}, rename: true, forwarded: 1},
		"the answer is lost, the read-back refused":  {store: &notLeaderStore{swap: lost, lands: true, refuseReads: true}},
		"the rename stands, its clean-up is refused": {store: &notLeaderStore{lands: true, refuseRemovals: true}, rename: true},
		"the rename's claim cannot be given back":    {store: &notLeaderStore{swap: refused, refuseRemovals: true}, rename: true},
	} {
		t.Run(name, func(t *testing.T) {
			ca := replicaforwardtest.NewCA(t)
			var forwarded atomic.Int32
			leaderMW := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithUserService(authtest.NewBindingUsers()))
			leader := NewServer(newMockKVService(), nil, "127.0.0.1:0", WithTLS(ca.TLS(t, "node-3")), WithAuthMiddleware(leaderMW),
				WithUserService(&mockUserService{}), WithRoleService(&mockRoleService{updateRoleFn: func(_ context.Context, req *role.UpdateRoleRequest) (*role.Role, error) {
					forwarded.Add(1)
					return &role.Role{ID: req.ID}, nil
				}}))
			if err := leader.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(leader.Stop)

			tc.store.MemoryKVStore, tc.store.refusal = kvstore.NewMemoryKVStore(), refusal
			roles, err := role.NewStore(tc.store)
			if err != nil {
				t.Fatal(err)
			}
			r, err := roles.CreateRole(context.Background(), &role.CreateRoleRequest{
				Name: "a", TenantID: authtest.BindingTenant, Permissions: []permission.Permission{permission.KVGet},
			})
			if err != nil {
				t.Fatal(err)
			}

			members := replicaforwardtest.Members{
				{NodeID: 3, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: leader.Addr()}},
			}
			caller := authtest.NewFixedAuthenticator(&auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant})
			mw := authmw.New(&guardMCPAllowAuthorizer{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(caller), authmw.WithUserService(authtest.NewBindingUsers()))
			ingress := NewServer(newMockKVService(), nil, "127.0.0.1:0", WithTLS(ca.TLS(t, "node-a")), WithAuthMiddleware(mw),
				WithUserService(&mockUserService{}), WithRoleService(roles),
				WithReplicaForwarding(replicaforward.Config{Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil), RootCAs: ca.Pool, Timeout: 5 * time.Second}))
			if err := ingress.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ingress.Stop)

			req := mcpgo.CallToolRequest{}
			req.Params.Name = "qrdb_role_update"
			args := map[string]any{"id": r.ID, "permissions": string(permission.KVPut)}
			if tc.rename {
				args["name"] = "b"
			}
			req.Params.Arguments = args
			client := dialMCP(t, ingress.Addr(), &http.Client{Transport: &http.Transport{TLSClientConfig: ca.TLS(t, "")}})
			res, err := client.CallTool(callCtx(t), req)

			if n := forwarded.Load(); n != tc.forwarded {
				t.Errorf("the leader was sent the update %d times, want %d", n, tc.forwarded)
			}
			if tc.forwarded > 0 {
				if err != nil || res.IsError {
					t.Errorf("CallTool = %+v, %v, want the leader's answer", res, err)
				}
				return
			}
			var answer string
			switch {
			case err != nil:
				answer = err.Error()
			case res.IsError:
				answer = resultText(t, res)
			default:
				t.Fatalf("CallTool = %+v, want the update's own error", res)
			}
			if !strings.Contains(answer, "not leader") {
				t.Errorf("answer %q does not say what the later step met", answer)
			}
		})
	}
}

// TestForwardToLeader_NoMCPEndpointDoesNotForward proves forwardToLeader
// falls back when the leader's member record advertises no MCP endpoint.
func TestForwardToLeader_NoMCPEndpointDoesNotForward(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	members := replicaforwardtest.Members{
		{NodeID: 1, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolGRPC: "127.0.0.1:1"}},
	}
	f := newReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: time.Second,
	}, ca.TLS(t, "node-a"))
	defer f.close()

	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	if _, _, ok := f.forwardToLeader(ctx, mcpgo.CallToolRequest{}, "raft-leader"); ok {
		t.Fatal("forwardToLeader forwarded to a leader with no MCP endpoint")
	}
}

// TestForwardToLeader_UnreachableLeaderDoesNotForward proves forwardToLeader
// falls back when the leader's member record resolves but nothing answers.
func TestForwardToLeader_UnreachableLeaderDoesNotForward(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	members := replicaforwardtest.Members{
		{NodeID: 1, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: replicaforwardtest.ClosedAddr(t)}},
	}
	f := newReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: 200 * time.Millisecond,
	}, ca.TLS(t, "node-a"))
	defer f.close()

	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	if _, _, ok := f.forwardToLeader(ctx, mcpgo.CallToolRequest{}, "raft-leader"); ok {
		t.Fatal("forwardToLeader forwarded to an unreachable leader")
	}
}

// Every forwarded request carries a freshly signed on-behalf assertion, so
// a peer's redirect is never followed (GO-2026-6911): both the replica
// forward and the leader forward fail, and the host the Location names sees
// no request at all.
func TestReplicaForwardMCP_ARedirectIsNeverFollowed(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	var leaked, signed atomic.Int32
	elsewhere := startTLSPeer(t, ca.TLS(t, "node-2"), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked.Add(1)
		if r.Header.Get(forward.HeaderAssertion) != "" || r.Header.Get(forward.HeaderSignature) != "" {
			signed.Add(1)
		}
	}))
	var redirected atomic.Int32
	peer := startTLSPeer(t, ca.TLS(t, "node-1"), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Add(1)
		http.Redirect(w, r, "https://"+elsewhere+"/mcp", http.StatusTemporaryRedirect)
	}))
	members := replicaforwardtest.Members{
		{NodeID: 1, Address: "raft-leader", APIEndpoints: map[cluster.APIProtocol]string{cluster.APIProtocolMCP: peer}},
	}
	f := newReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(members, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: 2 * time.Second,
	}, ca.TLS(t, "node-a"))
	defer f.close()

	caller := &auth.Identity{Subject: "alice", TenantID: "acme"}
	req := mcpgo.CallToolRequest{}
	req.Params.Name = "qrdb_put"
	if res, sent, err := f.call(callCtx(t), peer, caller, req); !errors.Is(err, errForwardRedirect) || sent {
		t.Fatalf("call followed a redirect: result %+v, sent %v, err %v", res, sent, err)
	}
	if _, _, ok := f.forwardToLeader(auth.WithIdentity(callCtx(t), caller), req, "raft-leader"); ok {
		t.Fatal("forwardToLeader followed a redirect")
	}
	if redirected.Load() < 2 {
		t.Fatalf("the peer saw %d requests; want both forwards to reach it", redirected.Load())
	}
	if n := leaked.Load(); n != 0 {
		t.Fatalf("the redirect's target received %d requests (%d signed)", n, signed.Load())
	}
}

// TestForwardToLeader_StalledLeaderLookupDoesNotForward proves the forward
// timeout bounds the leader lookup as well as the call: a member-record read
// that never completes, under a caller context with no deadline, falls back
// within the timeout instead of holding the call open forever.
func TestForwardToLeader_StalledLeaderLookupDoesNotForward(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	f := newReplicaForwarder(replicaforward.Config{
		Locator: replicaforward.NewLocator(replicaforwardtest.StalledMembers{}, replicaforward.NewLeaderCache(), "raft-a", nil),
		RootCAs: ca.Pool,
		Timeout: 100 * time.Millisecond,
	}, ca.TLS(t, "node-a"))
	defer f.close()

	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: "acme"})
	done := make(chan bool, 1)
	go func() {
		_, _, ok := f.forwardToLeader(ctx, mcpgo.CallToolRequest{}, "raft-leader")
		done <- ok
	}()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("forwardToLeader forwarded with no member records")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("forwardToLeader did not return: the leader lookup is not bounded by the forward timeout")
	}
}

func TestReplicaForwardMCP_ForwardsAsTheCallerAndRelaysTheAnswer(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	b := startMCPTarget(t, ca, "node-1", "raft-b")
	c := newMCPFwdCluster(t, ca, 5*time.Second, b)

	res := putCall(t, c.client)
	if res.IsError || forwardedTo(res) != "1" {
		t.Fatalf("result %+v; want the replica's success, forwarded to replica 1", res)
	}
	if got, want := b.lastSeen(t), auth.UserSubject(authtest.UserInBindingTenant); got != want {
		t.Fatalf("the target ran the call as %q; want alice's user id %q, on-behalf", got, want)
	}
	if l, ok := c.cache.Get(42); !ok || l.RaftAddr != "raft-b" {
		t.Fatalf("cache = %+v, %v; want the replica that served", l, ok)
	}
}

func TestReplicaForwardMCP_NotLeaderRetriesTheNamedLeader(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	b := startMCPTarget(t, ca, "node-1", "raft-b")
	cc := startMCPTarget(t, ca, "node-2", "raft-c")
	b.setAnswer(func(context.Context) error {
		return &service.NotLeaderError{ShardID: 42, LeaderID: 2, LeaderAddress: "raft-c"}
	})
	c := newMCPFwdCluster(t, ca, 5*time.Second, b, cc)

	if res := putCall(t, c.client); res.IsError || forwardedTo(res) != "2" {
		t.Fatalf("result %+v; want the named leader's", res)
	}
	if b.calls.Load() != 1 || cc.calls.Load() != 1 {
		t.Fatalf("calls b=%d c=%d; want one each", b.calls.Load(), cc.calls.Load())
	}
}

func TestReplicaForwardMCP_UnreachableRetriesTheNextReplica(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	dead := &mcpTarget{raftAddr: replicaforwardtest.ClosedAddr(t)}
	cc := startMCPTarget(t, ca, "node-2", "raft-c")
	c := newMCPFwdCluster(t, ca, 5*time.Second, dead, cc)

	if res := putCall(t, c.client); res.IsError || forwardedTo(res) != "2" || cc.calls.Load() != 1 {
		t.Fatalf("result %+v after %d calls to the next replica; want it served there", res, cc.calls.Load())
	}
}

func TestReplicaForwardMCP_AFailureAfterSendingIsNotRetried(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	// The target holds the call until the test ends, not until its request
	// context does: the forwarder gives up by closing the connection, which
	// ends that context while the connection may still carry an answer, and
	// an answer written then would be the target's own, relayed.
	hold := make(chan struct{})
	b := startMCPTarget(t, ca, "node-1", "raft-b", withMCPAnswer(func(context.Context) error { <-hold; return nil }))
	// Registered after b starts, so it runs before b's server closes.
	t.Cleanup(func() { close(hold) })
	cc := startMCPTarget(t, ca, "node-2", "raft-c")
	c := newMCPFwdCluster(t, ca, 500*time.Millisecond, b, cc)
	c.awaitConnected(t, b)

	res := putCall(t, c.client)
	if b.calls.Load() != 1 {
		t.Fatalf("the forward never reached the target (result %+v)", res)
	}
	p, ok := wire.DecodeErrorPayload(res.StructuredContent)
	if !res.IsError || !ok || p.Reason == replicaforward.ReasonNotAReplica {
		t.Fatalf("result %+v (%+v); want the failure, not the refusal", res, p)
	}
	if cc.calls.Load() != 0 {
		t.Fatalf("a call that may have run was sent again (%d)", cc.calls.Load())
	}
}

func TestReplicaForwardMCP_TheTargetsErrorIsTheAnswer(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	b := startMCPTarget(t, ca, "node-1", "raft-b")
	b.setAnswer(func(context.Context) error { return &service.KeyNotFoundError{Key: "k1"} })
	c := newMCPFwdCluster(t, ca, 5*time.Second, b)

	res := putCall(t, c.client)
	if p, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || p.Code != wire.CodeNotFound || forwardedTo(res) != "1" {
		t.Fatalf("result %+v (%+v); want the replica's not found", res, p)
	}
}

// A replica whose first handshakes fail, as one restarting or loaded does,
// is reconnected to until one passes: its answer is the answer, not this
// node's refusal.
func TestReplicaForwardMCP_AReconnectingReplicaIsWaitedOn(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	refusing, offered := replicaforwardtest.RefuseHandshakes(ca.TLS(t, "node-1"), 2)
	b := startMCPTargetTLS(t, refusing, "raft-b")
	b.setAnswer(func(context.Context) error { return &service.KeyNotFoundError{Key: "k1"} })
	c := newMCPFwdCluster(t, ca, 5*time.Second, b)

	res := putCall(t, c.client)
	if p, ok := wire.DecodeErrorPayload(res.StructuredContent); !res.IsError || !ok || p.Code != wire.CodeNotFound || forwardedTo(res) != "1" {
		t.Fatalf("result %+v (%+v); want the reconnecting replica's not found", res, p)
	}
	if got := offered.Load(); got < 3 {
		t.Fatalf("handshakes offered = %d; want two refused, then one that passed", got)
	}
	if got := b.calls.Load(); got != 1 {
		t.Fatalf("replica served %d calls; want one", got)
	}
}

func TestReplicaForwardMCP_EveryReplicaRefusingIsTheRefusal(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	refuse := func(context.Context) error {
		return &placement.NotAReplicaError{TenantID: authtest.BindingTenant, Database: "orders", NodeID: "node-x"}
	}
	b := startMCPTarget(t, ca, "node-1", "raft-b")
	cc := startMCPTarget(t, ca, "node-2", "raft-c")
	b.setAnswer(refuse)
	cc.setAnswer(refuse)
	c := newMCPFwdCluster(t, ca, 5*time.Second, b, cc)
	if got := mcpRefusal(t, putCall(t, c.client)); got.NodeID != "node-a" || len(got.Replicas) != 2 {
		t.Fatalf("refusal = %+v; want the ingress node's, with its replica set", got)
	}
}

// TestReplicaForwardMCP_AForwardedCallIsNeverForwardedAgain: a call a
// cluster node forwarded here is answered with the refusal, not forwarded.
func TestReplicaForwardMCP_AForwardedCallIsNeverForwardedAgain(t *testing.T) {
	ca := replicaforwardtest.NewCA(t)
	b := startMCPTarget(t, ca, "node-1", "raft-b")
	c := newMCPFwdCluster(t, ca, 5*time.Second, b)

	nodeTLS := ca.TLS(t, "node-x")
	key, nodeID := forward.NodeIdentity(nodeTLS)
	rt := &onBehalfTransport{base: &http.Transport{TLSClientConfig: nodeTLS}, caller: &auth.Identity{Subject: "alice", TenantID: authtest.BindingTenant}, key: key, nodeID: nodeID}
	forwarded := dialMCP(t, c.srv.Addr(), &http.Client{Transport: rt})
	mcpRefusal(t, putCall(t, forwarded))
	if b.calls.Load() != 0 {
		t.Fatalf("a forwarded call was forwarded again (%d target calls)", b.calls.Load())
	}
}

func TestClassifyMCPAnswer(t *testing.T) {
	refusal := func(err error) *mcpgo.CallToolResult { return classifiedToolError("qrdb_put", err) }
	for name, tc := range map[string]struct {
		res     *mcpgo.CallToolResult
		refused bool
		outcome replicaforward.Outcome
	}{
		"success":         {res: mcpgo.NewToolResultText("ok")},
		"not a replica":   {res: refusal(&placement.NotAReplicaError{}), refused: true, outcome: replicaforward.NotAReplica},
		"not leader":      {res: refusal(&service.NotLeaderError{LeaderAddress: "x"}), refused: true, outcome: replicaforward.NotLeader},
		"another failure": {res: refusal(errors.New("sealed"))},
		"uncoded":         {res: mcpgo.NewToolResultError("key is required")},
	} {
		out, refused := classifyMCPAnswer(tc.res)
		if refused != tc.refused || (refused && out.Outcome != tc.outcome) {
			t.Errorf("%s: classify = %+v, %v", name, out, refused)
		}
	}
	if isToolCall([]byte(`{"method":"initialize"}`)) || !isToolCall([]byte(`{"method":"tools/call"}`)) || isToolCall([]byte("{")) {
		t.Fatal("isToolCall misread a request")
	}
}
