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
	"errors"
	"fmt"
	"testing"
	"time"

	mcpapi "github.com/jeremyhahn/go-qrdb/pkg/api/mcp"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// membershipAdmin is the mock admin service grown the optional membership
// interfaces the MCP tools type-assert for. Each verb records its arguments
// as one line in calls, and refuses with refuse when it is set, so a test
// sees exactly what crossed the wire and how a refusal comes back.
type membershipAdmin struct {
	*mockAdminService
	calls   []string
	refuse  error
	pending []*service.PendingJoinRequest
}

var (
	_ service.MemberPromoter         = (*membershipAdmin)(nil)
	_ service.LeaderTransferrer      = (*membershipAdmin)(nil)
	_ service.ClusterJoinTokenMinter = (*membershipAdmin)(nil)
	_ service.JoinRequestReviewer    = (*membershipAdmin)(nil)
	_ service.ObserverMemberAdder    = (*membershipAdmin)(nil)
	_ service.JoinIdentityRetirer    = (*membershipAdmin)(nil)
	_ service.SystemNodeSetter       = (*membershipAdmin)(nil)
)

func (m *membershipAdmin) record(format string, args ...any) error {
	m.calls = append(m.calls, fmt.Sprintf(format, args...))
	return m.refuse
}

func (m *membershipAdmin) PromoteMember(_ context.Context, shardID, replicaID uint64) error {
	return m.record("promote %d %d", shardID, replicaID)
}

func (m *membershipAdmin) TransferLeadership(_ context.Context, shardID, target uint64) error {
	return m.record("transfer %d %d", shardID, target)
}

func (m *membershipAdmin) MintJoinToken(_ context.Context, nodeID string, ttl time.Duration, systemNode bool) (string, time.Time, error) {
	if err := m.record("mint %s %s %t", nodeID, ttl, systemNode); err != nil {
		return "", time.Time{}, err
	}
	return "join-token", time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC), nil
}

func (m *membershipAdmin) ListPendingJoinRequests(context.Context) ([]*service.PendingJoinRequest, error) {
	if err := m.record("list"); err != nil {
		return nil, err
	}
	return m.pending, nil
}

func (m *membershipAdmin) ApproveJoinRequest(_ context.Context, id, nodeID string, systemNode bool) error {
	return m.record("approve %s %s %t", id, nodeID, systemNode)
}

func (m *membershipAdmin) SetSystemNode(_ context.Context, replicaID uint64, systemNode bool) error {
	return m.record("system-node %d %t", replicaID, systemNode)
}

func (m *membershipAdmin) RejectJoinRequest(_ context.Context, id, reason string) error {
	return m.record("reject %s %q", id, reason)
}

func (m *membershipAdmin) AddObserverMember(_ context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	return m.record("observer %d %d %s %s", shardID, replicaID, raftAddr, identity)
}

func (m *membershipAdmin) RetireJoinIdentity(_ context.Context, nodeID, reason string) error {
	return m.record("retire %s %q", nodeID, reason)
}

// connectMembership connects a Transport to the real MCP server over admin.
func connectMembership(t *testing.T, admin *membershipAdmin) *Transport {
	t.Helper()
	srv := mcpapi.NewServer(newMockKVService(), admin, ":0")
	tr, err := NewInProcess(srv.MCPServer())
	if err != nil {
		t.Fatalf("NewInProcess: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func TestMCP_Membership_EveryVerbReachesTheService(t *testing.T) {
	submitted := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	admin := &membershipAdmin{
		mockAdminService: newMockAdminService(),
		pending: []*service.PendingJoinRequest{{
			ID: "req-1", NodeURI: "spiffe://db.example.com/node/n4", ReplicaID: 4,
			Features: []string{"mvcc"}, SubmittedAt: submitted, ExpiresAt: submitted.Add(time.Hour),
		}},
	}
	tr := connectMembership(t, admin)
	ctx := context.Background()

	if err := tr.PromoteMember(ctx, 1, 4); err != nil {
		t.Fatalf("PromoteMember: %v", err)
	}
	if err := tr.TransferLeadership(ctx, 1, 2); err != nil {
		t.Fatalf("TransferLeadership: %v", err)
	}
	if err := tr.AddObserverMember(ctx, 1, 5, "10.0.0.5:63001", "n5"); err != nil {
		t.Fatalf("AddObserverMember: %v", err)
	}
	if err := tr.AddObserverMember(ctx, 1, 6, "10.0.0.6:63001", ""); err != nil {
		t.Fatalf("AddObserverMember(no identity): %v", err)
	}
	if err := tr.RetireJoinIdentity(ctx, "n3", "decommissioned"); err != nil {
		t.Fatalf("RetireJoinIdentity: %v", err)
	}

	tok, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4", TTLSeconds: 600})
	if err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	if tok.Token != "join-token" || !tok.ExpiresAt.Equal(time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)) {
		t.Fatalf("MintJoinToken = %+v", tok)
	}
	if _, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n7"}); err != nil {
		t.Fatalf("MintJoinToken(default ttl): %v", err)
	}

	pending, err := tr.ListPendingJoinRequests(ctx)
	if err != nil {
		t.Fatalf("ListPendingJoinRequests: %v", err)
	}
	if len(pending) != 1 || pending[0].ID != "req-1" || pending[0].ReplicaID != 4 ||
		pending[0].NodeURI != "spiffe://db.example.com/node/n4" || !pending[0].SubmittedAt.Equal(submitted) {
		t.Fatalf("ListPendingJoinRequests = %+v", pending)
	}
	if err := tr.ApproveJoinRequest(ctx, "req-1", "n4", false); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}
	if err := tr.RejectJoinRequest(ctx, "req-2", "unknown host"); err != nil {
		t.Fatalf("RejectJoinRequest: %v", err)
	}
	if err := tr.RejectJoinRequest(ctx, "req-3", ""); err != nil {
		t.Fatalf("RejectJoinRequest(no reason): %v", err)
	}

	want := []string{
		"promote 1 4",
		"transfer 1 2",
		"observer 1 5 10.0.0.5:63001 n5",
		"observer 1 6 10.0.0.6:63001 ",
		`retire n3 "decommissioned"`,
		"mint n4 10m0s false",
	}
	if len(admin.calls) < len(want) {
		t.Fatalf("calls = %q", admin.calls)
	}
	for i, w := range want {
		if admin.calls[i] != w {
			t.Fatalf("call %d = %q, want %q (all: %q)", i, admin.calls[i], w, admin.calls)
		}
	}
	tail := admin.calls[len(want)+1:]
	wantTail := []string{"list", "approve req-1 n4 false", `reject req-2 "unknown host"`, `reject req-3 ""`}
	if fmt.Sprint(tail) != fmt.Sprint(wantTail) {
		t.Fatalf("calls after the default-ttl mint = %q, want %q", tail, wantTail)
	}
}

// TestMCP_Membership_SystemNode: a token, an approval and the verb each carry
// to the service that the node is the system tenant's.
func TestMCP_Membership_SystemNode(t *testing.T) {
	admin := &membershipAdmin{mockAdminService: newMockAdminService()}
	admin.activeFeatures = []string{"system-node-record"}
	tr := connectMembership(t, admin)
	ctx := context.Background()

	if _, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4", TTLSeconds: 60, SystemNode: true}); err != nil {
		t.Fatalf("MintJoinToken: %v", err)
	}
	if err := tr.ApproveJoinRequest(ctx, "req-1", "n4", true); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}
	if err := tr.SetSystemNode(ctx, 4, true); err != nil {
		t.Fatalf("SetSystemNode(true): %v", err)
	}
	if err := tr.SetSystemNode(ctx, 4, false); err != nil {
		t.Fatalf("SetSystemNode(false): %v", err)
	}
	// Past 2^53 a float64 no longer tells this member from its neighbour.
	if err := tr.SetSystemNode(ctx, 9007199254740993, true); err != nil {
		t.Fatalf("SetSystemNode(2^53+1): %v", err)
	}

	want := []string{"mint n4 1m0s true", "approve req-1 n4 true", "system-node 4 true", "system-node 4 false",
		"system-node 9007199254740993 true"}
	if fmt.Sprint(admin.calls) != fmt.Sprint(want) {
		t.Fatalf("calls = %q, want %q", admin.calls, want)
	}
}

// TestMCP_Membership_SystemNodeNeedsTheFeature: on a server whose capability report
// does not list system-node-record a token or an approval that says the node is
// the system tenant's is refused before it is sent, as an older server drops the
// mark and reports success; without the mark both are sent.
func TestMCP_Membership_SystemNodeNeedsTheFeature(t *testing.T) {
	for name, active := range map[string][]string{"older server": nil, "not activated": {"guarded-writes"}} {
		t.Run(name, func(t *testing.T) {
			admin := &membershipAdmin{mockAdminService: newMockAdminService()}
			admin.activeFeatures = active
			tr := connectMembership(t, admin)
			ctx := context.Background()

			var unsupported *transport.CapabilityUnsupportedError
			if _, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4", TTLSeconds: 60, SystemNode: true}); !errors.As(err, &unsupported) {
				t.Fatalf("MintJoinToken with the mark = %v, want CapabilityUnsupportedError", err)
			}
			if err := tr.ApproveJoinRequest(ctx, "req-1", "n4", true); !errors.As(err, &unsupported) {
				t.Fatalf("ApproveJoinRequest with the mark = %v, want CapabilityUnsupportedError", err)
			}
			if _, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4", TTLSeconds: 60}); err != nil {
				t.Fatalf("MintJoinToken without the mark: %v", err)
			}
			if err := tr.ApproveJoinRequest(ctx, "req-1", "n4", false); err != nil {
				t.Fatalf("ApproveJoinRequest without the mark: %v", err)
			}
			want := []string{"mint n4 1m0s false", "approve req-1 n4 false"}
			if fmt.Sprint(admin.calls) != fmt.Sprint(want) {
				t.Fatalf("calls = %q, want %q", admin.calls, want)
			}
		})
	}
}

func TestMCP_Membership_RefusalsAndClosed(t *testing.T) {
	admin := &membershipAdmin{mockAdminService: newMockAdminService(), refuse: &service.ClusterJoinTokenNotConfiguredError{}}
	tr := connectMembership(t, admin)
	ctx := context.Background()

	for name, err := range map[string]error{
		"PromoteMember":      tr.PromoteMember(ctx, 1, 4),
		"TransferLeadership": tr.TransferLeadership(ctx, 1, 2),
		"AddObserverMember":  tr.AddObserverMember(ctx, 1, 5, "a", ""),
		"RetireJoinIdentity": tr.RetireJoinIdentity(ctx, "n3", ""),
		"ApproveJoinRequest": tr.ApproveJoinRequest(ctx, "r", "n", false),
		"SetSystemNode":      tr.SetSystemNode(ctx, 4, true),
		"RejectJoinRequest":  tr.RejectJoinRequest(ctx, "r", ""),
	} {
		if err == nil {
			t.Errorf("%s succeeded when the service refused", name)
		}
	}
	if _, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4"}); err == nil {
		t.Error("MintJoinToken succeeded when the service refused")
	}
	if _, err := tr.ListPendingJoinRequests(ctx); err == nil {
		t.Error("ListPendingJoinRequests succeeded when the service refused")
	}

	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	requireClosed(t, tr.PromoteMember(ctx, 1, 4))
	requireClosed(t, tr.TransferLeadership(ctx, 1, 2))
	requireClosed(t, tr.AddObserverMember(ctx, 1, 5, "a", ""))
	requireClosed(t, tr.RetireJoinIdentity(ctx, "n3", ""))
	requireClosed(t, tr.ApproveJoinRequest(ctx, "r", "n", true))
	requireClosed(t, tr.SetSystemNode(ctx, 4, true))
	requireClosed(t, tr.RejectJoinRequest(ctx, "r", ""))
	_, err := tr.MintJoinToken(ctx, &transport.MintJoinTokenRequest{NodeID: "n4"})
	requireClosed(t, err)
	_, err = tr.ListPendingJoinRequests(ctx)
	requireClosed(t, err)
}

func TestMCP_Membership_MintJoinTokenNilRequest(t *testing.T) {
	admin := &membershipAdmin{mockAdminService: newMockAdminService()}
	tr := connectMembership(t, admin)

	_, err := tr.MintJoinToken(context.Background(), nil)
	var nre *transport.NilRequestError
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != "MintJoinToken" || !errors.As(err, &nre) {
		t.Fatalf("MintJoinToken(nil) = %T %v, want RequestError wrapping NilRequestError", err, err)
	}
	if len(admin.calls) != 0 {
		t.Fatalf("a nil request reached the admin service: %v", admin.calls)
	}
}
