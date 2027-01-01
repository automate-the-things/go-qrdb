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

package embedded

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// mockJoinAdminService layers the member-side CSR join-request surface
// (JoinRequestReviewer, ObserverMemberAdder, JoinIdentityRetirer, SystemNodeSetter) onto
// mockAdminService, which implements none of them -- exactly as a real
// AdminService built without member-side CSR join support does, which is
// what every "*_NotSupported" test in this file exercises by using a plain
// *mockAdminService instead.
type mockJoinAdminService struct {
	mockAdminService

	listFn    func(ctx context.Context) ([]*service.PendingJoinRequest, error)
	approveFn func(ctx context.Context, id, nodeID string, systemNode bool) error
	rejectFn  func(ctx context.Context, id, reason string) error
	addObsFn  func(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error
	retireFn  func(ctx context.Context, nodeID, reason string) error
	setFn     func(ctx context.Context, replicaID uint64, systemNode bool) error
}

var (
	_ service.JoinRequestReviewer = (*mockJoinAdminService)(nil)
	_ service.ObserverMemberAdder = (*mockJoinAdminService)(nil)
	_ service.JoinIdentityRetirer = (*mockJoinAdminService)(nil)
	_ service.SystemNodeSetter    = (*mockJoinAdminService)(nil)
)

func (m *mockJoinAdminService) ListPendingJoinRequests(ctx context.Context) ([]*service.PendingJoinRequest, error) {
	return m.listFn(ctx)
}

func (m *mockJoinAdminService) ApproveJoinRequest(ctx context.Context, id, nodeID string, systemNode bool) error {
	return m.approveFn(ctx, id, nodeID, systemNode)
}

func (m *mockJoinAdminService) SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool) error {
	return m.setFn(ctx, replicaID, systemNode)
}

func (m *mockJoinAdminService) RejectJoinRequest(ctx context.Context, id, reason string) error {
	return m.rejectFn(ctx, id, reason)
}

func (m *mockJoinAdminService) AddObserverMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	return m.addObsFn(ctx, shardID, replicaID, raftAddr, identity)
}

func (m *mockJoinAdminService) RetireJoinIdentity(ctx context.Context, nodeID, reason string) error {
	return m.retireFn(ctx, nodeID, reason)
}

// ---------------------------------------------------------------------------
// ListPendingJoinRequests
// ---------------------------------------------------------------------------

func TestListPendingJoinRequests_NotSupported(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockAdminService{})

	_, err := tr.ListPendingJoinRequests(context.Background())
	var unsupported *service.ClusterJoinRequestReviewUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected ClusterJoinRequestReviewUnsupportedError, got %T: %v", err, err)
	}
}

func TestListPendingJoinRequests_Success(t *testing.T) {
	submitted := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expires := submitted.Add(time.Hour)
	svc := &mockJoinAdminService{listFn: func(context.Context) ([]*service.PendingJoinRequest, error) {
		return []*service.PendingJoinRequest{
			{ID: "req-1", NodeURI: "spiffe://cluster/node/1", ReplicaID: 7, Features: []string{"raft"}, SubmittedAt: submitted, ExpiresAt: expires},
		}, nil
	}}
	tr, _ := New(newMockKVService(), svc)

	out, err := tr.ListPendingJoinRequests(context.Background())
	if err != nil {
		t.Fatalf("ListPendingJoinRequests: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("expected 1 pending request, got %d", len(out))
	}
	want := &transport.PendingJoinRequest{ID: "req-1", NodeURI: "spiffe://cluster/node/1", ReplicaID: 7, Features: []string{"raft"}, SubmittedAt: submitted, ExpiresAt: expires}
	got := out[0]
	if got.ID != want.ID || got.NodeURI != want.NodeURI || got.ReplicaID != want.ReplicaID ||
		len(got.Features) != 1 || got.Features[0] != want.Features[0] ||
		!got.SubmittedAt.Equal(want.SubmittedAt) || !got.ExpiresAt.Equal(want.ExpiresAt) {
		t.Fatalf("ListPendingJoinRequests = %+v, want %+v", got, want)
	}
}

func TestListPendingJoinRequests_ServiceError(t *testing.T) {
	boom := errors.New("catalog unavailable")
	svc := &mockJoinAdminService{listFn: func(context.Context) ([]*service.PendingJoinRequest, error) { return nil, boom }}
	tr, _ := New(newMockKVService(), svc)

	if _, err := tr.ListPendingJoinRequests(context.Background()); !errors.Is(err, boom) {
		t.Fatalf("expected the service error to survive translation, got %v", err)
	}
}

func TestListPendingJoinRequests_AfterClose(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockJoinAdminService{})
	_ = tr.Close()

	_, err := tr.ListPendingJoinRequests(context.Background())
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// ApproveJoinRequest
// ---------------------------------------------------------------------------

func TestApproveJoinRequest_NotSupported(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockAdminService{})

	err := tr.ApproveJoinRequest(context.Background(), "req-1", "node-1", false)
	var unsupported *service.ClusterJoinRequestReviewUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected ClusterJoinRequestReviewUnsupportedError, got %T: %v", err, err)
	}
}

func TestApproveJoinRequest_Success(t *testing.T) {
	var gotID, gotNodeID string
	var gotSystemNode bool
	svc := &mockJoinAdminService{approveFn: func(_ context.Context, id, nodeID string, systemNode bool) error {
		gotID, gotNodeID, gotSystemNode = id, nodeID, systemNode
		return nil
	}}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.ApproveJoinRequest(context.Background(), "req-1", "node-9", true); err != nil {
		t.Fatalf("ApproveJoinRequest: %v", err)
	}
	if gotID != "req-1" || gotNodeID != "node-9" || !gotSystemNode {
		t.Fatalf("service received (%q, %q, %t), want (req-1, node-9, true)", gotID, gotNodeID, gotSystemNode)
	}
}

func TestApproveJoinRequest_ServiceError(t *testing.T) {
	boom := errors.New("csr already bound")
	svc := &mockJoinAdminService{approveFn: func(context.Context, string, string, bool) error { return boom }}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.ApproveJoinRequest(context.Background(), "req-1", "node-1", false); !errors.Is(err, boom) {
		t.Fatalf("expected the service error to survive translation, got %v", err)
	}
}

func TestApproveJoinRequest_AfterClose(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockJoinAdminService{})
	_ = tr.Close()

	err := tr.ApproveJoinRequest(context.Background(), "req-1", "node-1", false)
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// SetSystemNode
// ---------------------------------------------------------------------------

func TestSetSystemNode_ReachesTheService(t *testing.T) {
	var got string
	boom := errors.New("no such member")
	svc := &mockJoinAdminService{setFn: func(_ context.Context, replicaID uint64, systemNode bool) error {
		got = fmt.Sprintf("%d %t", replicaID, systemNode)
		if replicaID == 9 {
			return boom
		}
		return nil
	}}
	tr, _ := New(newMockKVService(), svc)

	for _, systemNode := range []bool{true, false} {
		if err := tr.SetSystemNode(context.Background(), 4, systemNode); err != nil {
			t.Fatalf("SetSystemNode(4, %t): %v", systemNode, err)
		}
		if want := fmt.Sprintf("4 %t", systemNode); got != want {
			t.Fatalf("service received %q, want %q", got, want)
		}
	}
	if err := tr.SetSystemNode(context.Background(), 9, true); !errors.Is(err, boom) {
		t.Fatalf("SetSystemNode(9) = %v, want the service's error", err)
	}
}

func TestSetSystemNode_NotSupportedAndClosed(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockAdminService{})
	var unsupported *service.ClusterJoinTokenNotConfiguredError
	if err := tr.SetSystemNode(context.Background(), 4, true); !errors.As(err, &unsupported) {
		t.Fatalf("without the capability = %T %v, want ClusterJoinTokenNotConfiguredError", err, err)
	}

	_ = tr.Close()
	var closedErr *transport.ClosedError
	if err := tr.SetSystemNode(context.Background(), 4, true); !errors.As(err, &closedErr) {
		t.Fatalf("after Close = %T %v, want ClosedError", err, err)
	}
}

// ---------------------------------------------------------------------------
// RejectJoinRequest
// ---------------------------------------------------------------------------

func TestRejectJoinRequest_NotSupported(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockAdminService{})

	err := tr.RejectJoinRequest(context.Background(), "req-1", "untrusted")
	var unsupported *service.ClusterJoinRequestReviewUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected ClusterJoinRequestReviewUnsupportedError, got %T: %v", err, err)
	}
}

func TestRejectJoinRequest_Success(t *testing.T) {
	var gotID, gotReason string
	svc := &mockJoinAdminService{rejectFn: func(_ context.Context, id, reason string) error {
		gotID, gotReason = id, reason
		return nil
	}}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.RejectJoinRequest(context.Background(), "req-1", "untrusted"); err != nil {
		t.Fatalf("RejectJoinRequest: %v", err)
	}
	if gotID != "req-1" || gotReason != "untrusted" {
		t.Fatalf("service received (%q, %q), want (req-1, untrusted)", gotID, gotReason)
	}
}

func TestRejectJoinRequest_ServiceError(t *testing.T) {
	boom := errors.New("request already decided")
	svc := &mockJoinAdminService{rejectFn: func(context.Context, string, string) error { return boom }}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.RejectJoinRequest(context.Background(), "req-1", "untrusted"); !errors.Is(err, boom) {
		t.Fatalf("expected the service error to survive translation, got %v", err)
	}
}

func TestRejectJoinRequest_AfterClose(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockJoinAdminService{})
	_ = tr.Close()

	err := tr.RejectJoinRequest(context.Background(), "req-1", "untrusted")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// AddObserverMember
// ---------------------------------------------------------------------------

func TestAddObserverMember_NotSupported(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockAdminService{})

	err := tr.AddObserverMember(context.Background(), 1, 5, "10.0.0.5:9000", "spki:abcd")
	var unsupported *service.ClusterJoinRequestReviewUnsupportedError
	if !errors.As(err, &unsupported) {
		t.Fatalf("expected ClusterJoinRequestReviewUnsupportedError, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "adding an observer") {
		t.Fatalf("refusal %q does not name adding an observer", err)
	}
}

func TestAddObserverMember_Success(t *testing.T) {
	var gotShard, gotReplica uint64
	var gotAddr, gotIdentity string
	svc := &mockJoinAdminService{addObsFn: func(_ context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
		gotShard, gotReplica, gotAddr, gotIdentity = shardID, replicaID, raftAddr, identity
		return nil
	}}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.AddObserverMember(context.Background(), 1, 5, "10.0.0.5:9000", "spki:abcd"); err != nil {
		t.Fatalf("AddObserverMember: %v", err)
	}
	if gotShard != 1 || gotReplica != 5 || gotAddr != "10.0.0.5:9000" || gotIdentity != "spki:abcd" {
		t.Fatalf("service received (%d, %d, %q, %q), want (1, 5, 10.0.0.5:9000, spki:abcd)", gotShard, gotReplica, gotAddr, gotIdentity)
	}
}

func TestAddObserverMember_ServiceError(t *testing.T) {
	boom := errors.New("replica already a voter")
	svc := &mockJoinAdminService{addObsFn: func(context.Context, uint64, uint64, string, string) error { return boom }}
	tr, _ := New(newMockKVService(), svc)

	err := tr.AddObserverMember(context.Background(), 1, 5, "10.0.0.5:9000", "spki:abcd")
	if !errors.Is(err, boom) {
		t.Fatalf("expected the service error to survive translation, got %v", err)
	}
}

func TestAddObserverMember_AfterClose(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockJoinAdminService{})
	_ = tr.Close()

	err := tr.AddObserverMember(context.Background(), 1, 5, "10.0.0.5:9000", "")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// RetireJoinIdentity
// ---------------------------------------------------------------------------

func TestRetireJoinIdentity_NotSupported(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockAdminService{})

	err := tr.RetireJoinIdentity(context.Background(), "node-1", "compromised")
	var notConfigured *service.ClusterJoinTokenNotConfiguredError
	if !errors.As(err, &notConfigured) {
		t.Fatalf("expected ClusterJoinTokenNotConfiguredError, got %T: %v", err, err)
	}
}

func TestRetireJoinIdentity_Success(t *testing.T) {
	var gotNodeID, gotReason string
	svc := &mockJoinAdminService{retireFn: func(_ context.Context, nodeID, reason string) error {
		gotNodeID, gotReason = nodeID, reason
		return nil
	}}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.RetireJoinIdentity(context.Background(), "node-1", "compromised"); err != nil {
		t.Fatalf("RetireJoinIdentity: %v", err)
	}
	if gotNodeID != "node-1" || gotReason != "compromised" {
		t.Fatalf("service received (%q, %q), want (node-1, compromised)", gotNodeID, gotReason)
	}
}

func TestRetireJoinIdentity_ServiceError(t *testing.T) {
	boom := errors.New("ledger write failed")
	svc := &mockJoinAdminService{retireFn: func(context.Context, string, string) error { return boom }}
	tr, _ := New(newMockKVService(), svc)

	if err := tr.RetireJoinIdentity(context.Background(), "node-1", "compromised"); !errors.Is(err, boom) {
		t.Fatalf("expected the service error to survive translation, got %v", err)
	}
}

func TestRetireJoinIdentity_AfterClose(t *testing.T) {
	tr, _ := New(newMockKVService(), &mockJoinAdminService{})
	_ = tr.Close()

	err := tr.RetireJoinIdentity(context.Background(), "node-1", "compromised")
	var closedErr *transport.ClosedError
	if !errors.As(err, &closedErr) {
		t.Fatalf("expected ClosedError, got %T: %v", err, err)
	}
}

func TestRequest_RetireJoinIdentity(t *testing.T) {
	var gotNodeID, gotReason string
	svc := &mockJoinAdminService{retireFn: func(_ context.Context, nodeID, reason string) error {
		gotNodeID, gotReason = nodeID, reason
		return nil
	}}
	tr, _ := New(newMockKVService(), svc)

	err := tr.Request(context.Background(), "RetireJoinIdentity", &transport.RetireJoinIdentityRequest{NodeID: "node-1", Reason: "compromised"}, nil)
	if err != nil {
		t.Fatalf("Request RetireJoinIdentity: %v", err)
	}
	if gotNodeID != "node-1" || gotReason != "compromised" {
		t.Fatalf("service received (%q, %q), want (node-1, compromised)", gotNodeID, gotReason)
	}
}
